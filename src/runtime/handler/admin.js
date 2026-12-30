import { responseConnectionHeaders, responseContentLength, isResponseHopHeader, responseHeaderBytes } from '../utils/response-headers.js';
// Reserved admin / observability route. The app's WebSocket handler may export
// an `admin(request)` function (svelte-realtime's auth-gated introspection
// handler is the canonical one); when present, the adapter mounts it at the
// reserved `/__realtime/*` prefix ahead of the static and SSR lanes so admin
// traffic never hits page routing.
//
// This is pure transport plumbing: it bridges a node:http request to the
// framework-agnostic Web `Request` -> `Response` contract the app handler
// speaks, and writes the response back. ALL authorization lives in the app
// handler (it is handed the full Request, headers and all, and decides); the
// adapter never inspects or short-circuits the auth decision. A handler that
// throws or rejects yields a generic 500 with no detail leaked to the client.

import { origin, get_origin, trustsOriginHeaders, bodyLimitFor, ADMIN_PATH } from './config.js';
import { FORBIDDEN_METHODS, send405, endText, bodylessLength, statusAllowsBody, stageHeaders, settleEscapedRequest, assertResponseStatus } from './http-helpers.js';
import { markShortHttpStatus, releaseHttpReadIfFull } from './read-turn.js';
import { discardResponseBody, readResponseBytes } from './response-body.js';
import { buildRequest, discardRefusedBody } from './ssr.js';
import { openRequestSignal, closeRequestSignal } from './lifecycle.js';
import { collectRequestHeaders, isFramingHeader } from '../utils/request-headers.js';
import { wsModule } from '../ws-handler-bridge.js';
import { recordTraceException, traceHttp, tracingEnabled } from '../tracing.js';
import { incomingTraceContext } from './trace-parent.js';
import { emitOperationalEvent, diagnosticError } from '../diagnostic.js';

// Substituted by the adapter's build step; a free identifier until then.
/* global WS_OPTIONS */

const wsOptions = WS_OPTIONS || {};

/** True once the operator has confirmed the app handler gates its own requests. */
export const ADMIN_AUTH_ACKNOWLEDGED = wsOptions.adminAuthAcknowledged === true;

// The prefix every admin URL starts with, or null when nothing is mounted. The
// trailing slash is the whole match rule: svelte-adapter-uws registers a `<prefix>/*`
// wildcard, which answers `/__realtime/` and `/__realtime/anything` but neither
// the bare prefix nor `/__realtimezzz`.
const MOUNT_PREFIX =
	ADMIN_PATH !== false && typeof wsModule.admin === 'function' ? ADMIN_PATH + '/' : null;

/** Whether the route is mounted at all - false disarms every check below. */
export const adminMounted = MOUNT_PREFIX !== null;

/**
 * Write a small JSON error body for a transport-level failure (the app handler
 * threw, or the request could not be constructed). The app handler owns all
 * application-level status codes; this only covers the plumbing failing.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {number} status
 * @param {string} message
 * @param {boolean} [closeConnection] for a refusal that leaves the
 *   connection's remaining bytes untrustworthy
 */
function sendAdminError(res, status, message, closeConnection = false) {
	if (res.headersSent) return;
	/** @type {Record<string, string>} */
	const headers = {
		'content-type': 'application/json',
		'cache-control': 'no-store',
		'x-content-type-options': 'nosniff'
	};
	if (closeConnection) headers.connection = 'close';
	endText(res, status, headers, JSON.stringify({ error: message }));
}

/**
 * Write a Web `Response` back to the node response. Admin payloads are small
 * fully-buffered JSON, so the whole body is read into one Buffer and written in
 * one call - no streaming/backpressure machinery. A default
 * `x-content-type-options: nosniff` is filled in when the handler did not set
 * one, matching the SSR response writer.
 *
 * A HEAD takes the handler's headers and the body's length; node drops the
 * bytes. What a response with no content says about its length is
 * bodylessLength's rule.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {Response} response
 * @param {{ aborted: boolean, cancelResponse?: (() => void) | null, finishBody?: (() => Promise<boolean>) | null }} state
 * @param {boolean} headOnly the request was a HEAD
 */
async function writeAdminResponse(res, response, state, headOnly) {
	/** @type {Buffer | null} */
	let body = null;
	try {
		if (!statusAllowsBody(response.status)) discardResponseBody(response);
		else if (response.body) body = await readResponseBytes(response.body, state);
	} catch {
		if (!state.aborted) sendAdminError(res, 500, 'internal error');
		return;
	}
	if (state.finishBody && !await state.finishBody()) return;
	if (state.aborted || res.headersSent) return;
	/** @type {Array<[string, string | Buffer | Array<string | Buffer>]>} */
	const headers = [];
	let hasContentTypeOptions = false;
	const nominated = responseConnectionHeaders(response.headers);
	for (const [key, value] of response.headers) {
		if (key === 'set-cookie' || key === 'content-length' || key === 'date' || isResponseHopHeader(key, nominated)) continue;
		if (key === 'x-content-type-options') hasContentTypeOptions = true;
		headers.push([key, responseHeaderBytes(value)]);
	}
	if (!hasContentTypeOptions) headers.push(['x-content-type-options', 'nosniff']);
	const cookies = nominated?.has('set-cookie') ? [] : response.headers.getSetCookie();
	if (cookies.length) headers.push(['set-cookie', cookies.map(responseHeaderBytes)]);
	// The handler's own content-length was dropped above; a body writes the
	// length it actually has, as uWS derives it from the body it is handed.
	const whole = body !== null && body.byteLength > 0;
	const length = whole ? body.byteLength : bodylessLength(response.status, responseContentLength(response.headers), headOnly);
	if (length !== null) headers.push(['content-length', String(length)]);
	stageHeaders(res, headers);
	res.writeHead(response.status);
	markShortHttpStatus(res);
	if (whole) res.end(body);
	else res.end();
	releaseHttpReadIfFull(res);
}

/**
 * Hand the built Request to the app handler and write its Response back.
 * Resolved through Promise.resolve so a SYNCHRONOUS throw inside the app
 * handler is caught here too, not just a rejected promise.
 *
 * @param {Request} request
 * @param {import('node:http').ServerResponse} res
 * @param {{ aborted: boolean, cancelResponse?: (() => void) | null, finishBody?: (() => Promise<boolean>) | null }} state
 * @param {any} span the active tracing span, or null without a provider
 */
function runAdminHandler(request, res, state, span) {
	return Promise.resolve()
		.then(() => wsModule.admin(request))
		.then((response) => {
			if (state.aborted) { discardResponseBody(response); return; }
			if (!(response instanceof Response)) {
				sendAdminError(res, 500, 'internal error');
				return;
			}
			try { assertResponseStatus(response.status); }
			catch (error) { discardResponseBody(response); throw error; }
			return writeAdminResponse(res, response, state, request.method === 'HEAD');
		})
		.catch((err) => {
			recordTraceException(span, err);
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.admin',
				event: 'admin.handler-failed',
				severity: 'error',
				dataClass: 'application',
				message: 'The admin handler failed; the request was answered 500.',
				attributes: { error: diagnosticError(err) }
			});
			if (!state.aborted) sendAdminError(res, 500, 'internal error');
		});
}

/**
 * Build the Web Request off the node request, then run the handler.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 * @param {string} baseOrigin
 * @param {Record<string, string>} headers - the collected lowercase headers
 * @param {{ aborted: boolean, cancelResponse?: (() => void) | null, finishBody?: (() => Promise<boolean>) | null }} state
 * @param {any} span
 */
async function bridgeAdminRequest(req, res, baseOrigin, headers, state, span) {
	/** @type {Request | null} */
	let request;
	try {
		// GET/HEAD carry no body; other methods stream through the same
		// reader the SSR lane uses, under the global body-size cap.
		request = buildRequest(req, baseOrigin, headers, state, res);
	} catch {
		if (state.aborted) return;
		sendAdminError(res, 400, 'bad request');
		return;
	}
	if (request === null) {
		sendAdminError(res, 413, 'payload too large');
		return;
	}
	await runAdminHandler(request, res, state, span);
}

/**
 * The reserved admin route. Returns true once it has taken ownership of the
 * exchange, false when the path is not under the mounted prefix and the
 * request belongs to another lane.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 * @param {string} pathname
 * @param {{ aborted: boolean, cancelResponse?: (() => void) | null, finishBody?: (() => Promise<boolean>) | null }} state the request edge's own abort flag
 * @returns {boolean}
 */
export function tryAdminRoute(req, res, pathname, state) {
	if (MOUNT_PREFIX === null || !pathname.startsWith(MOUNT_PREFIX)) return false;

	const method = req.method || 'GET';
	// Same refusal as the main request edge, repeated here because this branch
	// answers ABOVE that gate: a forbidden method would otherwise reach
	// `new Request()` and throw instead of answering 405.
	if (FORBIDDEN_METHODS.has(method)) {
		send405(res);
		return true;
	}

	// Repeated header lines are merged per header class. A repeated framing /
	// identity header cannot be merged into one meaning, and the admin handler
	// authorizes off these headers, so an ambiguous one is refused here rather
	// than handed on as whichever line happened to arrive last.
	/** @type {Record<string, string>} */
	const headers = {};
	const ambiguousHeader = collectRequestHeaders(req.rawHeaders, headers);
	if (ambiguousHeader !== null) {
		sendAdminError(res, 400, 'bad request', isFramingHeader(ambiguousHeader));
		return true;
	}

	// `get_origin` derives the base origin from the Host (and proxy) headers
	// when ORIGIN is unset - the zero-config default. It throws on a missing or
	// malformed Host (or PROTOCOL/PORT header), which a client can trivially
	// trigger, so it MUST be guarded. A usable origin is the client's
	// responsibility, so this is a 400.
	const directPeerTrusted = (tracingEnabled || !origin) && trustsOriginHeaders(req.socket);
	let baseOrigin;
	try {
		baseOrigin = origin || get_origin(headers, directPeerTrusted);
	} catch {
		sendAdminError(res, 400, 'bad request');
		return true;
	}

	// This route matched the RAW pathname, but building the Request resolves
	// dot segments, so `${ADMIN_PATH}/../reflect` matches here and would hand
	// the app's `admin()` a request whose pathname is `/reflect` - outside the
	// prefix that was routed, and outside the namespace the handler's own
	// dispatch and authorization are written against. Refused rather than
	// rewritten: a target whose route and whose self-description disagree is
	// ambiguous, and resolving it either way picks a winner for the caller.
	// The check asks where the path ENDS UP, so a target that normalizes back
	// inside is still served, and `..%2f` keeps the prefix because it is one
	// opaque segment rather than a dot segment. This parse cannot be handed to
	// `getRequest`, which builds its own URL from `req.url`.
	let parsed;
	try {
		parsed = new URL(baseOrigin + (req.url || '/'));
	} catch {
		sendAdminError(res, 400, 'bad request');
		return true;
	}
	if (ADMIN_PATH !== false &&
		parsed.pathname !== ADMIN_PATH &&
		!parsed.pathname.startsWith(ADMIN_PATH + '/')) {
		sendAdminError(res, 400, 'bad request');
		return true;
	}

	// A declared Content-Length over the cap is refused before any body is
	// read, mirroring the SSR handler.
	if (method !== 'GET' && method !== 'HEAD') {
		const declared = parseInt(/** @type {string} */ (headers['content-length']), 10);
		if (!isNaN(declared) && declared > bodyLimitFor(method, req.url || '/')) {
			discardRefusedBody(req);
			sendAdminError(res, 413, 'payload too large');
			return true;
		}
	}

	// Opened here, past every early answer above, so a request refused before
	// it reaches the handler never registers one. Aborted as the SSR lane
	// aborts it: on a disconnect before the body arrived.
	const controller = openRequestSignal(res, state);
	const result = tracingEnabled ? traceHttp('adapter.http.admin', res, {
		kind: 'server',
		parent: incomingTraceContext(headers, directPeerTrusted),
		attributes: { 'http.request.method': method, 'http.route.type': 'admin' }
	}, (span) => bridgeAdminRequest(req, res, baseOrigin, headers, state, span))
		: bridgeAdminRequest(req, res, baseOrigin, headers, state, null);
	// The handler has already tried to send its error response. Close an
	// exchange whose error handling itself failed.
	const done = () => closeRequestSignal(controller);
	const escaped = (error) => settleEscapedRequest(res, state, 'admin.request-escaped', error, done);
	void result.then(done, escaped);
	return true;
}
