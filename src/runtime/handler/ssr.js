import { createRequest as newRequest } from '../utils/request-headers.js';
import { ServerResponse, validateHeaderName, validateHeaderValue } from 'node:http';
import { promisify } from 'node:util';
import { isPromise } from 'node:util/types';
import { responseConnectionHeaders, responseContentLength, isResponseHopHeader } from '../utils/response-headers.js';
import { bodyIsSpent, discardBody, noteEmptyBody, readReady, readReadyChunks, releaseReadAllowance } from './response-read.js';
import { responseChunkBytes } from './response-body.js';
import * as zlib from 'node:zlib';
import { server } from '../_init.js';
import { base as basePath, routePatterns } from '../manifest-bridge.js';
import { emitOperationalEvent, diagnosticError } from '../diagnostic.js';
import { resolveRequestId } from '../utils/request-id.js';
import { randomUuid, monotonicNow, microtask, setTimer, clearTimer, setImmediateTimer } from '../runtime.js';
import { DRAIN_ALLOWANCE, PayloadTooLargeError, isPayloadTooLargeError, send400, send413, send500, bodylessLength, statusAllowsBody, assertResponseStatus, closeBodyLoopHold } from './http-helpers.js';
import { canonicalizeAddress } from '../utils/address.js';
import { untrustedHop } from '../utils/trusted-proxies.js';
import { origin, address_header, bodyLimitFor, get_origin, isTrustedProxyPeer, trusted_proxies, resolveClientIp } from './config.js';
import { platform } from './platform.js';
import { declaresBodyPastCap, isDedupBufferable, readBodyUpTo, requestMayShare, responseMayBeCompressed, responseMayBeShared, PublicKeys } from './ssr-dedup.js';
import { inOwnTurn, markOutputPending, releaseTurnIfFull } from './http-helpers.js';
import { httpReadHeld, markShortHttpStatus } from './read-turn.js';
import { negotiateEncoding } from '../utils/content-coding.js';
import { TurnoverMap } from '../utils/turnover-map.js';
import { recordTraceException, traceHttp, tracingEnabled } from '../tracing.js';
import { incomingTraceContext } from './trace-parent.js';

/* global ENV_PREFIX */
/* global WS_OPTIONS */

// Maximum number of requests, across all keys, that render as leaders or
// read an answer into the sharing buffer at once (ssrHeld).
const MAX_SSR_DEDUP = 500;

// Maximum number of Accept values with a render in flight for one key, and
// with a recent public answer remembered for one key.
const MAX_SSR_DEDUP_ACCEPTS = 4;

// Maximum response body size (bytes) that may be shared across waiters.
// Responses larger than this are not shared  - each waiter makes its own call.
const MAX_SSR_DEDUP_BODY = 512 * 1024;

// The native request body receive bound: the connection closes when fewer
// than RECEIVE_REFRESH_BYTES arrive within RECEIVE_DEADLINE_MS, a minimum
// receive throughput of 16 KiB/s.
const RECEIVE_DEADLINE_MS = 10_000;
const RECEIVE_REFRESH_BYTES = 160 * 1024;
// How long a response waits for its client to take more before it is given up.
const RESPONSE_DRAIN_TIMEOUT_MS = 60_000;

// Routes whose length mismatch was reported, so each is reported once. The key
// is the SvelteKit route id, or the request path for one no route pattern
// matches (a rerouted request); it never reaches the report. Once the set
// holds LENGTH_REPORTED_LIMIT keys it starts over, so a sweep of paths cannot
// silence the report for good: past that, a route reports again.
export const LENGTH_REPORTED_LIMIT = 1024;
const lengthReported = new Set();

const EMPTY = new Uint8Array();

// A Content-Range that counts bytes. The unit is not case-sensitive.
const BYTE_RANGE = /^bytes(?:[ \t]|$)/i;

/**
 * The route a request target reached: the id of the first route whose
 * pattern matches its path with the base removed, as SvelteKit matches it, or
 * the path itself when none does.
 *
 * @param {string} target
 * @returns {string}
 */
function routeKey(target) {
	const query = target.indexOf('?');
	const path = query === -1 ? target : target.slice(0, query);
	let routed = basePath && path.startsWith(basePath) ? path.slice(basePath.length) || '/' : path;
	try { routed = decodeURI(routed); } catch { /* matched as sent */ }
	for (const [id, pattern] of routePatterns) if (pattern.test(routed)) return id;
	return path;
}

/**
 * Report a body that did not match its declared Content-Length, once per
 * route (see routeKey). The record carries the request id and the two
 * lengths, nothing of the body or of any other header.
 *
 * @param {string} target - the request target; its route is the dedupe key
 * @param {string} requestId
 * @param {number} declaredLength
 * @param {number} observedLength - bytes the body produced; for a body that
 *   ran past its length, the count when the overrun was seen
 * @param {'short' | 'long'} direction
 */
export function reportLengthMismatch(target, requestId, declaredLength, observedLength, direction) {
	const key = routeKey(target);
	if (lengthReported.has(key)) return;
	if (lengthReported.size >= LENGTH_REPORTED_LIMIT) lengthReported.clear();
	lengthReported.add(key);
	emitOperationalEvent({
		source: 'svelte-adapter-ws',
		component: 'runtime.ssr',
		event: 'runtime.ssr.length-mismatch',
		severity: 'warn',
		dataClass: 'pseudonymous',
		message: 'A response body did not match its declared Content-Length.',
		attributes: { requestId, declaredLength, observedLength, direction }
	});
}

/**
 * @typedef {{ response: Pick<Response, 'status' | 'headers'>, headerTuples?: ReturnType<typeof extractResponseHeaders>, body: Uint8Array, br?: Uint8Array | Promise<Uint8Array>, gzip?: Uint8Array | Promise<Uint8Array>, zstd?: Uint8Array | Promise<Uint8Array> }} SharedResponse
 */

/**
 * @typedef {{
 *   accept: string | undefined,
 *   departed: boolean,
 *   settled: boolean,
 *   result: SharedResponse | null,
 *   waiters: Set<(shared: SharedResponse | null) => void> | null
 * }} InflightRender
 */

/**
 * In-flight SSR dedup map. Key is method, origin and target (see sharingKey).
 * Value is the renders in flight for that key, one per Accept: the leader's
 * Accept, whether it settled null because the leader's client went away,
 * whether it has settled and its SharedResponse (or null), and a lazily
 * allocated set of waiter callbacks so a waiter whose own client disconnects
 * can detach and release immediately without retaining references on the leader.
 * @type {TurnoverMap<string, InflightRender[]>}
 */
const ssrInflight = new TurnoverMap();
let ssrHeld = 0;

/**
 * The render in flight for `key` and `accept`, if there is one.
 *
 * @param {string} key
 * @param {string | undefined} accept
 * @returns {InflightRender | undefined}
 */
function inflightRender(key, accept) {
	const renders = ssrInflight.get(key);
	if (renders !== undefined) {
		for (let i = 0; i < renders.length; i++) if (renders[i].accept === accept) return renders[i];
	}
	return undefined;
}

/**
 * Wait for an in-flight render to settle, releasing immediately if this
 * waiter's client disconnects so the waiter drops its entry from `entry.waiters`
 * and retains no reference on the leader.
 *
 * @param {InflightRender} entry
 * @param {{ aborted: boolean, cancelResponse?: (() => void) | null }} state
 * @returns {SharedResponse | null | Promise<SharedResponse | null>}
 */
function waitForRender(entry, state) {
	if (state.aborted) return null;
	if (entry.settled) return entry.result;
	return new Promise((resolve) => {
		let done = false;
		/** @param {SharedResponse | null} value */
		const finish = (value) => {
			if (done) return;
			done = true;
			if (state.cancelResponse === onAbort) state.cancelResponse = null;
			if (entry.waiters !== null) {
				entry.waiters.delete(finish);
				if (entry.waiters.size === 0) entry.waiters = null;
			}
			resolve(value);
		};
		const onAbort = () => finish(null);
		if (entry.waiters === null) entry.waiters = new Set();
		entry.waiters.add(finish);
		state.cancelResponse = onAbort;
		if (state.aborted) onAbort();
	});
}

// Keys a render answered publicly within the last 30 s, with up to four
// Accept values each: only a request for one of them, with one of those
// values, leads a render others may wait for (see PublicKeys). A key of up
// to 2048 characters and an Accept of up to 512 are held.
const ssrPublic = new PublicKeys({ keys: 1024, accepts: MAX_SSR_DEDUP_ACCEPTS, ttl: 30000, keyLength: 2048, acceptLength: 512 });

/**
 * The dedup key of an uncredentialed GET, or null when it renders on its own.
 *
 * base_origin is part of the key so virtual-hosting deployments (one adapter
 * instance behind multiple `Host` aliases) keep per-tenant dedup buckets -
 * SvelteKit consults `request.url`'s host when rendering, so the response IS
 * host-dependent. Accept is not part of the key, which would hash the whole
 * header on every request; a waiter instead joins only a render whose leader
 * sent the same Accept, since SvelteKit picks a page or an endpoint, and an
 * HTML or a JSON error body, from it.
 *
 * @param {string} base_origin
 * @param {string} url
 * @param {Record<string, string>} headers
 * @returns {string | null}
 */
function sharingKey(base_origin, url, headers) {
	return requestMayShare(headers) ? 'GET\0' + base_origin + '\0' + url : null;
}

// Dynamic response compression: only compress text content types within
// [COMPRESS_MIN_SIZE, MAX_DYNAMIC_COMPRESS_BYTES]. Static files use build-time
// precompression and are never affected by this. Bodies up to the limit of their
// coding compress on the event loop, larger ones on libuv's threadpool: the loop
// also carries every WebSocket, and gzip takes the longest of the three.
const COMPRESS_MIN_SIZE = 1024;
const SYNC_COMPRESS_MAX_BYTES = { gzip: 8 * 1024, br: 64 * 1024, zstd: 64 * 1024 };
export const MAX_DYNAMIC_COMPRESS_BYTES = 1024 * 1024;
const BR_SYNC = { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 2 } };
const BR_ASYNC = { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 4 } };
const GZIP_SYNC = { level: 1 };
const gzipAsync = promisify(zlib.gzip);
const brotliAsync = promisify(zlib.brotliCompress);
// Node 22.15 and 23.8 brought zstd.
const HAS_ZSTD = typeof zlib.zstdCompress === 'function';
const ZSTD = HAS_ZSTD ? { params: { [zlib.constants.ZSTD_c_compressionLevel]: 3 } } : undefined;
const zstdAsync = HAS_ZSTD ? promisify(zlib.zstdCompress) : null;

/** @param {Uint8Array} body @param {'zstd' | 'br' | 'gzip'} coding */
function compressSync(body, coding) {
	if (coding === 'br') return zlib.brotliCompressSync(body, BR_SYNC);
	return coding === 'zstd' ? zlib.zstdCompressSync(body, ZSTD) : zlib.gzipSync(body, GZIP_SYNC);
}

/** @param {Uint8Array} body @param {'zstd' | 'br' | 'gzip'} coding @returns {Promise<Uint8Array>} */
function compressAsync(body, coding) {
	if (coding === 'br') return brotliAsync(body, BR_ASYNC);
	return coding === 'zstd' ? zstdAsync(body, ZSTD) : gzipAsync(body);
}

// BREACH defense: dynamic compression of credentialed responses turns the
// response length into a side channel that leaks any secret reflected
// alongside attacker-influenced input (CSRF tokens, session IDs, API keys in
// the page body). Compression is skipped on every request that carries a
// `Cookie` or `Authorization` header; apps that have audited their
// reflected-input surface opt back in via
// `websocket.compressCredentialedResponses`.
const COMPRESS_CREDENTIALED = WS_OPTIONS?.compressCredentialedResponses === true;

const COMPRESSIBLE_TYPES = new Set([
	'text/html', 'text/css', 'text/plain', 'text/xml', 'text/javascript',
	'text/csv', 'text/markdown',
	'application/json', 'application/xml', 'application/javascript',
	'application/xhtml+xml', 'application/ld+json', 'application/manifest+json',
	'application/rss+xml', 'application/atom+xml',
	'image/svg+xml'
]);

/**
 * Count bytes at the transport edge, including bytes the application leaves
 * unread. Pause the incoming message when its Web stream's queue is full.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {number} limit
 * @param {{ aborted: boolean, bodyReceived?: boolean, cancelResponse?: (() => void) | null, finishBody?: (() => Promise<boolean>) | null }} state
 * @param {import('node:http').ServerResponse} [res]
 */
export function readBody(req, limit, state, res) {
	const declared = req.headers['content-length'];
	const contentLength = declared === undefined ? NaN : Number(declared);
	// A small, known-length body can still be consumed just after a handler
	// replies. Bound that retention even when the process body limit is unlimited.
	const retainAfterAnswer = contentLength <= 512 * 1024;
	let size = 0;
	let receivedSinceDeadline = 0;
	let deadlineRemainingMs = RECEIVE_DEADLINE_MS;
	let timerArmedAt = 0;
	let discard = false;
	let ended = false;
	let paused = false;
	let finalizing = false;
	let timer = null;
	let controller;
	const isChunked = Boolean(req.headers['transfer-encoding']);
	/** @type {((accepted: boolean) => void) | null} */
	let finish = null;
	/** @type {Promise<boolean> | null} */
	const completed = isChunked ? new Promise((resolve) => { finish = resolve; }) : null;

	const clearDeadline = () => {
		if (timer !== null) clearTimer(timer);
		timer = null;
	};
	const armDeadline = (ms = deadlineRemainingMs) => {
		clearDeadline();
		if (paused || ended || req.readableEnded || req.destroyed) return;
		deadlineRemainingMs = ms;
		timerArmedAt = monotonicNow();
		timer = setTimer(() => req.socket.destroy(), ms);
		timer?.unref?.();
	};
	const resumeReading = () => {
		const wasPaused = paused;
		paused = false;
		if (wasPaused) armDeadline(deadlineRemainingMs);
		req.resume();
	};
	const stopReading = (error) => {
		if (!discard) controller.error(error);
		discard = true;
		resumeReading();
	};

	// Let a reader whose pull was already queued consume the last chunk
	// before deciding that the completed handler has left the queue unread.
	let checking = false;
	const checkReader = () => {
		if (checking) return;
		checking = true;
		setImmediateTimer(() => {
			checking = false;
			if (!discard && !state.bodyReceived && req.isPaused() && controller.desiredSize <= 0) {
				stopReading(new Error('Request body not read'));
			}
		});
	};
	const stream = new ReadableStream({
		start(control) { controller = control; },
		pull() {
			if (paused) resumeReading();
			else req.resume();
		},
		cancel() { discard = true; resumeReading(); }
	});

	// The parser enforces a valid declared length. With chunked framing the
	// size is only known at EOF, so a finite answer waits for the budget check.
	if (isChunked) {
		const finishBody = () => {
			finalizing = true;
			if (req.isPaused()) checkReader();
			return /** @type {Promise<boolean>} */ (completed);
		};
		state.finishBody = finishBody;
	}
	const answered = () => {
		receivedSinceDeadline = 0;
		deadlineRemainingMs = RECEIVE_DEADLINE_MS;
		if (paused || req.isPaused()) {
			if (retainAfterAnswer) resumeReading();
			else checkReader();
		} else {
			armDeadline(RECEIVE_DEADLINE_MS);
		}
	};
	// Single-read bodies finish synchronously inside the same parser turn before
	// the microtask checkpoint; deferring the initial timer avoids allocating a
	// Timeout on every fast upload while still arming immediately for multi-read bodies.
	microtask(armDeadline);
	res?.once('finish', answered);
	const onData = (chunk) => {
		size += chunk.length;
		receivedSinceDeadline += chunk.length;
		// A body that comes in tiny pieces, or whose tail is being thrown away past
		// its limit, can keep the loop as a flood of requests does. The body can end
		// in the same read, so the app gets an error and never a part as the whole.
		if (closeBodyLoopHold(req.socket, chunk.length, size > limit)) {
			req.off('data', onData);
			stopReading(new Error('Request aborted'));
			finish?.(false);
			return;
		}
		if (receivedSinceDeadline >= RECEIVE_REFRESH_BYTES) {
			receivedSinceDeadline = 0;
			if (timer !== null && (deadlineRemainingMs < RECEIVE_DEADLINE_MS || monotonicNow() - timerArmedAt >= 250)) {
				armDeadline(RECEIVE_DEADLINE_MS);
			}
		}
		if (size - limit > DRAIN_ALLOWANCE) {
			// Bound the discarded tail of an upload that already received its 413.
			req.socket.destroy();
			return;
		}
		if (state.aborted) return;
		if (size > limit) {
			state.aborted = true;
			stopReading(new PayloadTooLargeError());
			if (res?.headersSent) res.destroy();
			else if (res) send413(res);
			state.cancelResponse?.();
			finish?.(false);
			return;
		}
		if (discard) return;
		controller.enqueue(chunk);
		if (controller.desiredSize <= 0 && size !== contentLength && !(res?.writableFinished && retainAfterAnswer)) {
			if (timer !== null) {
				deadlineRemainingMs = Math.max(1, deadlineRemainingMs - (monotonicNow() - timerArmedAt));
			}
			paused = true;
			req.pause();
			clearDeadline();
			if (finalizing || res?.writableFinished) checkReader();
		}
	};
	req.on('data', onData);
	req.once('end', () => {
		ended = true;
		clearDeadline();
		res?.off('finish', answered);
		state.bodyReceived = true;
		if (!discard) controller.close();
		state.finishBody = null;
		finish?.(!state.aborted);
	});
	req.once('error', () => {
		ended = true;
		clearDeadline();
		stopReading(new Error('Request aborted'));
		finish?.(false);
	});
	req.once('close', () => {
		ended = true;
		clearDeadline();
		res?.off('finish', answered);
		if (!state.bodyReceived) finish?.(false);
	});
	return stream;
}

/**
 * Read and discard a body that nothing uses. It has to keep the pace of a body
 * that is read, and DRAIN_ALLOWANCE is the most of it. Past either the
 * connection closes.
 *
 * @param {import('node:http').IncomingMessage} req
 */
export function discardRefusedBody(req) {
	if (req.readableEnded || req.destroyed) return;
	let discarded = 0;
	let receivedSinceDeadline = 0;
	/** @type {any} */
	let timer = null;
	const armDeadline = () => {
		if (timer !== null) clearTimer(timer);
		timer = setTimer(() => req.socket?.destroy(), RECEIVE_DEADLINE_MS);
		timer?.unref?.();
	};
	armDeadline();
	const onData = (chunk) => {
		// Nobody reads this body, so every piece of it is past what anyone wants.
		if (closeBodyLoopHold(req.socket, chunk.length, true)) { cleanup(); return; }
		discarded += chunk.length;
		receivedSinceDeadline += chunk.length;
		if (discarded > DRAIN_ALLOWANCE) {
			cleanup();
			req.socket?.destroy();
		} else if (receivedSinceDeadline >= RECEIVE_REFRESH_BYTES) {
			receivedSinceDeadline = 0;
			armDeadline();
		}
	};
	const cleanup = () => {
		clearTimer(timer);
		req.off('data', onData);
		req.off('end', cleanup);
		req.off('close', cleanup);
		req.off('error', cleanup);
	};
	req.on('data', onData);
	req.once('end', cleanup);
	req.once('close', cleanup);
	req.once('error', cleanup);
}

/**
 * Bound a body that is still arriving when the answer is out and that no route
 * has read: one on a GET or HEAD, or behind a redirect or a refusal. Node
 * throws such a body away by itself, however slowly it comes in.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 */
export function boundUnreadBody(req, res) {
	// Ahead of node's own listener, which stops handing out a body that nothing
	// has read by then.
	res.prependOnceListener('finish', () => {
		if (req.complete || req.listenerCount('data') > 0) return;
		req.read();
		discardRefusedBody(req);
	});
}

/**
 * Build the Web Request for a node exchange svelte-adapter-uws's way: the declared
 * content-length is refused up front when it exceeds the limit, and every
 * non-GET/HEAD request carries its body stream whatever headers it sent.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {string} baseOrigin
 * @param {Record<string, string>} headers - the collected lowercase headers
 * @param {{ aborted: boolean, bodyReceived?: boolean, signal?: import('../utils/request-signal.js').RequestAbort | null }} state -
 *   `signal` becomes the Request's own
 * @param {import('node:http').ServerResponse} [res]
 * @returns {Request | null} null when the declared length already exceeds the limit
 */
export function buildRequest(req, baseOrigin, headers, state, res) {
	const method = req.method ?? 'GET';
	let body;
	if (method !== 'GET' && method !== 'HEAD') {
		const limit = bodyLimitFor(method, req.url || '/');
		const cl = parseInt(headers['content-length'], 10);
		if (!isNaN(cl) && cl > limit) {
			discardRefusedBody(req);
			return null;
		}
		body = readBody(req, limit, state, res);
	}
	return newRequest(baseOrigin + req.url, {
		method,
		headers,
		body,
		// @ts-expect-error
		duplex: 'half'
	}, state.signal);
}

/**
 * Validate Fetch Response status and statusText for responses that carry a
 * non-null body, matching `new Response(body, init)` without allocating a
 * wrapper Response.
 *
 * @param {Response} response
 */
function validateResponseWithBody(response) {
	const status = response.status;
	if (!Number.isInteger(status) || status < 200 || status > 599 || status === 204 || status === 205 || status === 304) {
		throw new TypeError('Response with a body cannot have status ' + status);
	}
	if (typeof response.statusText === 'string' && /[^\t \x21-\x7e\x80-\xff]/.test(response.statusText)) {
		throw new TypeError('Invalid response statusText');
	}
}

/**
 * Weaken a strong ETag (`"..."` -> `W/"..."`) when dynamic content-coding
 * transforms the representation bytes (RFC 9110 8.8.3.3). Already-weak tags
 * (`W/"..."`) and non-quoted values are preserved unchanged.
 *
 * @param {string} value
 * @returns {string}
 */
export function weakenStrongEtag(value) {
	const trimmed = value.trim();
	return trimmed.startsWith('"') ? `W/${trimmed}` : value;
}

/**
 * Pick the coding a body read whole is sent with, or '' to send it as is:
 * compressible types past the size floor, when the client negotiated a coding
 * and the app set none, and only when the coded body is actually smaller.
 *
 * @param {Response} response
 * @param {Uint8Array} body
 * @param {string} acceptEncoding - '' suppresses compression (BREACH defense)
 * @param {SharedResponse | null} shared
 * @returns {{ body: Uint8Array | Promise<Uint8Array>, encoding: string }}
 */
function compressWhole(response, body, acceptEncoding, shared) {
	if (!acceptEncoding || body.byteLength < COMPRESS_MIN_SIZE || body.byteLength > MAX_DYNAMIC_COMPRESS_BYTES ||
		response.status === 206 || response.headers.has('content-encoding') ||
		BYTE_RANGE.test(response.headers.get('content-range') ?? '') || !responseMayBeCompressed(response.headers)) {
		return { body, encoding: '' };
	}
	const ctRaw = response.headers.get('content-type') || '';
	const semi = ctRaw.indexOf(';');
	const ct = semi === -1 ? ctRaw : ctRaw.slice(0, semi).trimEnd();
	if (!COMPRESSIBLE_TYPES.has(ct.toLowerCase())) return { body, encoding: '' };
	// The header's weights decide, not a substring: `br;q=0` is a refusal, and
	// `gzip;q=1, br;q=0.5` prefers gzip.
	const chosen = negotiateEncoding(acceptEncoding, true, true, HAS_ZSTD);
	if (chosen === '') return { body, encoding: '' };
	let compressed = shared?.[chosen];
	if (compressed === undefined) {
		if (body.byteLength <= SYNC_COMPRESS_MAX_BYTES[chosen]) {
			const bytes = compressSync(body, chosen);
			compressed = bytes.byteLength < body.byteLength ? bytes : body;
		} else {
			// Cache the pending job as well as its result. A failed job may be retried.
			const job = compressAsync(body, chosen);
			compressed = job.then(bytes => {
				const result = bytes.byteLength < body.byteLength ? bytes : body;
				if (shared) shared[chosen] = result;
				return result;
			}, error => {
				if (shared) delete shared[chosen];
				throw error;
			});
		}
		if (shared) shared[chosen] = compressed;
	}
	return { body: compressed, encoding: chosen };
}

/** @param {Response} response */
function snapshotResponse(response) {
	return { status: response.status, headers: new Headers(response.headers) };
}

async function writeComplete(res, response, state, bytes, acceptEncoding, shared) {
	const whole = compressWhole(response, bytes, acceptEncoding, shared);
	let body = whole.body;
	if (isPromise(body)) {
		// The application can still mutate its Response while zlib runs.
		if (!shared) response = snapshotResponse(response);
		markOutputPending(res);
		body = await body;
	}
	if (state.aborted) return;
	writeHeaders(res, response, state, body.byteLength, body === bytes ? '' : whole.encoding, shared);
	res.end(body);
	releaseTurnIfFull(res);
}

/**
 * A declared response length concerns identity bytes. A hop-by-hop declaration
 * or one accompanying Transfer-Encoding cannot frame this response.
 * @param {Response} response
 */
function declaredBodyLength(response) {
	const value = responseContentLength(response.headers);
	if (value === null || !/^\d{1,15}$/.test(value) || response.status === 204 || response.status === 205 || response.status === 304 ||
		response.headers.has('transfer-encoding')) return null;
	return Number(value);
}

/**
 * Withhold the final byte until EOF confirms the length. A reader consuming a
 * truncated response must see a failed exchange even when it received most of
 * the declared body before the application produced the excess.
 */
async function writeDeclaredBody(res, response, state, next, declared, bytes) {
	let observed = 0;
	let wrotePrefix = false;
	let tail;
	let complete = false;
	writeHeaders(res, response, state, declared);
	try {
		for (;;) {
			if (state.aborted) return;
			const before = observed;
			observed += bytes.byteLength;
			const room = Math.max(0, declared - 1 - before);
			if (room > 0 && bytes.byteLength) {
				const accepted = res.write(bytes.byteLength <= room ? bytes : bytes.subarray(0, room));
				wrotePrefix = true;
				releaseTurnIfFull(res);
				if (!accepted && !(await waitForDrain(res))) {
					// The transport has already stalled for a full interval.
					// Do not give the same queued bytes another wait in cut().
					if (!state.aborted) {
						state.closedByServer = true;
						res.destroy();
					}
					return;
				}
			}
			if (state.aborted) return;
			if (observed > declared) {
				reportLengthMismatch(res.req.url, state.requestId, declared, observed, 'long');
				return;
			}
			if (bytes.byteLength && observed === declared) tail = bytes[bytes.byteLength - 1];
			// The next read can take hours, do not keep what is already written.
			bytes = null;
			const read = await next();
			if (state.aborted) return;
			if (read.done) break;
			bytes = responseChunkBytes(read.value);
		}
		if (observed !== declared) {
			reportLengthMismatch(res.req.url, state.requestId, declared, observed, 'short');
			return;
		}
		if (state.finishBody && !await state.finishBody()) return;
		if (state.aborted) return;
		res.end(tail === undefined ? undefined : Uint8Array.of(tail));
		releaseTurnIfFull(res);
		complete = true;
	} finally {
		if (!complete && !state.aborted && !res.destroyed) {
			state.closedByServer = true;
			cut(res, wrotePrefix);
		}
	}
}

/**
 * Write a Response onto the node response, framed the way uWS frames what it
 * is handed. A ready finite body can retain length framing and compression;
 * a pending continuation flushes the prefix and hands its exact read to the
 * chunked writer. A bodyless answer follows bodylessLength. The Response's
 * declared length frames identity bytes and is checked through EOF. The whole
 * write is awaited, so a body that fails surfaces here as a throw.
 *
 * A source that fails mid-body (a rejecting `reader.read()`), or a chunk that
 * is not bytes, leaves the loop without `streamDone`, and the exchange is
 * then closed abruptly rather than ended: a clean EOF on a partial body would
 * read as a successful but truncated response. What the client keeps is what
 * the native tier's close leaves it, see cut: nothing of an answer that fails
 * in its request's own turn, and the bytes written before a later failure,
 * the chunked answer cut before its terminal chunk. The failure is rethrown
 * so the caller reports it; the close it caused is marked as the server's,
 * so that report is not mistaken for a client abort.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {Response} response
 * @param {{ aborted: boolean, responseStarted?: boolean, closedByServer?: boolean, cancelResponse?: (() => void) | null, finishBody?: (() => Promise<boolean>) | null }} state
 * @param {string} [acceptEncoding] '' suppresses compression (BREACH defense)
 * @param {boolean} [headOnly] the request was a HEAD: headers go out, the
 *   body never does
 * @param {SharedResponse | null} [shared] complete GET render owned by the dedup entry
 * @param {Uint8Array | null} [completeBytes] bytes already read from the application stream
 */
export async function writeResponse(res, response, state, acceptEncoding, headOnly = false, shared = null, completeBytes = null) {
	assertResponseStatus(response.status);
	completeBytes ??= shared?.body ?? null;
	if (state.aborted) {
		// Nothing will consume this body; cancel it so the render's upstream
		// (a fetch response, a DB cursor held by the stream source) is
		// released now instead of at GC.
		if (completeBytes === null) await discardBody(response.body);
		return;
	}
	if ((completeBytes === null && !response.body) || !statusAllowsBody(response.status)) {
		if (completeBytes === null) void discardBody(response.body);
		if (state.finishBody && !await state.finishBody()) return;
		if (state.aborted) return;
		writeHeaders(res, response, state, bodylessLength(response.status, responseContentLength(response.headers), headOnly));
		res.end();
		releaseTurnIfFull(res);
		return;
	}
	// The application answered with this Response before, or read it itself.
	if (completeBytes === null && (response.body.locked || response.bodyUsed)) {
		const spent = await bodyIsSpent(response.body);
		if (state.aborted) return;
		if (spent) throw new SpentBodyError();
		completeBytes = EMPTY;
	}

	// HEAD: SvelteKit renders it as the GET - its endpoint lane routes HEAD to
	// the GET handler and hands that Response back unchanged, and pages render
	// in full - and leaves dropping the body to the server. node would drop the
	// bytes, but reading them would still cost the whole render, so the body is
	// never read: the declared Content-Length is reported or none. No encoding
	// is negotiated for it either: the length named is the identity one and no
	// Content-Encoding or Vary of the adapter's own accompanies it, so a HEAD
	// sent with Accept-Encoding sees a consistent identity header set rather
	// than the coded length the GET would carry (RFC 9110 9.3.2 lets a HEAD
	// omit fields settled only while generating the content; the GET's coded
	// length is one).
	if (headOnly) {
		if (completeBytes === null) void discardBody(response.body);
		writeHeaders(res, response, state, bodylessLength(response.status, responseContentLength(response.headers), true));
		res.end();
		releaseTurnIfFull(res);
		return;
	}

	const preRead = completeBytes;
	if (preRead !== null) {
		const declared = declaredBodyLength(response);
		if (declared !== null && preRead.byteLength !== declared) {
			await writeDeclaredBody(res, response, state, () => ({ done: true }), declared, preRead);
			return;
		}
		if (state.finishBody && !await state.finishBody()) return;
		if (state.aborted) return;
		if (preRead.byteLength === 0) {
			writeHeaders(res, response, state, 0, '', shared);
			res.end();
			releaseTurnIfFull(res);
			return;
		}
		return writeComplete(res, response, state, preRead, acceptEncoding, shared);
	}
	const reader = response.body.getReader();
	const cancel = () => { reader.cancel().catch(() => {}); };
	state.cancelResponse = cancel;
	let streaming = false;
	let streamDone = false;
	// Chunks read past the first, in the order they go out, then the read under way.
	/** @type {Uint8Array[]} */
	let ready = [];
	/** @type {Promise<ReadableStreamReadResult<unknown>> | null} */
	let pending = null;
	const next = () => {
		if (ready.length) return { done: false, value: ready.shift() };
		const read = pending ?? reader.read();
		pending = null;
		return read;
	};
	try {
		const declared = declaredBodyLength(response);
		const first = await reader.read();
		if (state.aborted) return;
		if (first.done) {
			noteEmptyBody(response.body);
			if (declared !== null && declared !== 0) {
				await writeDeclaredBody(res, response, state, next, declared, new Uint8Array());
				return;
			}
			if (state.finishBody && !await state.finishBody()) return;
			if (state.aborted) return;
			writeHeaders(res, response, state, 0);
			res.end();
			releaseTurnIfFull(res);
			return;
		}
		let firstBytes = responseChunkBytes(first.value);
		const readAhead = (declared === null || declared <= MAX_DYNAMIC_COMPRESS_BYTES) &&
			!/^text\/event-stream/i.test(response.headers.get('content-type') ?? '');
		const allowance = readAhead ? { spent: false } : undefined;
		let complete;
		try {
			const second = await readReady(reader, allowance);
			complete = second.done;
			pending = second.pending ?? null;
			if (!state.aborted && !complete && pending === null) {
				ready = [responseChunkBytes(second.value)];
				if (allowance) {
					const ahead = await readReadyChunks(reader, firstBytes, ready[0], MAX_DYNAMIC_COMPRESS_BYTES, allowance, state);
					complete = ahead.done;
					pending = ahead.pending;
					// Only a complete body is joined. A stream writes its chunks one
					// by one and drops each, so a slow client does not hold them.
					ready = ahead.parts;
					if (complete) {
						firstBytes = ready.length === 1 ? ready[0] : Buffer.concat(ready);
						if (firstBytes.byteLength !== ahead.total) throw new TypeError('Detached response chunk');
						ready.length = 0;
					} else firstBytes = ready.shift() ?? new Uint8Array();
				}
			}
		} finally {
			if (allowance) releaseReadAllowance(allowance);
		}
		if (state.aborted) return;
		if (declared !== null && (!complete || firstBytes.byteLength !== declared)) {
			const written = writeDeclaredBody(res, response, state, next, declared, firstBytes);
			firstBytes = null;
			await written;
			return;
		}
		if (complete) {
			if (state.finishBody && !await state.finishBody()) return;
			if (state.aborted) return;
			return writeComplete(res, response, state, firstBytes, acceptEncoding, shared);
		}

		// Streamed, so node frames it chunked: every request here is HTTP/1.1.
		// A ready second chunk accompanies the first; a pending one is read
		// after the prefix is written. The writer reads on without asking
		// either whether the socket drained. In the request's own turn the
		// line holds every write; once they fill the native tier's cork, the
		// hold ends and a full buffer is the socket's, which is waited on.
		writeHeaders(res, response, state, null);
		streaming = true;
		res.write(firstBytes);
		// The stream can stay open for hours after its prefix went out.
		firstBytes = null;
		if (ready.length) res.write(ready.shift());
		releaseTurnIfFull(res);
		for (;;) {
			const read = await next();
			if (read.done) { streamDone = true; break; }
			if (state.aborted) break;
			const value = responseChunkBytes(read.value);
			const accepted = res.write(value);
			releaseTurnIfFull(res);
			if (!accepted) {
				const drained = await waitForDrain(res);
				if (!drained) {
					if (!state.aborted) {
						state.closedByServer = true;
						res.destroy();
						streaming = false;
					}
					break;
				}
				if (state.aborted) break;
			}
		}
	} finally {
		if (state.cancelResponse === cancel) state.cancelResponse = null;
		if (streaming && !state.aborted) {
			if (streamDone && (!state.finishBody || await state.finishBody())) {
				res.end();
				releaseTurnIfFull(res);
			} else if (!state.aborted) {
				state.closedByServer = true;
				cut(res);
			}
		}
		reader?.cancel().catch(() => {});
		reader?.releaseLock();
	}
}

/**
 * Close the connection under an answer that cannot go on: a source that
 * failed, a chunk that is not bytes, a reader that did not drain in time.
 * The native tier's close sends what it had handed to the socket and drops
 * what its cork still holds. In the request's own turn the line holds every
 * write corked, so the client gets nothing of the answer while those writes
 * fit the native tier's cork; past it, and in a later turn, the bytes written
 * before the failure go out first, and a chunked answer is cut before its
 * terminal chunk, node's chunk ending with its CRLF where the native tier's
 * last one does not. A response queued behind an answer node is still
 * writing has no socket of its own yet, and the connection is closed under
 * that answer, cut where it stands, as the native tier's close cuts it.
 *
 * A body cut against its declared length sends the prefix it wrote in its
 * own turn too, as the native tier's close at the check phase does. While a
 * pipelined read is still held, its close drops what the read corked, as the
 * native tier's close inside a read does; the hold keeps the socket corked, so
 * no flush could finish there.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {boolean} [flushPrefix] the writer wrote a declared-length prefix
 */
function cut(res, flushPrefix = false) {
	const socket = res.socket;
	if (socket === null) {
		res.req.socket.destroy();
		return;
	}
	if (!httpReadHeld(socket) && (flushPrefix || !inOwnTurn(res))) {
		// Node 24.22.0 introduced coalescing for auto-corked HTTP chunks.
		// Flush the message buffer before destroying the socket. Ending the
		// response normally would write a terminating chunk for a truncated body.
		if (!res.destroyed) while (res.writableCorked > 0) res.uncork();
		if (!socket.destroyed) while (socket.writableCorked > 0) socket.uncork();
		if (!socket.destroyed && socket.writableLength > 0) {
			// Close after pending transport writes without ending the HTTP body.
			socket.once('close', drainDeadline(res, () => socket.destroy()));
			socket.destroySoon();
			return;
		}
	}
	res.destroy();
}

/**
 * Whether a Vary header value already names `Accept-Encoding` or `*`.
 * @param {string} value
 * @returns {boolean}
 */
export function varyIncludesAcceptEncoding(value) {
	if (!value) return false;
	const parts = value.split(',');
	for (let i = 0; i < parts.length; i++) {
		const token = parts[i].trim().toLowerCase();
		if (token === 'accept-encoding' || token === '*') return true;
	}
	return false;
}

// Fetch Headers values hold one byte per character, as node writes them.
const NEEDS_HEADER_CHECK = /[^\t\x20-\x7e]/;

function extractResponseHeaders(response) {
	/** @type {string[]} */
	const flat = [];
	const nativeHeaders = response.headers instanceof Headers;
	let hasContentTypeOptions = false;
	let hasSetCookie = false;
	let varyIndex = -1;
	let etagIndex = -1;
	const nominated = responseConnectionHeaders(response.headers);
	for (const [key, value] of response.headers) {
		if (key === 'set-cookie') { hasSetCookie = true; continue; }
		if (key === 'content-length' || key === 'date' || isResponseHopHeader(key, nominated)) continue;
		if (!nativeHeaders) validateHeaderName(key);
		if (key === 'x-content-type-options') hasContentTypeOptions = true;
		if (typeof value !== 'string' || NEEDS_HEADER_CHECK.test(value)) validateHeaderValue(key, value);
		if (key === 'vary') varyIndex = flat.length + 1;
		if (key === 'etag') etagIndex = flat.length + 1;
		flat.push(key, /** @type {string} */ (value));
	}
	/** @type {string[] | null} */
	let cookiesOut = null;
	if ((hasSetCookie || !nativeHeaders) && !nominated?.has('set-cookie')) {
		const cookies = response.headers.getSetCookie();
		if (cookies.length > 0) {
			cookiesOut = [];
			for (let i = 0; i < cookies.length; i++) {
				const c = cookies[i];
				if (typeof c !== 'string' || NEEDS_HEADER_CHECK.test(c)) validateHeaderValue('set-cookie', c);
				cookiesOut.push(/** @type {string} */ (c));
			}
		}
	}
	if (!hasContentTypeOptions) flat.push('x-content-type-options', 'nosniff');
	return { flat, cookiesOut, varyIndex, etagIndex };
}

/**
 * Write the response headers, with the Content-Length this writer settled on
 * in place of any the Response declared.
 *
 * `x-content-type-options: nosniff` is filled in when the response did not set
 * one - the header is safe in every legitimate scenario (it tells the browser
 * not to MIME-sniff away the server's declared content-type) and closes a
 * known MIME-confusion vector for any SSR response whose author forgets to
 * set it. Apps that want a different policy include their own header on the
 * Response. Other header defaults (Referrer-Policy, X-Frame-Options, CSP) are
 * intentionally NOT defaulted here: CSP needs app-specific care for
 * inline-hydration / iframe shapes, X-Frame-Options breaks legitimate embeds,
 * and Referrer-Policy choices vary by app. Those are app-level decisions and
 * the right tier is `hooks.server.js`.
 *
 * A status node cannot write, or a header it refuses (a name or value with
 * characters it will not put on the wire), throws before anything is staged
 * or the response is marked as started, so the lane answers it as any other
 * failure of the render: its event, and the 500 carrying the request id.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {Pick<Response, 'status' | 'headers'>} response
 * @param {{ responseStarted?: boolean }} state marked started once the
 *   headers are staged
 * @param {number | null} length the Content-Length to write, or null for none
 * @param {string} [encoding] the content coding the body was sent with
 * @param {SharedResponse | null} [shared]
 */
function writeHeaders(res, response, state, length, encoding = '', shared = null) {
	// Normalize the application headers once. Waiters negotiate independently
	// and reuse only the serialized fields for their selected representation.
	const headers = shared ? shared.headerTuples ??= extractResponseHeaders(response) : extractResponseHeaders(response);
	const { cookiesOut, varyIndex, etagIndex } = headers;
	const key = encoding || 'identity';
	let flat = shared && headers[key];
	if (!flat) {
		flat = shared ? headers.flat.slice() : headers.flat;
		if (encoding) {
			if (etagIndex !== -1) flat[etagIndex] = weakenStrongEtag(flat[etagIndex]);
			flat.push('content-encoding', encoding);
			if (varyIndex === -1) flat.push('vary', 'Accept-Encoding');
			else if (!varyIncludesAcceptEncoding(flat[varyIndex])) {
				flat[varyIndex] = flat[varyIndex] ? flat[varyIndex] + ', Accept-Encoding' : 'Accept-Encoding';
			}
		}
		if (length !== null) flat.push('content-length', String(length));
		if (shared) headers[key] = flat;
	}
	if (res instanceof ServerResponse) {
		if (cookiesOut !== null) {
			if (shared) flat = flat.slice();
			for (let i = 0; i < cookiesOut.length; i++) flat.push('set-cookie', cookiesOut[i]);
		}
		state.responseStarted = true;
		res.writeHead(response.status, flat);
	} else {
		for (let i = 0; i < flat.length; i += 2) res.setHeader(flat[i], flat[i + 1]);
		if (cookiesOut !== null) res.setHeader('set-cookie', cookiesOut);
		state.responseStarted = true;
		res.writeHead(response.status);
	}
	markShortHttpStatus(res);
}

/**
 * Renew the deadline only when the pending write made progress. Node's
 * writableLength counts an entire write until its callback runs. For a
 * single large write, consult the native queue too when available, as
 * net.Socket does for its own timeouts. Incoming traffic does not count.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {() => void} expire
 */
function drainDeadline(res, expire) {
	const nativeQueue = () => {
		const handle = /** @type {any} */ (res.socket)?._handle;
		// TLS counts a write as pending until all of it is out. The socket below it moves.
		return (handle?._parent ?? handle)?.writeQueueSize;
	};
	let pending = res.writableLength;
	let queued = nativeQueue();
	// A write that filled the buffer can still be auto-corked until the
	// next tick. Take its native baseline once the write has been submitted.
	// Node before 24.22 corks the socket for it and reports nothing on `res`.
	if (!queued && (res.writableCorked || res.socket?.writableCorked)) setImmediateTimer(() => { queued = nativeQueue(); });
	let timer = setTimer(check, RESPONSE_DRAIN_TIMEOUT_MS);
	timer.unref?.();
	function check() {
		const remaining = res.writableLength;
		const native = nativeQueue();
		if (remaining < pending || native < queued) {
			pending = remaining;
			queued = native;
			timer = setTimer(check, RESPONSE_DRAIN_TIMEOUT_MS);
			timer.unref?.();
		} else {
			expire();
		}
	}
	return () => clearTimer(timer);
}

/**
 * @param {import('node:http').ServerResponse} res
 * @returns {Promise<boolean>} true when drained, false on close or a stall
 */
function waitForDrain(res) {
	return new Promise((resolve) => {
		const done = (ok) => {
			cancelDeadline();
			res.off('drain', onDrain);
			res.off('close', onClose);
			resolve(ok);
		};
		const onDrain = () => done(true);
		const onClose = () => done(false);
		const cancelDeadline = drainDeadline(res, onClose);
		res.once('drain', onDrain);
		res.once('close', onClose);
	});
}

/**
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 * @param {Record<string, string>} headers - policy-collected header bag (also
 *   installed as req.headers by the caller, so SvelteKit sees the same values)
 * @param {string} remoteAddress - effective client-facing socket address
 * @param {{ aborted: boolean }} state
 * @param {string} [directAddress] - direct socket peer; decides ADDRESS_HEADER trust
 */
export function handleSSR(req, res, headers, remoteAddress, state, directAddress = remoteAddress) {
	const directPeerTrusted = (tracingEnabled || !origin) && isTrustedProxyPeer(directAddress, remoteAddress);
	if (!tracingEnabled) {
		return handleSSRTraced(req, res, headers, remoteAddress, state, directAddress, directPeerTrusted, null);
	}
	return traceHttp('adapter.http.ssr', res, {
		kind: 'server',
		parent: incomingTraceContext(headers, directPeerTrusted),
		attributes: {
			'http.request.method': req.method,
			'network.protocol.name': 'http'
		}
	}, (span) => handleSSRTraced(req, res, headers, remoteAddress, state, directAddress, directPeerTrusted, span));
}

/** @param {unknown} span the active tracing span, or null without a provider */
async function handleSSRTraced(req, res, headers, remoteAddress, state, directAddress, directPeerTrusted, span) {
	const requestId = resolveRequestId(headers['x-request-id']) || randomUuid();
	state.requestId = requestId;
	try {
		// A request whose Host (or configured proxy header) cannot be part of an
		// origin is the client's fault, and refused before any body is read, as
		// the admin and auth lanes refuse it.
		let base_origin;
		try {
			base_origin = origin || get_origin(headers, directPeerTrusted);
		} catch {
			send400(res);
			return;
		}

		/** @type {Request | null} */
		let request;
		try {
			request = buildRequest(req, base_origin, headers, state, res);
		} catch {
			send400(res);
			return;
		}
		if (request === null) {
			send413(res);
			return;
		}

		// Branch at definition time on the module-level constant address_header.
		// In the common case (no proxy), the closure captures only remoteAddress
		// and V8 sees a trivially-inlinable one-liner. When address_header IS set,
		// the closure captures the full set of proxy variables.
		const getClientAddress = address_header
			? () => {
				if (!(address_header in headers) && untrustedHop(trusted_proxies, remoteAddress, directAddress) === null) {
					throw new Error(
						`Address header was specified with ${ENV_PREFIX + 'ADDRESS_HEADER'}=${address_header} but is absent from request`
					);
				}
				return resolveClientIp(remoteAddress, headers, directAddress);
			}
			: () => canonicalizeAddress(remoteAddress);

		// Inherit live getters while keeping the id local to this request.
		const requestPlatform = Object.create(platform);
		requestPlatform.requestId = requestId;

		const method = request.method;
		const headOnly = method === 'HEAD';

		// Dedup: concurrent uncredentialed GETs for the same key may share one
		// render. A request leads a render others may wait for only when a
		// render of its key, for its Accept, answered publicly within the last
		// 30 s (ssrPublic), and waits only for a leader that sent the same
		// Accept; each key has at most one render in flight per Accept. The
		// leader's answer goes to the waiters only if it, too, is public and
		// complete within the cap, and each waiter renders for itself
		// otherwise. When a leader's client goes away its waiters are let go at
		// once, its render is neither shared nor noted, and one of them leads
		// in its place. This prevents redundant SSR work during traffic spikes
		// on public pages.
		//
		// Only public responses enter the sharing buffer. Private answers
		// are written directly, with the same bound on reading ahead.
		//
		// Sharing is skipped for:
		//   - Non-GET methods (HEAD must never consume the response body)
		//   - Credentialed requests, and requests whose answer depends on
		//     more than the key (requestMayShare)
		//   - A new leader while MAX_SSR_DEDUP requests render or read, or
		//     MAX_SSR_DEDUP_ACCEPTS renders of its key take waiters (safety valve)
		//
		// There is no opt-out header; a client that must reach the handler
		// itself sends a Cookie or `Cache-Control: no-cache`.
		const isCredentialedRequest = !!(headers.cookie || headers.authorization);
		// BREACH defense: suppress the accept-encoding signal for credentialed
		// requests so writeResponse() leaves the body uncompressed. Apps that
		// have audited their reflected-input surface can opt back in via the
		// COMPRESS_CREDENTIALED module flag.
		const respAcceptEncoding = (isCredentialedRequest && !COMPRESS_CREDENTIALED)
			? ''
			: headers['accept-encoding'];

		if (method === 'GET' && !isCredentialedRequest) {
			const dedupKey = sharingKey(base_origin, req.url, headers);
			const accept = headers.accept;
			let existing = dedupKey === null ? undefined : inflightRender(dedupKey, accept);
			// Waiter. A render for another Accept is not this request's answer,
			// and waiting for it would only delay its own. A waiter whose leader
			// went away waits for the render that takes its place, and follows
			// at most two leaders before it renders for itself.
			for (let round = 0; existing !== undefined && round < 2; round++) {
				const shared = await waitForRender(existing, state);
				if (state.aborted) return;
				if (shared) {
					await writeResponse(res, shared.response, state, respAcceptEncoding, headOnly, shared);
					return;
				}
				// The leader's answer was not shareable: render our own.
				if (!existing.departed) break;
				existing = inflightRender(/** @type {string} */ (dedupKey), accept);
			}
			/** @type {InflightRender | null} */
			let entry = null;
			const settle = (/** @type {SharedResponse | null} */ shared) => {
				if (entry === null || entry.settled) return;
				entry.settled = true;
				entry.result = shared;
				const list = ssrInflight.get(/** @type {string} */ (dedupKey));
				if (list !== undefined) {
					const at = list.indexOf(entry);
					if (at !== -1) list.splice(at, 1);
					if (list.length === 0) ssrInflight.delete(/** @type {string} */ (dedupKey));
				}
				const waiters = entry.waiters;
				if (waiters !== null) {
					entry.waiters = null;
					for (const finish of waiters) finish(shared);
					waiters.clear();
				}
			};
			// A place among the MAX_SSR_DEDUP requests that render as leaders or
			// read into the sharing buffer. It is given back once the answer is
			// read and settled, before it is written, so a slow reader holds none.
			let holds = false;
			const release = () => { if (holds) { holds = false; ssrHeld--; } };
			/** @type {(() => void) | null} */
			let depart = null;
			if (dedupKey !== null && existing === undefined && ssrHeld < MAX_SSR_DEDUP && !state.aborted && !state.signal?.aborted) {
				const renders = ssrInflight.get(dedupKey);
				if ((renders === undefined || renders.length < MAX_SSR_DEDUP_ACCEPTS) && ssrPublic.has(dedupKey, accept)) {
					// Leader: register the entry before any await so waiters attach to it
					const leaderEntry = /** @type {InflightRender} */ ({
						accept,
						departed: false,
						settled: false,
						result: null,
						waiters: null
					});
					entry = leaderEntry;
					if (renders === undefined) ssrInflight.set(dedupKey, [leaderEntry]);
					else renders.push(leaderEntry);
					holds = true;
					ssrHeld++;
					// A render whose client went away may have seen its request
					// signal abort, and its answer may show it, so it is not handed
					// on: the waiters are let go when the client goes, not after
					// the render, and its place goes back with them. The
					// disconnect calls state.cancelResponse, which nothing else
					// holds while the render runs.
					depart = () => {
						if (!leaderEntry.settled) {
							leaderEntry.departed = true;
							settle(null);
						}
						release();
					};
				}
			}
			let judged = false;
			// What this request's answer says about its key, unless its signal
			// aborted (its client went away, or the server is stopping): such
			// a render says nothing reliable about the key.
			const note = (/** @type {boolean} */ publicly) => {
				judged = true;
				if (dedupKey !== null && !state.signal?.aborted) ssrPublic.note(dedupKey, accept, publicly);
			};

			try {
				if (depart !== null) state.cancelResponse = depart;
				const response = await server.respond(request, { platform: requestPlatform, getClientAddress });
				if (state.cancelResponse === depart) state.cancelResponse = null;
				if (state.aborted) {
					if (depart !== null) depart();
					else settle(null);
					void discardBody(response.body);
					return;
				}

				const bufferable = !!response.body && !response.body.locked && !response.bodyUsed && isDedupBufferable(response) &&
					!declaresBodyPastCap(response, MAX_SSR_DEDUP_BODY);
				if (bufferable) {
					try { validateResponseWithBody(response); }
					catch (error) { response.body.cancel().catch(() => {}); throw error; }
				}
				if (!bufferable || !responseMayBeShared(response)) {
					note(false);
					settle(null);
					release();
					await writeResponse(res, response, state, respAcceptEncoding, headOnly);
					return;
				}
				if (!holds) {
					// Every place is taken: written as it streams, and saying
					// nothing about whether the key answers publicly.
					if (ssrHeld >= MAX_SSR_DEDUP) {
						judged = true;
						await writeResponse(res, response, state, respAcceptEncoding, headOnly);
						return;
					}
					holds = true;
					ssrHeld++;
				}
				const read = await readBodyUpTo(response.body, MAX_SSR_DEDUP_BODY, state);
				if (state.aborted) {
					// The read's own cancel answered the disconnect; a leader's
					// waiters are let go as departed, so one of them leads.
					if (depart !== null) depart();
					else settle(null);
					if (!read.complete) read.stream.cancel().catch(() => {});
					return;
				}
				if (read.complete) {
					// Application streams can change the headers while producing the body.
					validateResponseWithBody(response);
					const shareable = responseMayBeShared(response);
					note(shareable);
					// Snapshot metadata before any asynchronous compression. Later
					// changes to the application's headers must not reach waiters.
					const shared = shareable && !state.signal?.aborted
						? { response: snapshotResponse(response), body: read.bytes }
						: null;
					settle(shared);
					release();
					await writeResponse(res, shared?.response ?? response, state, respAcceptEncoding, headOnly, shared, read.bytes);
				} else {
					const init = { status: response.status, statusText: response.statusText, headers: response.headers };
					let own;
					try { own = new Response(read.stream, init); }
					catch (error) { read.stream.cancel().catch(() => {}); throw error; }
					note(false);
					settle(null);
					release();
					await writeResponse(res, own, state, respAcceptEncoding, headOnly);
				}
			} catch (err) {
				// A render that failed before its answer was judged is no public
				// answer: waiting for its key would only cost a second render.
				if (!judged && !state.aborted) note(false);
				if (state.aborted && depart !== null) depart();
				else settle(null);
				throw err;
			} finally {
				if (depart !== null && state.cancelResponse === depart) state.cancelResponse = null;
				settle(null);
				release();
			}
			return;
		}

		// Normal (non-dedup) path
		const response = await server.respond(request, { platform: requestPlatform, getClientAddress });
		if (state.aborted) {
			void discardBody(response.body);
			return;
		}
		await writeResponse(res, response, state, respAcceptEncoding, headOnly);
	} catch (err) {
		recordTraceException(span, err);
		if (state.aborted && !state.closedByServer) return;
		if (isPayloadTooLargeError(err)) {
			// The limit can also trip mid-stream, through a route that pipes the
			// request body into its response: the reader rejection aborts the
			// exchange in the stream teardown, and a 413 written there would be
			// a second response into a closed exchange - same rule as the 500.
			if (!state.aborted && !state.responseStarted) send413(res);
			return;
		}
		emitOperationalEvent({
			source: 'svelte-adapter-ws',
			component: 'runtime.ssr',
			event: 'runtime.ssr.failed',
			severity: 'error',
			dataClass: 'application',
			message: 'SvelteKit request handling failed.',
			attributes: { requestId, error: diagnosticError(err) }
		});
		// Once any byte of the real response has reached the wire, no error
		// response can be delivered: the streaming path has either ended or
		// abruptly closed the exchange, and writing a 500 into it would be a
		// second response. The event above is the failure's record.
		if (!state.aborted && !state.responseStarted) {
			send500(res, requestId, err instanceof SpentBodyError ? 'Fatal error: ' + err.message : undefined);
		}
	}
}

/** A route returned a Response whose body was read before. */
class SpentBodyError extends TypeError {
	constructor() {
		super('Response body is locked. ' +
			"This can happen when the response was already read (for example through 'response.json()' or 'response.text()').");
	}
}
