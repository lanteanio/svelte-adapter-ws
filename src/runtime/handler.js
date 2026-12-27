// The runtime aggregator the process entry imports. Module evaluation order
// here is the boot sequence: the SvelteKit Server initializes first (the
// bridges evaluate app-authored modules only after _init.js has run), then
// configuration is validated, the static index is built, and the node server
// is constructed around the request handler.

// Substituted by the adapter's build step; free identifiers until then.
/* global ENV_PREFIX */
/* global STATIC_HEADERS */
/* global STATIC_CACHE_CONTROL */
/* global WARMUP_PATHS */
/* global WS_ENABLED */
import './_init.js';
export { trace } from './tracing.js';
import { applyShouldUpgradeCallback, answerExpectations, closeLoopHold, refuseUnparsedForbiddenMethods, resumeAfterDeclinedUpgrade, takesWebSocketRoute } from './handler/http-helpers.js';
import http from 'node:http';
import { installHttpReads } from './handler/proxy-protocol.js';
import { closeIdleConnectionsLate, closeStalledResponses } from './handler/stalled-responses.js';
import path from 'node:path';
import { isMainThread, threadId, workerData } from 'node:worker_threads';
import { env } from './env.js';
import { monotonicNow, wallEpoch, setTimer, clearTimer } from './runtime.js';
import { ADAPTER_ERROR_IDS, adapterConsoleLine, adapterErrorMessage } from './error-registry.js';
import { emitLifecycleEvent } from './diagnostic.js';
import { base } from 'MANIFEST';
import {
	ssl_cert, ssl_key, is_tls, origin, xff_depth, body_size_limit,
	protocol_header, host_header, port_header, address_header, proxy_protocol
} from './handler/config.js';
import { declareSingleValuedProxyHeaders } from './utils/request-headers.js';
import { cacheDir, clientDir, prerenderedDir, paceStaticTlsWrites, _t_static } from './handler/static-assets.js';
import { staticCache, counters } from './handler/state.js';
import { beginMetricRegistration, containMetricInstrument, mirrorRegistry, createMetricRegistry, isBuiltInMetricsRegistry, replayBuiltInAdapterMetrics, withAdapterMetricsRegistration } from './utils/metrics.js';
import { metricsRegistry } from './metrics-bridge.js';
import { wireAssertionMetrics } from './utils/assertions.js';
import { HTTP_DURATION_BUCKETS } from './transport-metrics.js';
import { handleRequest as dispatchRequest, installRealtimeRoutes } from './handler/request.js';
import { start as lifecycleStart, shutdown as lifecycleShutdown, drain as drainRequests, closeConnections, dispose, beginDrain, lifecycleState, isDraining, shouldCloseHttp, abortInFlightRequests } from './handler/lifecycle.js';
import { whenAborted } from './utils/closing-hook.js';
import { platform } from './handler/platform.js';
import { stopPressureSampler } from './handler/pressure.js';
import { reconnect_dispersal_ms, ADMIN_PATH } from './handler/config.js';

export { beginDrain, lifecycleState, isDraining, dispose, platform };

// The cluster surface the worker branch of the process entry consumes: the
// relay receive pair delivers a sibling worker's pre-stamped publishes into
// this worker's local subscribers, and the two setters wire the shared-memory
// ring writer and the sender-side frame ceiling at worker startup.
export { relayPublish, relayPublishBatched, relayPublishCoalesced, signalRelayGaps, RELAY_RESYNC_CAP } from './handler/platform.js';
export { warmSSR, runWarmup } from './handler/warmup.js';
export { isWarmupRequest } from './handler/warmup-registry.js';
export { markRelayAttached } from './handler/state.js';
export { setRelayRingWriter, closeRelayRingWriter, setRelayFrameCeiling } from './handler/relay.js';

// The cluster metrics round trip. The worker branch of the process entry
// answers the primary's collect with this worker's mirrored values and hands
// the merged result back to whichever scrape asked for it.
export { collectLocalMetrics, resolveMetricsSnapshot } from './handler/metrics-snapshot.js';

/** @type {Promise<boolean> | null} */
let shutdownRun = null;

/**
 * Graceful shutdown, realtime included. ONE budget bounds the whole sequence:
 * the app's shutdown hook, the listen-socket close, the WebSocket drain and
 * the HTTP in-flight drain all race the same abort signal, so a phase that
 * eats the budget leaves the next ones nothing rather than its own allowance
 * again. The entry hands its signal and deadline in; a consumer that only
 * names `timeoutMs` gets the same sequence under a budget derived from it.
 *
 * @param {{ timeoutMs?: number, reason?: string | null, signal?: AbortSignal | null, deadline?: number | null, dispose?: boolean }} [opts]
 *   `timeoutMs` 0 or undefined with no `signal` is the no-budget spelling.
 *   `dispose` says that the caller runs `dispose()` afterwards.
 * @returns {Promise<boolean>} whether every in-flight request finished before
 *   the budget expired - the one thing an operator reading the exit needs
 */
export function shutdown(opts = {}) {
	// Idempotent: concurrent callers (a signal plus a programmatic call) share
	// one run, so live sockets get one advisory and one close frame, not two.
	if (shutdownRun === null) shutdownRun = runShutdown(opts);
	return shutdownRun;
}

/** @param {{ timeoutMs?: number, reason?: string | null, signal?: AbortSignal | null, deadline?: number | null, dispose?: boolean }} opts */
async function runShutdown(opts) {
	beginDrain();
	let signal = opts.signal ?? null;
	let deadline = opts.deadline ?? null;
	// The number an operator reads in the dropped-requests line: what the
	// caller configured, or what its deadline says is left when it handed in a
	// signal without one.
	const budgetMs = opts.timeoutMs && opts.timeoutMs > 0
		? opts.timeoutMs
		: (deadline !== null ? Math.max(0, deadline - wallEpoch()) : 0);
	// A caller that set only timeoutMs gets an expiry of its own, so the hook
	// and both drains are bounded by the number it configured rather than by
	// nothing. The entry passes its signal in and this arms nothing.
	/** @type {any} */
	let ownTimer = null;
	if (signal === null && budgetMs > 0) {
		const expiry = new AbortController();
		// Not unref'd: a disconnected render holds no handle, and without this
		// timer the process would exit before the shutdown finishes.
		ownTimer = setTimer(() => expiry.abort(), budgetMs);
		signal = expiry.signal;
		if (deadline === null) deadline = wallEpoch() + budgetMs;
	}
	try {
		// The hook, then the door: the listen socket closes only once the app
		// has had its say, and WebSocket clients are told to go only after
		// that - the order the hook is documented against.
		await lifecycleShutdown({ reason: opts.reason ?? null, signal, deadline, dispose: opts.dispose });
		stopPressureSampler();
		if (realtime) {
			// A WebSocket never ends on its own, so 'no budget' cannot mean 'wait
			// forever' here: SHUTDOWN_TIMEOUT=0 disables the HTTP in-flight budget
			// but the WS drain still closes holdouts after a 30s window. With a
			// budget the drain stops when the shared signal does.
			await realtime.drainSockets({
				dispersalMs: reconnect_dispersal_ms,
				deadlineMs: signal ? Infinity : 30_000,
				signal
			});
		}
		let drained = await Promise.race([
			drainRequests().then(() => true),
			whenAborted(signal).then(() => false)
		]);
		// Tell every request still open that it is about to be dropped, so a
		// handler that passed its signal on can stop: the stragglers of a drain
		// that ran out of budget. Ahead of closing the connections, whose closing
		// sockets would abort them with a bare disconnect.
		abortInFlightRequests();
		// The listener's own close does not fire while any accepted socket is
		// open, and closeAllConnections leaves a socket that took the upgrade
		// event alone - so the wait on it is bounded by the same signal, and a
		// connection still held past it is an exchange dropped at the budget
		// like any other. One line covers both: whichever ran out, the
		// operator reads the budget that expired and an ending that is not
		// clean.
		const closed = await closeConnections(signal);
		if (!drained || !closed) {
			drained = false;
			// The worker tag trails the invariant text so the line stays
			// findable by its documented prefix on every thread.
			console.error(adapterConsoleLine(
				ADAPTER_ERROR_IDS.SHUTDOWN_REQUESTS_DROPPED,
				`${Math.round(budgetMs)}ms)${isMainThread ? '' : ` [worker ${threadId}]`}; closing anyway - the requests still open at this point are dropped.`
			));
		}
		return drained;
	} finally {
		if (ownTimer !== null) clearTimer(ownTimer);
	}
}

// - Configuration validation -------------------------------------------------

if ((ssl_cert || ssl_key) && !is_tls) {
	throw new Error(adapterErrorMessage(ADAPTER_ERROR_IDS.TLS_INCOMPLETE,
		`${ENV_PREFIX}SSL_CERT and ${ENV_PREFIX}SSL_KEY must be set.\n` +
		`  ${ENV_PREFIX}SSL_CERT: ${ssl_cert ? 'set' : 'missing'}\n` +
		`  ${ENV_PREFIX}SSL_KEY: ${ssl_key ? 'set' : 'missing'}`
	));
}

if (isNaN(xff_depth) || xff_depth < 1) {
	throw new Error(
		`Invalid ${ENV_PREFIX}XFF_DEPTH: '${env('XFF_DEPTH', '1')}'. Must be a positive integer.`
	);
}

if (isNaN(body_size_limit)) {
	throw new Error(
		`Invalid ${ENV_PREFIX}BODY_SIZE_LIMIT: '${env('BODY_SIZE_LIMIT')}'. Please provide a numeric value.`
	);
}

if (!origin && !host_header && !protocol_header && !is_tls) {
	console.warn(
		'[svelte-adapter-ws] Warning: No ' + ENV_PREFIX + 'ORIGIN, ' + ENV_PREFIX + 'HOST_HEADER, or ' + ENV_PREFIX + 'PROTOCOL_HEADER configured. ' +
		'The server will use http:// with the request Host header. ' +
		'For production, configure one of:\n' +
		'  ' + ENV_PREFIX + 'ORIGIN=https://example.com (behind a TLS proxy, with ' + ENV_PREFIX + 'ADDRESS_HEADER=x-forwarded-for and ' + ENV_PREFIX + 'TRUSTED_PROXIES=<proxy-ip>)\n' +
		'  ' + ENV_PREFIX + 'SSL_CERT + ' + ENV_PREFIX + 'SSL_KEY for native TLS (no proxy needed)\n' +
		'  ' + ENV_PREFIX + 'PROTOCOL_HEADER=x-forwarded-proto + ' + ENV_PREFIX + 'HOST_HEADER=x-forwarded-host (only for apps serving several host names behind a proxy that refuses every other host name; see docs/proxies.md)\n' +
		'  See: https://svti.me/adapter-origin'
	);
}

// Tell the shared header collector which names THIS deployment reads as a
// single value, before anything listens. Repeated lines of a header the
// collector does not know about are comma-joined, which is right for a chain
// and wrong for these: `get_origin` refuses a joined protocol, host or port
// (every request would answer 400), and the client-IP resolver takes a
// joined address header's LEADING bytes, which are the client's rather than
// the proxy's. The names are operator-chosen, so only this layer knows them.
declareSingleValuedProxyHeaders([protocol_header, host_header, port_header, address_header]);

// - In-memory static file cache ----------------------------------------------

cacheDir(path.join(clientDir, base), base, true, STATIC_HEADERS, STATIC_CACHE_CONTROL);
cacheDir(path.join(prerenderedDir, base), base, false, STATIC_HEADERS, STATIC_CACHE_CONTROL);
const indexMs = (monotonicNow() - _t_static).toFixed(1);
emitLifecycleEvent('runtime.static.indexed', 'Static files indexed.',
	{ threadId, durationMs: Number(indexMs), entries: staticCache.size },
	() => console.log(`[svelte-adapter-ws] Static files indexed in ${indexMs}ms (${staticCache.size} entries)`));

// - Server construction ------------------------------------------------------

// Dynamic so a plain-HTTP build never evaluates the TLS import graph; the
// module reference is retained for the message-driven reload below.
const tlsModule = is_tls ? await import('./handler/tls.js') : null;

/**
 * Which requests the 'upgrade' listener takes: the WebSocket route's, see
 * `takesWebSocketRoute`, and only in a build that serves one. node otherwise
 * hands it every request that names `Connection: upgrade`. A declined request
 * is answered as an ordinary one, and so is whatever the client pipelined
 * behind it.
 *
 * @param {import('node:http').IncomingMessage} req
 */
const shouldUpgradeCallback = (req) => {
	if (realtime !== null && takesWebSocketRoute(req, realtime.wsPath())) return true;
	resumeAfterDeclinedUpgrade(req);
	return false;
};

/**
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 */
function handleRequest(req, res) {
	// One connection that pipelines requests without waiting for the answers keeps
	// the loop from everybody else, even though Node ends the read after 2 MiB.
	if (closeLoopHold(req.socket)) return;
	counters.inflightRequests++;
	dispatchRequest(req, res, counters);
}

/**
 * The fields of a writeHead call without Connection, in the form they were
 * given. The caller's object or cached array stays as it is.
 *
 * @param {import('node:http').OutgoingHttpHeaders | import('node:http').OutgoingHttpHeader[] | undefined} fields
 */
function withoutConnection(fields) {
	if (!fields) return fields;
	const kept = (name) => String(name).toLowerCase() !== 'connection';
	if (!Array.isArray(fields)) return Object.fromEntries(Object.entries(fields).filter(([name]) => kept(name)));
	if (Array.isArray(fields[0])) return fields.filter(([name]) => kept(name));
	return fields.filter((_, i) => kept(fields[i - i % 2]));
}

// A response that started before shutdown can commit its headers during
// drain. Let Node finish the body and retire the connection at that point.
class DrainResponse extends http.ServerResponse {
	/**
	 * @param {number} status
	 * @param {string | import('node:http').OutgoingHttpHeaders | import('node:http').OutgoingHttpHeader[]} [message]
	 * @param {import('node:http').OutgoingHttpHeaders | import('node:http').OutgoingHttpHeader[]} [headers]
	 */
	writeHead(status, message, headers) {
		if (shouldCloseHttp()) {
			this.shouldKeepAlive = false;
			// Node writes `Connection: close` itself unless a field names the
			// connection, as a static header or the 426 on the WebSocket path
			// can. Such a field wins over shouldKeepAlive.
			if (this.hasHeader('connection')) this.setHeader('connection', 'close');
			if (typeof message !== 'string') {
				headers ??= message;
				message = undefined;
			}
			headers = withoutConnection(headers);
		}
		return super.writeHead(status, message, headers);
	}
}

// The variable of uWebSockets.js for the largest request head, which
// envPrefix does not change. Without it the limit is the one of Node.
const headSetting = process.env.UWS_HTTP_MAX_HEADERS_SIZE || undefined;
if (headSetting !== undefined && (!/^[0-9]+$/.test(headSetting) || Number(headSetting) < 1 || Number(headSetting) > 0x7fffffff)) {
	throw new Error('UWS_HTTP_MAX_HEADERS_SIZE must be a positive whole number of bytes, for example 16384. It limits the request line and headers of a request.');
}
const maxHeaderSize = headSetting === undefined ? undefined : Number(headSetting);

export const server = tlsModule
	? tlsModule.createTlsServer(handleRequest, shouldUpgradeCallback, DrainResponse, maxHeaderSize)
	: http.createServer({ ServerResponse: DrainResponse, shouldUpgradeCallback, requireHostHeader: false, maxHeaderSize }, handleRequest);
// The same routing on a node that ignores the option, before 22.21 and 24.9.
applyShouldUpgradeCallback(server, shouldUpgradeCallback);
// Node ends a request after five minutes, however steadily its body arrives.
// The body reader closes a connection that is too slow, and headersTimeout
// stays. Set here, because the option would switch that one off as well.
server.requestTimeout = 0;
closeIdleConnectionsLate(server);
installHttpReads(server, proxy_protocol, WS_ENABLED);
// A client that stops reading keeps its connection for a minute.
closeStalledResponses(server, WS_ENABLED);
// A stalled TLS reader holds no encrypted copy of a large static body.
if (tlsModule) paceStaticTlsWrites(server);
// A method node's parser refuses is answered like the ones it accepts.
refuseUnparsedForbiddenMethods(server);
// A request's Expect is answered after its Host is checked, in its turn.
answerExpectations(server, handleRequest);

/**
 * Message-driven certificate reload: the cluster primary watches the cert
 * directory and broadcasts; each worker swaps its own secure context here.
 * No-op on a non-TLS server.
 */
export function reloadTls() {
	tlsModule?.reloadTls();
}

export { tlsReloadState } from './handler/tls-state.js';

// - Realtime lane ------------------------------------------------------------

const HTTP_ONLY_METHODS = ['get', 'post', 'put', 'patch', 'delete', 'options', 'head', 'other'];
const HTTP_ONLY_LABELS = Object.freeze(Object.fromEntries(
	HTTP_ONLY_METHODS.map((method) => [method, Object.freeze(Object.fromEntries(
		['ok', 'client_error', 'server_error', 'aborted'].map((outcome) => [outcome, Object.freeze({ method, outcome })])
	))])
));

/** @param {string} method @param {number} status @param {boolean} aborted */
function httpOnlyLabels(method, status, aborted) {
	const key = String(method || '').toLowerCase();
	const outcome = aborted ? 'aborted' : status >= 500 ? 'server_error' : status >= 400 ? 'client_error' : 'ok';
	return HTTP_ONLY_LABELS[HTTP_ONLY_METHODS.includes(key) ? key : 'other'][outcome];
}

// Default runtime metrics binder for HTTP-only deployments (`WS_ENABLED === false`).
// Overridden inside `if (WS_ENABLED)` when realtime.js installs the full WebSocket + HTTP binder.
counters.activeMetricsRegistry = null;
counters.metricsSampleHook = null;
counters.publishOutcomeHook = null;
counters.httpRequestHook = null;
counters.relayFrameRefusedHook = null;
counters.egressRefusedHook = null;
counters.egressEvictedHook = null;
counters.setMetricsHandler = (registry) => {
	const prevActive = counters.activeMetricsRegistry;
	const mirrorTx = beginMetricRegistration(registry);
	let mHttpRequests;
	let hHttpDuration;
	let METRICS;
	try {
		METRICS = mirrorRegistry(registry, false);
		if (METRICS == null) {
			mirrorTx.rollback();
			return;
		}
		withAdapterMetricsRegistration(registry, () => {
			mHttpRequests = containMetricInstrument(METRICS?.counter(
				'http_requests_total', 'Completed HTTP requests by bounded method and outcome', ['method', 'outcome']
			));
			hHttpDuration = containMetricInstrument(METRICS?.histogram?.(
				'http_request_duration_seconds', 'HTTP request completion duration in seconds', {
					labelNames: ['method', 'outcome'],
					buckets: [...HTTP_DURATION_BUCKETS]
				}
			));
			wireAssertionMetrics(METRICS);
		});
	} catch (err) {
		mirrorTx.rollback();
		throw err;
	}
	mirrorTx.commit();
	if (prevActive != null && isBuiltInMetricsRegistry(prevActive) && prevActive !== registry) {
		replayBuiltInAdapterMetrics(prevActive, METRICS);
	}
	counters.httpRequestHook = mHttpRequests === undefined && hHttpDuration === undefined
		? null
		: (method, status, aborted, seconds) => {
			const labels = httpOnlyLabels(method, status, aborted);
			mHttpRequests?.inc(labels);
			hHttpDuration?.observe(labels, seconds);
		};
	counters.activeMetricsRegistry = registry;
};
// Resolve the binder at first use, after the WebSocket module has installed
// its combined binder on builds with realtime routes.
counters.ensureBuiltInMetrics = () => {
	const existing = counters.activeMetricsRegistry ?? metricsRegistry;
	if (existing != null) return existing;
	const builtIn = createMetricRegistry({ builtIn: true });
	counters.setMetricsHandler(builtIn);
	return counters.activeMetricsRegistry ?? builtIn;
};

/** @type {typeof import('./handler/realtime.js') | null} */
let realtime = null;
if (WS_ENABLED) {
	// Dynamic so a JSON-only (websocket-less) build never evaluates the ws
	// import graph. The await rides module top-level await like _init.js.
	realtime = await import('./handler/realtime.js');
	// The admin route reads the app's handler module through the same bridge
	// realtime.js does, so it may only be loaded from inside this branch: the
	// WS_HANDLER placeholder resolves in a websocket-enabled build alone.
	const admin = await import('./handler/admin.js');
	server.on('upgrade', (req, socket, head) => {
		// A refused handshake can be followed by the next one in the same read.
		if (closeLoopHold(socket)) return;
		void realtime?.handleUpgrade(req, socket, head).catch(() => {
			try { socket.destroy(); } catch { /* already gone */ }
		});
	});
	installRealtimeRoutes({
		wsPath: realtime.wsPath(),
		tryAuthenticateRoute: realtime.AUTH_ENDPOINT !== null ? realtime.tryAuthenticateRoute : null,
		serveWsPathGet: realtime.serveWsPathGet,
		tryWaitingRoomRoute: realtime.tryWaitingRoomRoute,
		tryAdminRoute: admin.adminMounted ? admin.tryAdminRoute : null,
		exactPaths: realtime.exactPaths()
	});
	if (realtime.AUTH_ENDPOINT !== null) {
		emitLifecycleEvent('runtime.websocket.auth-registered', 'WebSocket auth endpoint registered.',
			{ threadId, path: realtime.AUTH_ENDPOINT },
			() => console.log(`[svelte-adapter-ws] WebSocket auth endpoint registered at ${realtime.AUTH_ENDPOINT}`));
	}
	emitLifecycleEvent('runtime.websocket.registered', 'WebSocket endpoint registered.',
		{ threadId, path: realtime.wsPath() },
		() => console.log(`[svelte-adapter-ws] WebSocket endpoint registered at ${realtime.wsPath()}`));
	if (realtime.wsPath() !== '/ws') {
		emitLifecycleEvent('runtime.websocket.client-path', 'The client must use the configured WebSocket path.',
			{ threadId, path: realtime.wsPath() },
			() => console.log(`[svelte-adapter-ws] Client must match: connect({ path: '${realtime.wsPath()}' })`));
	}
	if (admin.adminMounted) {
		emitLifecycleEvent('runtime.admin.registered', 'Admin route registered.',
			{ threadId, path: ADMIN_PATH },
			() => console.log(`[svelte-adapter-ws] Admin route registered at ${ADMIN_PATH}/*`));
		// The adapter cannot see whether the app's admin() handler gates its own
		// requests, so it says so once at boot. An operator who HAS gated it sets
		// `adminAuthAcknowledged: true` to silence the line - a warning that
		// cannot be turned off after the operator has acted on it is how a log
		// learns to be ignored, which costs more than it buys.
		if (!admin.ADMIN_AUTH_ACKNOWLEDGED) {
			console.warn(
				`[svelte-adapter-ws] Warning: Admin route ${ADMIN_PATH}/* is mounted with NO adapter-level ` +
				'authentication. It is publicly reachable unless the app\'s admin() ' +
				'handler gates it (e.g. by validating a session cookie or bearer token). ' +
				'Set websocket.adminAuthAcknowledged: true once it is gated to silence this.'
			);
		}
	}
}

export { realtime };

/**
 * Bind and boot: listen, run the app's init hook, warm the SSR path, commit
 * readiness. The init hook receives `workerData.app` - the value the app's
 * primaryInit returned in cluster mode, replayed identically to every worker
 * and respawn; null single-process and when no primaryInit is configured.
 *
 * @param {string} host
 * @param {number} port
 * @param {{ listen?: boolean, reusePort?: boolean }} [opts] - `listen: false`
 *   boots the full app without binding (a cluster compute worker);
 *   `reusePort: true` binds with SO_REUSEPORT (a cluster io worker).
 * @returns {Promise<void>}
 */
export async function start(host, port, opts = {}) {
	// The drain latch belongs to ONE lifecycle. Read before lifecycleStart,
	// which re-arms the state itself, so this sees the closed lifecycle it is
	// replacing rather than the fresh one. The latch is what makes two
	// concurrent callers share a single drain, so it is cleared between
	// lifecycles and never within one.
	if (lifecycleState() === 'closed') {
		shutdownRun = null;
		realtime?.resetSocketDrain();
	}
	return lifecycleStart(server, host, port, {
		warmupPaths: WARMUP_PATHS,
		listen: opts.listen,
		reusePort: opts.reusePort,
		// Unconditional: the certificate watch is armed here whether or not this
		// build carries a realtime lane, and it must be armed after the bind so
		// a directory that vanished during boot reads as a dead watch rather
		// than a healthy one.
		beforeReady: async () => {
			tlsModule?.armTlsWatch();
			if (realtime) await realtime.fireInitOnce(workerData?.app ?? null, workerData?.startupNotices);
		}
	});
}

