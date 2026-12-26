// Boot and shutdown lifecycle: the state machine the readiness probe reports
// and graceful drain walks.
//
// States: 'starting' -> 'ready' -> 'draining' -> 'closed'. The listen socket
// is bound while still 'starting' so the kernel queues connections during a
// rolling restart (lossless handover); readiness flips to 'ready' only after
// the warmup pass, so a balancer never routes a cold instance.

import { isMainThread, threadId, workerData } from 'node:worker_threads';
import { emitLifecycleEvent, emitOperationalEvent } from '../diagnostic.js';
import { ADAPTER_ERROR_IDS } from '../error-registry.js';
import { createConnectionCeiling, peerKey } from '../utils/connection-ceiling.js';
import { parseIpLiteral } from '../utils/address.js';
import { countOpenFds, readFdLimits, LOW_FD_SOFT_LIMIT } from '../utils/fd-limit.js';
import { emitOperationalDiagnostic, listenFailureDiagnostic } from '../utils/operational-diagnostic.js';
import { monotonicNow, setTimer, setImmediateTimer, clearTimer } from '../runtime.js';
import { counters, requestSignals } from './state.js';
import { address_header, is_tls, proxy_protocol, trusted_proxies } from './config.js';
import { runWarmup } from './warmup.js';
import { advertiseReplayAuthority, releaseAdvertisedReplayAuthority } from '../utils/epoch.js';
import { platform } from './platform.js';
import { subscribedTopics } from './topic-registry.js';
import { wsModule } from '../ws-handler-bridge.js';
import { runClosingHook, whenAborted } from '../utils/closing-hook.js';
import { reportInitHookError } from '../utils/hook-failure-diagnostic.js';
import { onExchangeClosed } from './http-helpers.js';
import { RequestAbort } from '../utils/request-signal.js';
import { takeWaitingConnections } from '../utils/accept-queue.js';

// Re-exported here as well as from handler.js: the reload record is read
// against a built runtime through whichever of the two a caller reached for.
export { tlsReloadState } from './tls-state.js';

/** @type {'starting' | 'ready' | 'draining' | 'closed'} */
let lifecycle_state = 'starting';

/** @type {import('node:http').Server | import('node:https').Server | null} */
let httpServer = null;

let openedSocketCount = 0;

/** @type {ReturnType<typeof createConnectionCeiling> | null | undefined} null without a limit to read */
let connectionCeiling;
/** The address of the connections that were counted by it. They have none left when they close. @type {Map<import('node:net').Socket, number | string>} */
const socketPeers = new Map();
const REFUSAL_LOG_MS = 60000;
let refusalLoggedAt = -Infinity;

/** The connection being counted, as the ceiling reads it: only when it needs the address. */
const peer = {
	/** @type {import('node:net').Socket | null} */
	socket: null,
	getRemoteAddress() {
		const parsed = parseIpLiteral(this.socket?.remoteAddress ?? '', false);
		if (parsed === null) return new ArrayBuffer(0);
		const view = new DataView(new ArrayBuffer(parsed.family === 4 ? 4 : 16));
		if (parsed.family === 4) view.setUint32(0, parsed.v4);
		else for (let i = 0; i < 8; i++) view.setUint16(i * 2, parsed.hextets[i]);
		return view.buffer;
	},
	getRemoteAddressAsText() { return new TextEncoder().encode(this.socket?.remoteAddress ?? '').buffer; }
};

function createCeiling() {
	const shared = workerData?.connections;
	// Threads share one table, so the primary reads the limit for all of them.
	const limit = shared ? shared.limit : readFdLimits()?.soft ?? null;
	if (limit === null || !Number.isFinite(limit)) return null;
	return createConnectionCeiling({
		limit,
		// The reserve covers them where there are many. Counting is slow there.
		own: limit < LOW_FD_SOFT_LIMIT ? Math.max(0, (countOpenFds() ?? 0) - (shared ? Atomics.load(shared.total, 0) : 0)) : 0,
		workers: workerData?.ioWorkers,
		proxied: address_header !== '' || proxy_protocol || trusted_proxies !== null,
		total: shared?.total,
		mine: shared?.mine
	});
}

/** @param {'process' | 'address'} scope */
function reportRefusedConnection(scope) {
	const at = monotonicNow();
	if (at - refusalLoggedAt < REFUSAL_LOG_MS) return;
	refusalLoggedAt = at;
	emitOperationalEvent({
		source: 'svelte-adapter-ws',
		component: 'runtime.connection',
		event: 'runtime.connection.descriptors-low',
		severity: 'warn',
		dataClass: 'operational',
		message: 'New connections are closed because the process has nearly no file descriptors left.',
		attributes: { errorId: ADAPTER_ERROR_IDS.DESCRIPTORS_LOW, scope, ceiling: connectionCeiling?.ceiling ?? null, threadId }
	});
}

/** @this {import('node:net').Socket} */
function countClosedSocket() {
	connectionCeiling?.closed(null);
	const key = socketPeers.get(this);
	if (key === undefined) return;
	socketPeers.delete(this);
	connectionCeiling?.left(key);
}

/** @param {import('node:net').Socket} socket */
function countOpenedSocket(socket) {
	openedSocketCount++;
	if (!connectionCeiling) return;
	socket.on('close', countClosedSocket);
	peer.socket = socket;
	const refused = connectionCeiling.opened(peer);
	if (connectionCeiling.counting) socketPeers.set(socket, peerKey(peer.getRemoteAddress()));
	peer.socket = null;
	if (refused === null) return;
	reportRefusedConnection(refused);
	socket.destroy();
}

/** How long a shutdown waits for the requests of the connections accepted last. */
const ACCEPTED_REQUEST_WAIT_MS = 20;

let upgradesRefused = false;

// The `shutdown` and `dispose` hooks undo what `init` set up, so they run only
// once it is through. An app without `init`, or never started, has both run.
let closingHooksDue = true;

/**
 * Run the app's `init` hook. A failure ends the start, except once the server is
 * draining: then it is reported and only ends the wait for `init`.
 * @param {() => Promise<void>} init
 */
export async function runInitHook(init) {
	closingHooksDue = false;
	try {
		await init();
		// Too late when `shutdown()` has already gone on without it.
		closingHooksDue = !upgradesRefused;
	} catch (error) {
		if (lifecycle_state === 'starting') throw error;
		reportInitHookError(threadId, error);
	}
}

/**
 * Whether WebSocket upgrades are refused because the app's `shutdown` hook has
 * started. Draining alone does not refuse them: until the balancer has noticed,
 * a client has nowhere else to go.
 */
export function refusesUpgrades() {
	return upgradesRefused;
}

/** @returns {'starting' | 'ready' | 'draining' | 'closed'} */
export function lifecycleState() {
	return lifecycle_state;
}

// Startup can answer "not ready" without retiring the HTTP connection.
export function shouldCloseHttp() {
	return lifecycle_state === 'draining' || lifecycle_state === 'closed';
}

/** @returns {boolean} */
export function isDraining() {
	return lifecycle_state !== 'ready';
}

/**
 * Single writer for the lifecycle state so the counters mirror can never
 * disagree with the probe's answer.
 * @param {'starting' | 'ready' | 'draining' | 'closed'} next
 */
function setLifecycleState(next) {
	lifecycle_state = next;
	counters.draining = next !== 'ready';
}
// The mirror is written from the state at load, not initialised beside it:
// two literals that have to agree are two literals that can disagree, and boot
// is the window where they did.
setLifecycleState(lifecycle_state);

/**
 * Flip readiness to 503 while the listener still accepts. A balancer routes
 * away on the readiness probe; the traffic already in flight keeps being
 * served until `shutdown` closes the door.
 *
 * @returns {boolean} whether THIS call began the drain. The signal handler and
 *   shutdown() both call it, and a caller that announces the drain needs to
 *   know which of them was first or the line is printed twice.
 */
export function beginDrain() {
	if (lifecycle_state === 'closed' || lifecycle_state === 'draining') return false;
	setLifecycleState('draining');
	return true;
}

/** @type {Array<() => void>} */
const drainResolvers = [];

/**
 * Resolve once the last non-admin exchange and SSR handler finish. Immediate when none is; the
 * caller races it against the shutdown budget, so a request that never
 * finishes cannot hold the close path.
 * @returns {Promise<void>}
 */
export function drain() {
	if (counters.inFlightCount === 0) return Promise.resolve();
	return new Promise((resolve) => { drainResolvers.push(resolve); });
}

/**
 * Called when a request releases its last drain hold. Resolves every
 * pending in-flight drain once the last accepted request finishes.
 */
export function requestDone() {
	if (drainResolvers.length > 0 && counters.inFlightCount === 0) {
		// A turn later: an answer written while its request was being read leaves only
		// when that callback returns, and the caller closes the sockets.
		for (const resolve of drainResolvers.splice(0)) setImmediateTimer(resolve);
	}
}

/**
 * What ends an SSR or admin request's `request.signal`, registered while the
 * request is in flight. It aborts when the client goes
 * away before its request body has arrived in full - always, for a request
 * without one - which is when SvelteKit's own Node adapter aborts it, and
 * when shutdown stops waiting for the request. An application that awaits
 * slow work can pass the signal on and stop with it.
 *
 * The client going away is the response closing before it finished; the
 * request body has arrived in full once the reader saw its end, which
 * `state.bodyReceived` records.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {{ bodyReceived?: boolean, signal?: RequestAbort | null }} state
 * @param {boolean} [abortAfterBody] whether a disconnect also aborts after the request body completed
 * @returns {RequestAbort}
 */
export function openRequestSignal(res, state, abortAfterBody = false, attachClose = true) {
	const controller = new RequestAbort();
	requestSignals.add(controller);
	state.signal = controller;
	if (attachClose) {
		onExchangeClosed(res.req, res, () => {
			if (!res.writableFinished && (abortAfterBody || !state.bodyReceived)) controller.abort();
		});
	}
	return controller;
}

/** @param {any} controller */
export function closeRequestSignal(controller) {
	requestSignals.delete(controller);
}

/**
 * Abort the `request.signal` of every request still in flight. Shutdown calls
 * this when its drain budget runs out: those requests are about to be dropped,
 * and a handler that passed the signal on - to a fetch, a query, a stream - can
 * stop instead of running on against a connection that is going away.
 */
export function abortInFlightRequests() {
	const reason = new DOMException('The server shut down before the request finished', 'AbortError');
	for (const controller of requestSignals) controller.abort(reason);
	requestSignals.clear();
}

/**
 * Bind the listen socket, run the boot warmup, and commit readiness.
 *
 * @param {import('node:http').Server | import('node:https').Server} server
 * @param {string} host
 * @param {number} port
 * @param {{ warmupPaths?: string[], beforeReady?: () => Promise<void>, listen?: boolean, reusePort?: boolean }} [opts]
 *   `listen: false` runs the boot sequence (init hook, readiness commit)
 *   without binding a socket, for a cluster compute worker that boots the
 *   full app but never accepts connections. `reusePort: true` binds with
 *   SO_REUSEPORT so every cluster io worker owns its own listen socket on the
 *   shared port and the kernel distributes accepts.
 * @returns {Promise<number | undefined>} the bound local port when listening, or undefined when `listen: false`
 */
export async function start(server, host, port, opts = {}) {
	// A lifecycle that ran to completion leaves the state 'closed' and the drain
	// latched, and neither ever cleared - so a second start served a runtime that
	// was permanently draining, reporting readiness 503, and a third
	// called listen() on a still-listening server.
	//
	// Re-armed HERE, at the top, and never by forcing 'ready' at the end. The
	// ready flip below is guarded on 'starting' precisely so that a stop signal
	// arriving DURING a boot wins over it; beginning the new lifecycle from
	// 'starting' keeps that race decided the same way, where relaxing the flip
	// itself would re-open it.
	if (lifecycle_state === 'closed') {
		setLifecycleState('starting');
		shutdownPromise = null;
		upgradesRefused = false;
	}
	advertiseReplayAuthority(platform, subscribedTopics);
	const doListen = opts.listen !== false;
	const t0 = monotonicNow();
	if (doListen) {
		httpServer = server;
		if (connectionCeiling === undefined) connectionCeiling = createCeiling();
		server.off('connection', countOpenedSocket).on('connection', countOpenedSocket);
		await new Promise((resolve, reject) => {
			server.once('error', reject);
			if (opts.reusePort === true) {
				server.listen({ port, host, reusePort: true }, () => {
					server.removeListener('error', reject);
					resolve(undefined);
				});
			} else {
				server.listen(port, host, () => {
					server.removeListener('error', reject);
					resolve(undefined);
				});
			}
		}).catch((err) => {
			// Through the registry, so the printed line and the catalog entry an
			// operator looks the ID up in are the same bytes. The previous emit
			// built its own record with a dataClass the schema does not declare,
			// which made every bind failure print an invalid-record-shape line
			// instead of the address that could not be bound. Node rejects with
			// the real bind error, so it rides in the record's own `error`
			// slot - EADDRINUSE is the whole answer on the failure an operator
			// hits most.
			emitOperationalDiagnostic(listenFailureDiagnostic(host, port, err));
			process.exit(1);
		});
		const address = /** @type {import('node:net').AddressInfo} */ (server.address());
		const scheme = is_tls ? 'https' : 'http';
		const boundPort = address?.port ?? port;
		const startup = (monotonicNow() - t0).toFixed(0);
		emitLifecycleEvent('runtime.listen.bound', 'The server bound its listening socket.',
			{ threadId, scheme, host, port: boundPort, durationMs: Number(startup) },
			() => console.log(`[svelte-adapter-ws] Listening on ${scheme}://${host}:${boundPort} (bound in ${startup}ms)`));
	}

	// The app's init hook runs with the socket already bound (the kernel
	// queues connections during a rolling restart) but before warmup and
	// readiness, so top-level state it installs exists before any request.
	if (opts.beforeReady) await opts.beforeReady();
	// The instance was told to stop meanwhile: nothing to announce or to warm.
	if (lifecycle_state !== 'starting') return doListen ? /** @type {import('node:net').AddressInfo | null} */ (server.address())?.port : undefined;

	// Only a worker that actually serves traffic warms - a listen:false
	// compute worker owns no socket and never renders, so warming it would
	// burn boot time on a path it will not use.
	const warmupPaths = doListen ? (opts.warmupPaths ?? []) : [];
	if (warmupPaths.length > 0) {
		await runWarmup({ paths: warmupPaths, platform });
	}

	// A shutdown signal that arrived during boot has already moved the state
	// past 'starting'; it wins.
	if (lifecycle_state === 'starting') {
		setLifecycleState('ready');
		// Announced, and only by a worker that serves traffic. "Listening" is
		// not the same claim: the socket is bound before the init hook and
		// before warmup, so an operator reading only that line cannot tell a
		// server that is taking requests from one still rendering its warmup
		// paths. The elapsed figure is measured from the same t0 the bind line
		// reports against.
		if (doListen) {
			const bootMs = (monotonicNow() - t0).toFixed(0);
			emitLifecycleEvent('runtime.ready', 'Ready for traffic.',
				{ threadId, durationMs: Number(bootMs) },
				() => console.log(`[svelte-adapter-ws] Ready for traffic (${bootMs}ms since boot)`));
		}
	}
	return doListen ? /** @type {import('node:net').AddressInfo | null} */ (server.address())?.port : undefined;
}

/** @type {Promise<void> | null} */
let shutdownPromise = null;

/** The listener's own close, settled once every accepted socket has ended. */
/** @type {Promise<void> | null} */
let listenerClosed = null;

/**
 * Close the door: run the app's shutdown hook, then stop accepting. Already
 * accepted exchanges keep being served - the caller drains them against the
 * same budget with `drain()` and cuts what is left with `closeConnections()`.
 * Idempotent: concurrent and repeated calls share one teardown.
 *
 * @param {{ reason?: string | null, signal?: AbortSignal | null, deadline?: number | null, dispose?: boolean }} [ctx]
 *   The shutdown budget, forwarded to the app's hook: `reason` is the signal or
 *   message that started it, `signal` aborts when the budget is spent, and
 *   `deadline` is the wall-clock epoch ms it expires at. Both are null when the
 *   caller set no budget - SHUTDOWN_TIMEOUT=0, or a test harness closing a
 *   server - and then the hook is awaited for as long as it takes. `dispose`
 *   says that the caller runs `dispose()` once the requests are drained;
 *   without it the hook does its whole teardown at once.
 * @returns {Promise<void>}
 */
export function shutdown(ctx = {}) {
	if (shutdownPromise === null) shutdownPromise = performShutdown(ctx);
	return shutdownPromise;
}

/** @param {{ reason?: string | null, signal?: AbortSignal | null, deadline?: number | null, dispose?: boolean }} opts */
async function performShutdown(opts) {
	// Readiness first, and idempotent: the signal handler normally flips it
	// before its load-balancer delay, so this only fires for callers that close
	// the server directly.
	beginDrain();
	// The app's shutdown hook, which is left out while `init` is unfinished: there
	// is nothing complete to undo. It belongs to the CLOSE PATH, not to whatever drove
	// it: an entry with its own budgeted teardown and a consumer calling
	// handler.shutdown() directly must both run it. It runs BEFORE the listen
	// socket closes and before any WebSocket is told to go, which is the order
	// the hook is documented against: a hook flushing a last frame to its
	// clients has clients to flush to.
	upgradesRefused = true;
	const hookContext = {
		platform,
		reason: opts.reason ?? null,
		signal: opts.signal ?? null,
		deadline: opts.deadline ?? null
	};
	if (closingHooksDue) {
		await runClosingHook(wsModule, 'shutdown', opts.dispose && typeof wsModule.dispose === 'function'
			? { ...hookContext, deferDispose: true }
			: hookContext);
	} else {
		emitLifecycleEvent('runtime.init.unfinished', 'The server stops before init has finished. The shutdown and dispose hooks do not run.',
			{ threadId },
			() => console.log(`[svelte-adapter-ws] ${isMainThread ? '' : `[worker ${threadId}] `}init has not finished, so the shutdown and dispose hooks do not run.`));
	}
	// Stop the audit timers (both no-ops when never installed). An auditor
	// left running keeps reading state its server no longer serves, and unlike
	// the export it reports to nobody outside the process, so nothing is owed
	// it during the drain.
	counters.consistencyAuditor?.stop();
	counters.consistencyAuditor = null;
	counters.resourceGrowthAuditor?.stop();
	counters.resourceGrowthAuditor = null;
	releaseAdvertisedReplayAuthority(platform);
	const server = httpServer;
	if (!server) {
		// A boot that never listened still removes its socket file.
		closePostureExport();
		setLifecycleState('closed');
		return;
	}
	// Close the listener; already-accepted sockets keep being served. Idle
	// keep-alive connections hold no exchange and are closed at once so the
	// drain waits only on real work.
	await takeWaitingConnections(opts, () => openedSocketCount);
	listenerClosed = new Promise((resolve) => server.close(() => resolve(undefined)));
	server.closeIdleConnections?.();
	// Accepting stops here, not when readiness flipped - the two are separate
	// states and the window between them is the whole point of the drain delay.
	setLifecycleState('closed');
	// The requests of the last connections may still be on the way, and the drain that
	// follows cannot see them. The extra turn reads what came while the loop was busy.
	const requestsArrived = new Promise((resolve) => {
		setTimer(() => setImmediateTimer(resolve), ACCEPTED_REQUEST_WAIT_MS);
	});
	await (opts.signal ? Promise.race([requestsArrived, whenAborted(opts.signal)]) : requestsArrived);
}

/**
 * Run the app's `dispose` hook: the part of its teardown that the `close` hooks
 * and the last requests must not miss. Runs after `shutdown()` and `drain()`.
 * @param {{ reason: string | null, signal: AbortSignal | null, deadline: number | null }} ctx
 */
export async function dispose(ctx) {
	if (closingHooksDue) await runClosingHook(wsModule, 'dispose', { platform, ...ctx });
}

/**
 * How long the listener's own close is waited for when no budget bounds it.
 * `closeAllConnections` leaves a socket that took the `upgrade` event alone,
 * and the close callback does not fire until every socket is gone - so this
 * wait cannot be open-ended, or one straggler holds the exit for good.
 */
const LISTENER_CLOSE_CAP_MS = 30_000;

/**
 * Cut whatever is still open once the drain has finished or the budget has
 * expired, and wait for the listener's own close to settle - bounded by the
 * same signal as every other phase, and by a cap when there is none. A
 * truncated exchange is the documented cost of the deadline expiring.
 * @param {AbortSignal | null} [signal]
 * @returns {Promise<boolean>} whether the listener's close settled inside the
 *   bound - false means a connection is still held open past it
 */
export async function closeConnections(signal = null) {
	const server = httpServer;
	if (!server) return true;
	server.closeAllConnections?.();
	let settled = true;
	if (listenerClosed) {
		/** @type {any} */
		let cap = null;
		const bound = signal
			? whenAborted(signal)
			: new Promise((resolve) => { cap = setTimer(resolve, LISTENER_CLOSE_CAP_MS); if (typeof cap?.unref === 'function') cap.unref(); });
		try {
			settled = await Promise.race([listenerClosed.then(() => true), bound.then(() => false)]);
		} finally {
			if (cap !== null) clearTimer(cap);
		}
	}
	// The export's steady cadence is documented as a liveness signal, so it is
	// dropped only now, once nothing is being served any more - closing it at
	// the door would report this worker gone while it still drained.
	closePostureExport();
	return settled;
}

/**
 * Drop the posture export socket (a no-op when none was configured) so the
 * socket file does not outlive the process and its consumers read a clean EOF
 * rather than a path that answers nothing.
 *
 * Deliberately the LAST thing the shutdown does. The export's steady cadence is
 * documented as a liveness signal - silence means the adapter is gone - so
 * cutting it at the start of the drain would report gone while this worker is
 * still serving every connection it has left.
 */
function closePostureExport() {
	counters.postureExporter?.close();
	counters.postureExporter = null;
	counters.postureExportHook = null;
}
