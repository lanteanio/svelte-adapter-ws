// Process entry of the built server: reads the process-level environment,
// arms signal handling BEFORE the runtime boots (a SIGTERM during boot is
// latched and dispatched once the listen socket is up), then hands off to the
// handler module - or, with CLUSTER_WORKERS set, becomes the cluster primary
// that spawns one worker thread per slot and coordinates their supervision,
// cross-worker relay, TLS reloads and shutdown. Everything request-shaped
// lives in handler.js and below; this file owns only process concerns.

// Substituted by the adapter's build step; a free identifier until then.
/* global WORKERS_CONFIG */
/* global ENV_PREFIX */
import process from 'node:process';
import { isMainThread, parentPort, threadId, Worker, workerData } from 'node:worker_threads';
import { writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname } from 'node:path';
import { env, readBootSettings } from './env.js';
import { checkTlsPair, parseTlsCipherPolicy } from './utils/tls-policy.js';
import { ADAPTER_ERROR_IDS, adapterConsoleLine } from './error-registry.js';
import { monotonicNow, wallEpoch, setTimer, setIntervalTimer, clearTimer, clearIntervalTimer, randomUuid, randomBytes as runtimeRandomBytes } from './runtime.js';
import { createStateHashDetector } from './state-hash-detector.js';
import { buildDivergenceDiagnostic, DIVERGENCE_DIAGNOSTIC_LIMIT, DIVERGENCE_TOPIC_LIMIT } from './divergence-diagnostics.js';
import { createRelayRingBuffer, RingWriter, RingReader, decodeRelayFrame, MAX_RELAY_TRACE_BYTES } from './relay-ring.js';
import { createRelaySpillQuarantine, attributeRelayIncident, relayEligible, relayRingEligible } from './relay-spill-policy.js';
import { createRestartSupervisor } from './restart-supervisor.js';
import { createMetricsCollections } from './metrics-collector.js';
import { createPostureAggregator } from './posture-collector.js';
import { formatVersionBanner, runtimeVersionInfo } from './version-info.js';
import { startPostureExport } from './utils/posture-export.js';
import { recordWorkerMessage, resolveBootTimeout, routeWorkerMessage, sweepWorkerHealth } from './worker-watchdog.js';
import { certExpiryAlert, createCertWatcher, createTlsDegradedLedger, readCertIdentity, reloadClusterTls } from './utils/tls-reload.js';
import { describeValue } from './utils/option-values.js';
import { readFdLimits, fdPreflightWarning } from './utils/fd-limit.js';
import { createSdNotify } from './utils/sd-notify.js';
import { keepObjectsYoung } from './utils/young-objects.js';
import { emitLifecycleEvent, emitOperationalEvent, diagnosticError } from './diagnostic.js';

// systemd readiness + watchdog (auto-detected from NOTIFY_SOCKET; a no-op
// everywhere else). Only the main thread talks to systemd - it owns the
// service's MainPID - so every call site below is main-thread-gated.
const sdNotify = createSdNotify();
let sd_ready_sent = false;
// Set the moment this process is condemned. Readiness is reported by whichever
// worker comes up first, on its own schedule, so a report can land after the
// decision to go down has already been taken - telling the supervisor the
// instance arrived one tick before it leaves, which is how a rolling deploy
// convinces itself a dying instance is healthy.
let sd_ready_withheld = false;
function sdReadyOnce() {
	if (sd_ready_sent || sd_ready_withheld || !isMainThread) return;
	sd_ready_sent = true;
	sdNotify.ready();
	sdNotify.armWatchdog();
}

/**
 * The registered refusal lines keep their searchable prefix, which names the
 * setting unprefixed; under an envPrefix this tail names the variable the
 * operator actually sets.
 * @param {string} name
 */
function prefixedSettingHint(name) {
	return ENV_PREFIX ? ' in ' + ENV_PREFIX + name : '';
}

function describeIntEnv(raw, min) {
	if (raw.trim() === '') return 'a blank string';
	const n = Number(raw);
	return describeValue(Number.isFinite(n) ? n : raw, { min });
}

function parseIntEnv(name, raw, min) {
	const trimmed = raw.trim();
	const n = Number(trimmed);
	if (trimmed === '' || !Number.isInteger(n)) {
		const shape = describeIntEnv(raw, min);
		throw new Error(`${ENV_PREFIX}${name} must be a valid integer, got ${shape}.`);
	}
	if (n < min) throw new Error(`${ENV_PREFIX}${name} must be >= ${min}, got ${describeValue(n, { min })}.`);
	return n;
}

export const host = env('HOST', '0.0.0.0');
export const port = parseIntEnv('PORT', env('PORT', '3000'), 0);

// Grace budget for in-flight work at shutdown, in seconds; 0 = no budget.
const shutdown_timeout = parseIntEnv('SHUTDOWN_TIMEOUT', env('SHUTDOWN_TIMEOUT', '30'), 0);

// Delay between readiness flipping to 503 and the drain actually starting,
// for balancers that poll readiness on an interval. Only applied to OS
// signals, and spent OUTSIDE the shutdown budget.
const shutdown_delay = parseIntEnv('SHUTDOWN_DELAY_MS', env('SHUTDOWN_DELAY_MS', '0'), 0);

// In-process cluster: CLUSTER_WORKERS worker threads behind one primary. The
// primary owns supervision and the cross-worker relay; each io worker binds
// the shared port itself with SO_REUSEPORT and the kernel distributes accepts.
const cluster_workers = env('CLUSTER_WORKERS', '');

// Shared-memory relay ring size per direction per worker, in KB. The cluster
// relay's hot path (publish fan-out across workers) rides two
// SharedArrayBuffer rings per worker (worker->primary, primary->worker)
// instead of structured-clone postMessage: the publisher encodes each message
// to bytes once, the primary forwards the framed bytes verbatim, and only the
// receiving workers decode. A ring that fills spills into the producer's
// pending queue and flushes as the consumer drains - order always preserved.
// 0 disables the rings (every relay rides postMessage exactly as before).
const relay_ring_kb = parseIntEnv('CLUSTER_RELAY_RING_KB', env('CLUSTER_RELAY_RING_KB', '256'), 0);
// A receiving worker that stops draining its ring must not turn the primary
// into an unbounded spill buffer. These finite per-peer ceilings quarantine
// that worker through the normal clean-exit/restart supervisor. The byte
// ceiling counts the queued bytes. The writer copies each spill so it can
// reuse the drain buffer. Age catches a small spill that never drains.
const relay_pending_max_bytes = parseIntEnv(
	'CLUSTER_RELAY_MAX_PENDING_KB', env('CLUSTER_RELAY_MAX_PENDING_KB', '4096'), 1
) * 1024;
const relay_pending_max_ms = parseIntEnv(
	'CLUSTER_RELAY_MAX_PENDING_MS', env('CLUSTER_RELAY_MAX_PENDING_MS', '5000'), 1
);
// Largest serialized envelope a worker will hand to the cluster relay. This is
// the SENDER's ceiling and it is a different question from the two above: those
// describe a receiving peer's failure to drain, this describes the size of one
// frame, which is nobody's fault and identical for every peer. Keeping them
// apart is the point - conflating them is what would let one large publish
// quarantine every healthy sibling at once.
//
// It defaults to the per-peer byte ceiling, so one admitted frame can never be
// larger than the backlog budget it will occupy, and the pathological publish
// is refused at its source instead of being reassembled whole in the primary's
// heap on its way to bouncing the cluster. `0` disables it, for a deployment
// that genuinely relays frames larger than its spill budget and accepts the
// memory.
const relay_frame_max_bytes = parseIntEnv(
	'CLUSTER_RELAY_MAX_FRAME_KB',
	env('CLUSTER_RELAY_MAX_FRAME_KB', String(Math.floor(relay_pending_max_bytes / 1024))),
	0
) * 1024;

let bootSettings = readBootSettings();
// Optional primary override for the epoch-bucket width used to group worker
// hash reports. Unset (0) derives it from each worker's advertised reporting
// interval - twice the interval, so one fixed-period round from every worker
// lands in one bucket - and it is set only to tune the bucketing without
// rebuilding the workers.
const state_hash_epoch_ms = parseIntEnv('STATE_HASH_EPOCH_MS', env('STATE_HASH_EPOCH_MS', '0'), 0);

const is_primary = cluster_workers && isMainThread;

// Exactly once per process. Worker threads share the primary's package graph,
// so only their main thread announces the resolved ecosystem tuple.
if (isMainThread) {
	emitLifecycleEvent('runtime.version', 'Runtime package versions and protocol revision.',
		runtimeVersionInfo,
		() => console.log(formatVersionBanner(runtimeVersionInfo)));
}

// Descriptor-budget preflight: fires once per process (main thread only -
// worker threads share the single process fd table, so per-worker repeats
// would be noise) when the soft limit is EMFILE-low for a socket server.
// The probes return null on platforms without a limit source, so this is a
// silent no-op there.
if (isMainThread) {
	const fdWarning = fdPreflightWarning(readFdLimits());
	// The subject is spelled at the call site, ahead of the advisory's own
	// numbers: a line whose first words are the package tag and then an
	// interpolated value gives an operator nothing to search for.
	if (fdWarning !== null) console.warn('[svelte-adapter-ws] file-descriptor preflight: ' + fdWarning);
}

/** Validate before a single-process app loads or a primary runs its init hook. */
function validateTlsCipherPolicy() {
	const raw = env('SSL_CIPHER_POLICY', 'aead');
	try {
		parseTlsCipherPolicy(raw);
	} catch {
		// Only a word is repeated. Key text can end up in the wrong setting.
		console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_CIPHER_POLICY,
			`${ENV_PREFIX}SSL_CIPHER_POLICY${/^[a-z-]{0,20}$/i.test(raw) ? `='${raw}'` : ' has an unknown value'}. Use 'aead' or 'compatibility'.`));
		process.exit(1);
	}
}

function checkTlsFilesOrExit() {
	const cert = env('SSL_CERT', '');
	const key = env('SSL_KEY', '');
	if (!cert || !key) return; // The handler reports incomplete pairs.
	try {
		checkTlsPair(cert, key, ENV_PREFIX);
	} catch (error) {
		console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_FILES, error.message));
		process.exit(1);
	}
}

if (!is_primary) {
	if (isMainThread) validateTlsCipherPolicy();
	checkTlsFilesOrExit();
}

if (is_primary) {
	// ── Primary thread: spawn workers, coordinate shutdown ──

	// Signal handlers are armed FIRST, ahead of this branch's own awaits, for
	// the reason the single-process branch arms ahead of `start()`: until the
	// first `process.on('SIGTERM')` call Node installs no handler at all, so
	// everything before it sits on the OS default disposition, where a signal
	// terminates the process outright. The reach is larger here than in
	// single-process mode, because the workers are THREADS in this process:
	// the default disposition takes every worker's live connections with it,
	// and no `await` may ever be added between the spawn loop and the end of
	// this branch without the fleet inheriting that.
	//
	// A signal that arrives mid-boot is LATCHED rather than dispatched, and
	// the latch has two states because the primary's mid-boot situation is
	// genuinely different from a single-process server's. Before the spawn
	// loop there is no listen socket, no worker and nothing in flight - no
	// drain to run, and `graceful_shutdown` cannot even end the process from
	// there, because it leaves the exit to the last worker's `exit` handler
	// (`workers.size === 0`) and an empty fleet fires no such handler.
	// Deferring would hang until the orchestrator's SIGKILL, so that state
	// exits directly. Once the fleet exists, the latch is spent at the end of
	// this branch and the ordinary shutdown runs against a complete fleet.
	/** @type {'SIGINT' | 'SIGTERM' | null} */
	let boot_signal = null;
	let primary_booted = false;
	let fleet_spawned = false;
	let shutting_down = false;
	let shutdown_exit_code = 0;
	/** @param {'SIGINT' | 'SIGTERM'} reason */
	const onPrimarySignal = (reason) => {
		// A signal during a shutdown already running forces it:
		// graceful_shutdown hands it to force_shutdown.
		if (primary_booted) { graceful_shutdown(reason); return; }
		// A second signal during boot forces the exit too. It can only arrive
		// once the fleet exists, because the first one exits outright before.
		if (boot_signal) { force_shutdown(); return; }
		boot_signal = reason;
		// Whatever happens next, this instance is going down: the workers
		// spawned after this point must not announce it ready on the way out.
		sd_ready_withheld = true;
		if (!fleet_spawned) {
			// No STOPPING notification from here: the helper that carries it is
			// a short-lived child process, and this exits in the same tick, so
			// the spawn would never complete. It is also the wrong message -
			// STOPPING announces the orderly shutdown of a RUNNING service, and
			// this one never reached READY.
			emitLifecycleEvent('cluster.boot.cancelled', 'The primary will exit before spawning workers.',
				{ signal: reason },
				() => console.log(`[svelte-adapter-ws] Primary received ${reason} before any worker was spawned; exiting.`));
			process.exit(0);
		} else {
			emitLifecycleEvent('cluster.boot.shutdown-pending', 'The primary will shut down once the fleet is up.',
				{ signal: reason },
				() => console.log(`[svelte-adapter-ws] Primary received ${reason} during boot; shutting down once the fleet is up.`));
		}
	};
	process.on('SIGTERM', () => onPrimarySignal('SIGTERM'));
	process.on('SIGINT', () => onPrimarySignal('SIGINT'));

	const { availableParallelism } = await import('node:os');

	// The token must denote a whole number, judged by the rule PORT, the
	// shutdown budgets, and the relay ceilings answer to: parseInt would
	// absorb '2.5' as 2, '3workers' as 3, and '1e2' as 1, silently booting
	// a fleet the operator did not ask for where the documented behavior is
	// a fatal exit before any worker spawns. The helper's throw becomes
	// this path's refusal: the indexed console line and a pre-spawn exit.
	let num;
	if (cluster_workers === 'auto') {
		num = availableParallelism();
	} else {
		try { num = parseIntEnv('CLUSTER_WORKERS', cluster_workers, 1); } catch { num = NaN; }
	}

	if (isNaN(num) || num < 1) {
		console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.CLUSTER_CONFIG_WORKERS,
			`${describeIntEnv(cluster_workers, 1)}'. Use a positive integer or 'auto'${prefixedSettingHint('CLUSTER_WORKERS')}.`));
		process.exit(1);
	}

	// Worker roles: split the pool into I/O workers (listen + serve) and
	// compute workers (never listen; driven entirely by the app via shared
	// memory seeded in primaryInit, so a latency-critical tick pays no I/O
	// jitter). WORKERS_CONFIG is the serialized `websocket.workers` option;
	// `compute` is how many of the `num` total workers are compute workers
	// (io = num - compute).
	const workers_config = WORKERS_CONFIG;
	const compute_count = Math.max(0, Math.floor(workers_config?.compute ?? 0));
	if (compute_count >= num) {
		console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.CLUSTER_CONFIG_COMPUTE,
			`${compute_count}) must be less than the total worker count (${num}).`));
		process.exit(1);
	}
	validateTlsCipherPolicy();
	checkTlsFilesOrExit();
	const io_count = num - compute_count;

	// The only cluster mode this runtime has is reuseport: every io worker
	// binds `listen({ reusePort: true })` itself and the kernel distributes
	// accepted connections across the listeners. That distribution is a Linux
	// kernel behavior (SO_REUSEPORT with load balancing), so any other
	// platform refuses before spawning - a fleet whose workers cannot bind, or
	// whose kernel routes every accept to one listener, is a capacity
	// misconfiguration nobody notices until saturation. An acceptor mode (one
	// thread accepting and handing sockets to the others) requires moving live
	// socket ownership across threads, which Node core cannot do; deployments
	// that need multi-core off Linux run one process per core under the
	// platform process manager instead.
	const cluster_mode = env('CLUSTER_MODE', 'reuseport');

	if (cluster_mode === 'acceptor') {
		// A plain line, not a registry id: the family declares no id for a
		// refusal only this transport can hit, so svelte-adapter-uws's catalog stays
		// the one an operator's runbook keys on.
		console.error('[svelte-adapter-ws] CLUSTER_MODE=acceptor is not available on this runtime: moving an accepted socket between threads needs a native transport. Remove CLUSTER_MODE to use reuseport, the only mode this runtime has.');
		process.exit(1);
	}
	if (cluster_mode !== 'reuseport') {
		console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.CLUSTER_CONFIG_MODE,
			`${cluster_mode}'. Use 'reuseport' (Linux), or unset ${ENV_PREFIX}CLUSTER_MODE.`));
		process.exit(1);
	}
	// An ephemeral port and a shared listening port are mutually exclusive by
	// construction. Every io worker calls listen() itself with reusePort, so
	// PORT=0 gets each of them its OWN kernel-assigned port: the fleet boots
	// green, reports success, and serves on as many ports as there are workers,
	// none of which anything upstream knows to reach. Refused here with the
	// rest of the capacity misconfigurations rather than discovered in
	// production, because nothing downstream can notice it.
	if (port === 0) {
		console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.CLUSTER_CONFIG_PORT,
			`${num} worker(s) would each bind a different one). Set ${ENV_PREFIX}PORT to a real port, or unset ${ENV_PREFIX}CLUSTER_WORKERS.`));
		process.exit(1);
	}
	if (process.platform !== 'linux') {
		console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.CLUSTER_CONFIG_REUSEPORT,
			`${process.platform}). Deploy on Linux, or run one process per core under your process manager.`));
		process.exit(1);
	}
	// `listen({ reusePort: true })` exists from Node 22.12 (and 23.1); an
	// older Node silently DROPS the unknown option, so the first worker would
	// bind normally and every sibling would crash-loop on EADDRINUSE until the
	// restart budget took the whole process down - minutes of partial service
	// ending in total outage where every other bad configuration refuses
	// up front. So this refuses up front too.
	const [node_major, node_minor] = process.versions.node.split('.').map(Number);
	const reuse_port_supported = node_major >= 24 ||
		(node_major === 23 && node_minor >= 1) ||
		(node_major === 22 && node_minor >= 12);
	if (!reuse_port_supported) {
		console.error(`[svelte-adapter-ws] CLUSTER_WORKERS requires Node 22.12 or newer (this process runs Node ${process.versions.node}, which ignores the listen reusePort option). Upgrade Node, or unset CLUSTER_WORKERS.`);
		process.exit(1);
	}

	// primaryInit: run the app's optional primary-thread hook ONCE, before any
	// worker spawns. Its return value is retained and replayed as the
	// IDENTICAL `workerData.app` to every worker AND every respawn (a
	// SharedArrayBuffer is shared by reference through workerData, so all
	// workers - and a crashed worker's replacement - see the same backing
	// memory). Bundled as its own isolated entry, so importing it never pulls
	// the app graph into the primary.
	const { default: primaryInit } = await import('PRIMARY_INIT');
	let app_worker_data = null;
	if (typeof primaryInit === 'function') {
		app_worker_data = (await primaryInit({ env: process.env })) ?? null;
		// The workers inherit this environment after the primary hook runs.
		bootSettings = readBootSettings();
		validateTlsCipherPolicy();
		checkTlsFilesOrExit();
	}

	// TLS cert hot-reload knobs, mirrored from the worker config
	// (handler/config.js) so the primary reads the same env. Default-ON when
	// SSL is configured (opt out with SSL_WATCH=0). The primary owns the
	// cert-directory watch in cluster mode; a single-process server watches
	// worker-side (handler/tls.js).
	const ssl_cert = env('SSL_CERT', '');
	const ssl_key = env('SSL_KEY', '');
	const is_tls = !!(ssl_cert && ssl_key);
	const ssl_watch = is_tls && bootSettings.sslWatch;
	const _ssl_debounce_raw = parseInt(env('SSL_RELOAD_DEBOUNCE_MS', '500'), 10);
	const ssl_reload_debounce_ms = Number.isFinite(_ssl_debounce_raw) && _ssl_debounce_raw >= 0 ? _ssl_debounce_raw : 500;
	const ssl_sni_hosts = env('SSL_SNI_HOSTS', '').split(',').map((h) => h.trim().toLowerCase()).filter(Boolean);

	emitLifecycleEvent('cluster.starting', 'The primary is starting workers.',
		{ workers: num, io: io_count, compute: compute_count, mode: cluster_mode },
		() => console.log(
			`[svelte-adapter-ws] Primary thread starting ${num} workers ` +
			`(${io_count} io${compute_count ? `, ${compute_count} compute` : ''}, ${cluster_mode} mode)...`
		));

	/**
	 * Per-worker metadata. `role` is the worker's assigned role
	 * ('io' | 'compute') and `slot` is its stable `{ role, index }` identity,
	 * both retained so a respawn re-creates the SAME role in the SAME slot
	 * after a crash. `threadId` is captured at spawn because Node nulls the
	 * worker handle before emitting 'exit'.
	 * @typedef {{ threadId: number, lastHeartbeat: number, spawnedAt: number, ready: boolean, role: 'io' | 'compute', slot: { role: 'io' | 'compute', index: number }, ringWriter: RingWriter | null, ringReader: RingReader | null, relayQuarantined: boolean, relayAttached: boolean }} WorkerMeta
	 */

	/** @type {Map<import('node:worker_threads').Worker, WorkerMeta>} */
	const workers = new Map();

	// Cross-worker state-hash divergence detector. Buckets the workers' periodic
	// hash reports by a primary-assigned monotonic epoch and judges a bucket once
	// every live worker has reported into it. Inert until workers actually report
	// - which they only do when stateHashIntervalMs is configured - so an
	// unconfigured cluster never pays for it beyond an empty Map.
	const stateHashDetector = createStateHashDetector({ epochMs: state_hash_epoch_ms > 0 ? state_hash_epoch_ms : 60000, monotonicNow });
	// One random key is shared with every worker and every respawn in this
	// primary lifetime. Workers use it only to HMAC topic names for a cold-path
	// diagnostic snapshot; the key itself never crosses back into logs, metrics
	// or the admin response. A restart rotates all stream identifiers.
	const divergenceDiagnosticKey = runtimeRandomBytes(32);
	// All workers and respawns of this primary share one public process id.
	const processId = randomUuid();
	// Each startup warning is emitted by the first worker that reports it.
	const startupNotices = new Int32Array(new SharedArrayBuffer(16));
	// All workers open their connections from one table of descriptors.
	const fdLimit = readFdLimits()?.soft ?? null;
	const openConnections = new Int32Array(new SharedArrayBuffer(4));
	/** @type {Map<string, { epoch: number, observedAt: number, expectedThreadIds: number[], minorityThreadIds: number[], reports: Map<number, any>, timer: any }>} */
	const divergenceCollections = new Map();
	/** @type {Map<string, any>} */
	const completedDivergenceDiagnostics = new Map();

	/** Finish one collection with complete or explicitly-partial evidence. */
	function finishDivergenceCollection(diagnosticId) {
		const entry = divergenceCollections.get(diagnosticId);
		if (!entry) return;
		divergenceCollections.delete(diagnosticId);
		clearTimer(entry.timer);
		const diagnostic = buildDivergenceDiagnostic({
			diagnosticId,
			epoch: entry.epoch,
			observedAt: entry.observedAt,
			expectedThreadIds: entry.expectedThreadIds,
			minorityThreadIds: entry.minorityThreadIds,
			reports: [...entry.reports.values()]
		});
		completedDivergenceDiagnostics.delete(diagnosticId);
		completedDivergenceDiagnostics.set(diagnosticId, diagnostic);
		while (completedDivergenceDiagnostics.size > DIVERGENCE_DIAGNOSTIC_LIMIT) {
			completedDivergenceDiagnostics.delete(completedDivergenceDiagnostics.keys().next().value);
		}
		for (const [target] of workers) {
			try { target.postMessage({ type: 'state-divergence-diagnostic', diagnostic }); } catch { /* worker already exiting */ }
		}
	}

	/** Begin the bounded second stage after the aggregate detector fires. */
	function beginDivergenceCollection(divergence, liveThreadIds) {
		if (divergenceCollections.size >= DIVERGENCE_DIAGNOSTIC_LIMIT) {
			finishDivergenceCollection(divergenceCollections.keys().next().value);
		}
		const diagnosticId = randomUuid();
		const entry = {
			epoch: divergence.epoch,
			observedAt: wallEpoch(),
			expectedThreadIds: liveThreadIds.slice().sort((a, b) => a - b),
			minorityThreadIds: divergence.minorityThreadIds.slice(),
			reports: new Map(),
			timer: null
		};
		divergenceCollections.set(diagnosticId, entry);
		entry.timer = setTimer(() => finishDivergenceCollection(diagnosticId), 1000);
		if (entry.timer?.unref) entry.timer.unref();
		return diagnosticId;
	}

	// Per-slot crash-restart budgets. A cluster has a fixed set of worker
	// slots (io_count io + compute_count compute); the supervisor keeps each
	// slot's restart attempts, exponential backoff, and pending respawn timer
	// separate, so one slot becoming ready never resets or cancels another
	// slot's restart. A slot's budget resets only after a worker has been
	// ready for RESTART_STABLE_MS, so a slot that flaps a brief ready between
	// crashes exhausts instead of resetting forever (restart-supervisor.js).
	const RESTART_DELAY_MAX = 5000;
	const RESTART_MAX_ATTEMPTS = 50;
	const RESTART_STABLE_MS = 30000;
	const restartSupervisor = createRestartSupervisor({
		setTimer,
		clearTimer,
		now: monotonicNow,
		spawn: (slot) => spawn_worker(slot),
		onExhausted: (slot) => {
			console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.WORKER_RESTART_LIMIT,
				`${slot.role}#${slot.index} (${RESTART_MAX_ATTEMPTS}). Exiting.`));
			primaryHardExit(1);
		},
		shuttingDown: () => shutting_down,
		delayBase: 100,
		delayMax: RESTART_DELAY_MAX,
		maxAttempts: RESTART_MAX_ATTEMPTS,
		stableMs: RESTART_STABLE_MS
	});

	// Cluster metrics collection. Every worker thread holds its own registry and
	// they all serve one port, so a scrape can only see the whole cluster by
	// asking the primary to gather every worker's mirrored values. The primary is
	// a router and nothing more: it holds no registry, applies no aggregation
	// law, and never looks inside a sample - it forwards structured values back
	// to the workers that asked, which merge them against the manifest.
	//
	// At most ONE collection runs at a time and later requests join it. That
	// bound has to live here: a per-worker guard lets N workers each start one
	// and each fan out to all N, and this thread is also the cross-worker publish
	// relay, so that amplification would land on the latency every WebSocket
	// client depends on.
	const metricsCollections = createMetricsCollections();

	// The posture export's socket, owned here rather than in the workers. One
	// path cannot have N owners, so each worker reports its posture inward and
	// this thread serves the deployment aggregate (posture-collector.js says
	// why, and what the aggregate means). Bound lazily on the first report: the
	// primary never sees the per-build websocket options, so the path arrives
	// with the report rather than through the environment, which keeps the
	// adapter option the single place it is configured.
	const postureAggregate = createPostureAggregator();
	/** @type {{ broadcast: () => void, close: () => void, clientCount: () => number } | null} */
	let postureExporter = null;
	/** @type {any} */
	let postureCadence = null;
	const bindPostureExport = (exportPath) => {
		if (postureExporter !== null || shutting_down) return;
		if (typeof exportPath !== 'string' || exportPath.length === 0) return;
		// Every worker evaluates one build, so every announcement carries the
		// same path and the first one settles it.
		postureExporter = startPostureExport(exportPath, () => postureAggregate.line());
		// The 1 Hz cadence is part of the export's contract - a consumer that
		// stops receiving lines knows the adapter is gone without any extra
		// liveness protocol - so it is driven from here at a fixed rate rather
		// than from the workers' own samples, which would push N lines a second
		// and make the cadence a function of the worker count.
		postureCadence = setIntervalTimer(() => {
			if (postureExporter === null) return;
			// No live worker has reported: the cadence stops, which is what the
			// contract already means by silence and is the honest answer while
			// nothing is serving.
			if (postureAggregate.line() === null) return;
			postureExporter.broadcast();
		}, 1000);
		postureCadence?.unref?.();
	};
	const closePostureExport = () => {
		if (postureCadence !== null) {
			clearIntervalTimer(postureCadence);
			postureCadence = null;
		}
		if (postureExporter !== null) {
			postureExporter.close();
			postureExporter = null;
		}
	};

	/** Answer every requester with whatever arrived, and forget the collection. */
	const finishMetricsCollection = () => {
		const entry = metricsCollections.take();
		if (entry === null) return;
		clearTimer(entry.timer);
		// Three contributions, each counted exactly once: what arrived, the last
		// known counter totals of workers that were asked and did not answer, and
		// the carried totals of workers that have exited. The second is what keeps
		// a merely-slow worker from dropping the cluster counter and then
		// restoring it, which Prometheus would record as a reset.
		const carried = metricsCollections.retiredReport();
		const reports = [...entry.reports];
		if (entry.stale.length > 0) reports.push({ worker: 'stale', samples: entry.stale });
		if (carried !== null) reports.push(carried);
		for (const { worker: requester, id } of entry.requesters) {
			try {
				requester.postMessage({
					type: 'metrics-result', id, reports, expected: entry.expected, reporting: entry.answered
				});
			} catch {
				// Requester exited while the collection was out; its own deadline
				// already answered whatever route was waiting.
			}
		}
	};

	// Worker health monitoring: send a heartbeat every 10 s. A worker that has
	// not responded within 30 s is assumed stuck (deadlock / infinite loop)
	// and asked to exit so the exit handler can restart it. lastHeartbeat 0
	// means the worker has not confirmed it is alive yet (still starting up) -
	// that regime is judged by the separate boot deadline below.
	const HEARTBEAT_INTERVAL_MS = 10000;
	const HEARTBEAT_TIMEOUT_MS = 30000;

	// Boot-deadline watchdog. A worker whose `init` hook wedges (a sync
	// infinite loop or a native hang) never confirms ready, so the
	// steady-state timeout above - which only judges a worker that HAS
	// confirmed ready - never escalates it and its cluster slot is stranded
	// (permanent capacity loss). The boot deadline closes that window: a
	// still-booting worker whose liveness clock goes stale past it is
	// escalated and respawned via the normal exit path. A slow-but-healthy
	// init keeps acking the heartbeats (its pre-start liveness responder
	// answers while the event loop is free), so its clock never goes stale -
	// only a genuine no-ack wedge reaches the deadline. Generously defaulted
	// so a long-but-legitimate warmup (cron registration, dataset load,
	// external connections) is never false-killed into a restart loop. 0
	// disables it (a wedged boot then stays stranded). Clamped to at least two
	// heartbeat intervals: a worker cannot ack before its first ping (one
	// interval after spawn) and its liveness clock then trails by up to one
	// interval between pings, so a shorter deadline could false-kill a healthy
	// slow boot at a sweep boundary.
	const WORKER_BOOT_TIMEOUT_FLOOR_MS = 2 * HEARTBEAT_INTERVAL_MS;
	const _boot_timeout_raw = parseIntEnv('WORKER_BOOT_TIMEOUT_MS', env('WORKER_BOOT_TIMEOUT_MS', '60000'), 0);
	const { bootTimeoutMs: WORKER_BOOT_TIMEOUT_MS, clamped: _boot_timeout_clamped } = resolveBootTimeout(_boot_timeout_raw, WORKER_BOOT_TIMEOUT_FLOOR_MS);
	if (_boot_timeout_clamped) {
		console.warn(
			`[svelte-adapter-ws/runtime.primary] ${ENV_PREFIX}WORKER_BOOT_TIMEOUT_MS=${_boot_timeout_raw}ms is below the ${WORKER_BOOT_TIMEOUT_FLOOR_MS}ms floor ` +
			`(two heartbeat intervals) and would risk false-killing a healthy slow boot; using ${WORKER_BOOT_TIMEOUT_FLOOR_MS}ms.`
		);
	}

	// Ask a worker to close its server and exit itself (clean); if it does not
	// (a genuine deadlock - it cannot process the message), SIGKILL the whole
	// process for a clean orchestrator respawn. A wedged worker is never
	// terminated in place: the family resolves it by process death, so the
	// same fault reads the same way on every adapter. The grace is generous: a
	// busy-but-alive worker closes and exits in well under it, so only a real
	// wedge reaches the SIGKILL.
	const WORKER_EXIT_GRACE_MS = 5000;
	/** @type {Set<import('node:worker_threads').Worker>} */
	const exit_requested = new Set();
	/** @param {import('node:worker_threads').Worker} worker @param {number} code */
	function requestWorkerExit(worker, code) {
		if (exit_requested.has(worker)) return;
		exit_requested.add(worker);
		try { worker.postMessage({ type: 'terminate', code }); } catch {}
		const t = setTimer(() => {
			if (workers.has(worker)) {
				console.error(adapterConsoleLine(
					ADAPTER_ERROR_IDS.WORKER_EXIT_SIGKILL,
					`${worker.threadId} did not exit within ${WORKER_EXIT_GRACE_MS}ms; ` +
					'SIGKILL-ing the process for a clean respawn (a wedged worker cannot self-close).'
				));
				killProcess();
			}
		}, WORKER_EXIT_GRACE_MS);
		if (t && t.unref) t.unref();
	}
	/** End the whole process at once, with threads that cannot be asked any more. */
	function killProcess() {
		process.kill(process.pid, 'SIGKILL');
		// Process 1 of a container is still here: Linux drops a SIGKILL that comes
		// from inside. An abort ends in a processor fault, which it does not drop.
		// Without the filter its core file would hold the memory of the server.
		if (process.pid !== 1) return;
		try { writeFileSync('/proc/self/coredump_filter', '0'); } catch { /* aborting still ends it */ }
		process.abort();
	}

	/**
	 * Terminal primary exit. With any worker still alive the primary is
	 * delivered as a self-SIGKILL for a clean signal (the orchestrator
	 * respawns); with no live workers left it exits normally with the code.
	 * @param {number} code
	 */
	function primaryHardExit(code) {
		if (workers.size > 0) {
			console.error(`[svelte-adapter-ws/runtime.primary] hard exit with ${workers.size} live worker(s); SIGKILL for a clean teardown (orchestrator respawns).`);
			killProcess();
		} else {
			process.exit(code);
		}
	}

	const heartbeatSweep = setIntervalTimer(() => {
		if (shutting_down) return;
		const t = monotonicNow();
		// A ready worker is judged by the tight steady-state timeout, and by the
		// ready-to-attach gap; a still-booting one by the generous, separate boot
		// deadline. A slow-but-healthy init acks throughout boot via its
		// pre-start liveness responder, so its clock stays fresh under either
		// timeout - only a genuine wedge goes stale. The sweep is the shared one
		// the cluster sim runs too, so both judge a cohort the same way.
		sweepWorkerHealth(workers, t, { steadyTimeoutMs: HEARTBEAT_TIMEOUT_MS, bootTimeoutMs: WORKER_BOOT_TIMEOUT_MS, bootTimeoutSetting: ENV_PREFIX + 'WORKER_BOOT_TIMEOUT_MS' }, {
			escalate: (worker, meta, verdict) => {
				console.error(
					`[svelte-adapter-ws/runtime.primary] Worker ${meta.threadId} (${meta.slot.role}#${meta.slot.index}) ${verdict.reason}, asking it to exit...`
				);
				requestWorkerExit(worker, 1);
			},
			keep: (worker) => { worker.postMessage({ type: 'heartbeat' }); }
		});
		// Self-heal the live-plus-spawning-plus-pending invariant: if any slot
		// has somehow ended up with no live worker, no booting worker, and no
		// pending respawn, schedule its restart. A correct event path never
		// leaves a slot stranded; this only fires against a future regression,
		// and it skips still-booting slots so it never double-spawns.
		const backfilled = restartSupervisor.reconcile();
		if (backfilled > 0) console.error(`[svelte-adapter-ws/runtime.primary] reconciled ${backfilled} stranded worker slot(s)`);
	}, HEARTBEAT_INTERVAL_MS);
	if (heartbeatSweep && heartbeatSweep.unref) heartbeatSweep.unref();

	/** @param {{ role: 'io' | 'compute', index: number }} slot */
	function spawn_worker(slot) {
		// This worker is (re)occupying its slot: reset the slot's not-yet-live
		// flag and drop any pending respawn timer before the new thread starts.
		restartSupervisor.noteSpawn(slot);
		const role = slot.role;
		// Shared-memory relay rings for this worker (fresh per spawn AND per
		// respawn - a replacement never inherits a dead worker's stream
		// state). The ceilings travel with the buffers so BOTH directions are
		// bounded by the same numbers.
		const relay_ring = relay_ring_kb > 0
			? {
				up: createRelayRingBuffer(relay_ring_kb * 1024),
				down: createRelayRingBuffer(relay_ring_kb * 1024),
				maxPendingBytes: relay_pending_max_bytes,
				maxPendingAgeMs: relay_pending_max_ms
			}
			: null;
		const connections = { limit: fdLimit, total: openConnections, mine: new Int32Array(new SharedArrayBuffer(4)) };
		const worker = new Worker(fileURLToPath(import.meta.url), {
			// `app` is the retained primaryInit output, replayed identically on
			// every spawn and respawn so a compute worker's replacement rejoins
			// the same shared-memory world.
			// `ioWorkers` is a correctness input, not diagnostics: worker-local
			// features that promise one authoritative in-memory home (mainly
			// the game lane) must reject a topology in which sockets can land
			// on more than one I/O worker. Passing the resolved count also
			// handles `auto` without asking a worker to guess from the
			// original env spelling.
			workerData: {
				mode: cluster_mode,
				role,
				totalWorkers: num,
				ioWorkers: io_count,
				app: app_worker_data,
				relayRing: relay_ring,
				// Threaded rather than re-read from env in the worker: the
				// sender-side ceiling is derived from the primary's spill
				// budget, and every worker must apply the SAME one or a large
				// publish is refused by some siblings and relayed by others.
				relayMaxFrameBytes: relay_frame_max_bytes,
				divergenceDiagnosticKey,
				processId,
				startupNotices,
				connections
			}
		});
		// lastHeartbeat starts at 0 - the worker is confirmed alive only after
		// its first 'ready' / 'heartbeat-ack' message arrives. spawnedAt
		// anchors the boot deadline before the first ack; ready flips the
		// watchdog from the boot regime to the steady-state regime.
		/** @type {WorkerMeta} */
		const meta = {
			threadId: worker.threadId,
			lastHeartbeat: 0,
			spawnedAt: monotonicNow(),
			ready: false,
			role,
			slot,
			ringWriter: null,
			ringReader: null,
			relayQuarantined: false,
			relayAttached: false,
			// When this worker reported ready. The gap from here to relayAttached
			// is one tick in a healthy worker, so a stale readyAt with no attach
			// is a worker serving traffic while invisible to the relay.
			readyAt: 0
		};
		if (relay_ring !== null) {
			const quarantineRelaySpill = createRelaySpillQuarantine({
				worker,
				meta,
				workers,
				requestWorkerExit
			});
			meta.ringWriter = new RingWriter(relay_ring.down, {
				maxPendingBytes: relay_pending_max_bytes,
				maxPendingAgeMs: relay_pending_max_ms,
				onOverflow: quarantineRelaySpill
			});
			// Wake peers after each validated run, even if a busy publisher
			// keeps refilling the inbound ring before it can drain to empty.
			meta.ringReader = new RingReader(relay_ring.up, (frames) => {
				for (const [w, m] of workers) {
					if (w !== worker && m.ringWriter !== null && relayRingEligible(m)) {
						if (m.ringWriter.writeFrames(frames)) m.ringWriter.flushNotify();
					}
				}
			}, {
				batchFrames: true,
				onDrainStart: () => {
					meta.lastHeartbeat = monotonicNow();
				},
				// Generous headroom over the sender's ENVELOPE ceiling: a frame
				// also carries the topic, the event, the raw payload and the
				// stream stamps, so it is legitimately a multiple of the
				// envelope it was measured from. This bounds unbounded growth
				// rather than fitting tightly - a frame this far past it means
				// a peer not applying the ceiling, or a corrupt stream.
				maxFrameBytes: relay_frame_max_bytes > 0 ? relay_frame_max_bytes * 4 + MAX_RELAY_TRACE_BYTES : Infinity,
				onOversized: (event) => {
					emitOperationalEvent({
						source: 'svelte-adapter-ws',
						component: 'runtime.cluster-relay',
						event: 'cluster-relay.frame-oversized',
						severity: 'error',
						dataClass: 'pseudonymous',
						message: 'A worker sent a relay frame larger than this process will reassemble; its relay stream was stopped.',
						attributes: { declaredBytes: event.declaredBytes, maxFrameBytes: event.maxFrameBytes }
					});
					// The incident is attributed once, onto a surviving sibling
					// worker, never onto the sender whose stream this stop just
					// cut off (its up spill is about to retire it). A worker
					// with no metrics registry ignores the notice; the
					// operational event above is the log record either way.
					attributeRelayIncident(workers, worker, {
						type: 'relay-frame-oversized',
						declaredBytes: event.declaredBytes,
						maxFrameBytes: event.maxFrameBytes
					});
				}
			});
			meta.ringReader.start();
		}
		workers.set(worker, meta);
		const replayDivergenceDiagnostics = () => {
			// Ready means the handler graph has installed its diagnostic listener.
			// Replaying earlier would let the boot-time control backlog consume an
			// otherwise-unknown message before that listener exists.
			for (const diagnostic of completedDivergenceDiagnostics.values()) {
				worker.postMessage({ type: 'state-divergence-diagnostic', diagnostic });
			}
		};

		worker.on('message', (msg) => {
			const meta = workers.get(worker);
			// Every liveness stamp the primary makes - the heartbeat clock any
			// inbound message advances, the ready edge and its readyAt, the
			// relay-attached flip - is made by recordWorkerMessage, so the health
			// verdict is driven elsewhere with a meta this same code produced.
			const transition = meta ? recordWorkerMessage(meta, msg, monotonicNow(), cluster_mode) : 'alive';
			if (msg.type === 'relay-attached') {
				// The worker's relay reader is live, so frames handed to its ring
				// will now be drained. Before this the fan-out skipped it - see
				// `relayAttached` where the slot is created. A worker posts this
				// once, and a respawn arrives on a fresh slot whose flag starts
				// false again; a repeat is not a transition and stamps nothing.
				// Only now is the worker UP as far as the restart budget is
				// concerned. Stamping the supervisor at `ready` instead would let
				// a worker the attach regime kills read as stably up - it is
				// killed only after the steady window, which is also the stable
				// window - so its every exit would reset the budget and a
				// deterministic attach failure would flap forever, one restart
				// per window, never reaching exhaustion.
				if (transition === 'attached' && meta.slot) restartSupervisor.noteReady(meta.slot);
				return;
			}
			if (msg.type === 'ready') {
				// An io worker reports 'ready' once it is listening; a compute
				// worker once its init hook has resolved. Both mark the worker
				// confirmed-alive (recordWorkerMessage above); the restart budget's
				// uptime clock is stamped on `relay-attached`, so a worker the
				// attach regime kills is charged as a fast flapper rather than a
				// stable one.
				if (msg.role === 'compute') {
					emitLifecycleEvent('cluster.compute.ready', 'Compute worker ready.',
						{ threadId: worker.threadId },
						() => console.log(`[svelte-adapter-ws] Compute worker ${worker.threadId} ready`));
				}
				else {
					emitLifecycleEvent('cluster.worker.listening', 'Worker thread listening.',
						{ threadId: worker.threadId, port },
						() => console.log(`[svelte-adapter-ws] Worker thread ${worker.threadId} listening on :${port}`));
					// First listening worker = the service accepts traffic.
					sdReadyOnce();
				}
				replayDivergenceDiagnostics();
			} else if (msg.type === 'heartbeat-ack') {
				// Liveness only; the clock already advanced above.
			} else if (msg.type === 'posture') {
				// A worker's own posture, for the socket this thread owns. The
				// path rides the report because the primary never sees the
				// per-build websocket options; binding is idempotent.
				bindPostureExport(msg.path);
				// A transition earns an immediate push: a defense daemon
				// reacting to the deployment entering siege must not wait out
				// the rest of the cadence window.
				// Keyed on the spawn-time thread id the exit handler retires with,
				// never on a worker-supplied one, so an entry cannot outlive the
				// worker that wrote it.
				if (meta && postureAggregate.note(meta.threadId, msg.line) && postureExporter !== null) {
					postureExporter.broadcast();
				}
			} else if (msg.type === 'publish') {
				// Single relay (postMessage fallback lane). Like every relay
				// forward below, a quarantined peer is skipped: these
				// postMessage lanes stay live as the encode-failure fallback
				// while the rings run, and without the check they would keep
				// feeding relay traffic to a worker already being torn down.
				for (const [w, m] of workers) {
					if (w !== worker && relayEligible(m)) {
						try { w.postMessage(msg); } catch { /* Keep forwarding to the other workers. */ }
					}
				}
			} else if (msg.type === 'publish-batch') {
				// Batched relay: one postMessage per microtask from the
				// publishing worker. Forward each message individually so
				// receiving workers use the same single-message 'publish' path
				// in their relayPublish handler. The stamped seq and the
				// sender's origin/ordinal/birth ride along as frame metadata
				// for the receive side.
				for (const { topic, envelope, compress, seq, epoch, capability, event, data, origin, ord, birth, generation, coalesced, key, json, traceContext } of msg.messages) {
					const relay = coalesced === true
						? { type: 'publish-coalesced', topic, event, key, json }
						: { type: 'publish', topic, envelope, compress, seq, epoch, capability, event, data, origin, ord, birth, generation };
					if (traceContext) relay.traceContext = traceContext;
					for (const [w, m] of workers) {
						if (w !== worker && relayEligible(m)) {
							try { w.postMessage(relay); } catch { /* Keep forwarding to the other workers. */ }
						}
					}
				}
			} else if (msg.type === 'publish-batched') {
				// Wire-level batched relay (platform.publishBatched). Forward
				// the whole event list as one IPC frame so receiving workers
				// can re-detect the fast path locally and dispatch a single
				// batch envelope, instead of degrading to N individual relays.
				for (const [w, m] of workers) {
					if (w !== worker && relayEligible(m)) {
						try { w.postMessage(msg); } catch { /* Keep forwarding to the other workers. */ }
					}
				}
			} else if (msg.type === 'state-hash') {
				// A worker's periodic structure-only state hash. Stamp it with the
				// primary's own epoch - which dodges worker wall-clock skew - and
				// compare once every live worker has reported into that epoch. Only
				// the integer hashes and a thread id crossed the boundary.
				//
				// Live = a worker that has confirmed itself alive at least once; a
				// still-starting worker (lastHeartbeat 0) can neither stall the
				// comparison nor be judged a phantom minority.
				const liveThreadIds = [];
				for (const [w, m] of workers) if (m.lastHeartbeat > 0) liveThreadIds.push(w.threadId);
				// Bucket width: an explicit primary override, else twice the worker's
				// advertised reporting interval, so one fixed-period round from every
				// worker lands in one bucket. The reporter jitters only its first fire,
				// which is what makes that true.
				const epochMs = state_hash_epoch_ms > 0
					? state_hash_epoch_ms
					: 2 * (msg.intervalMs > 0 ? msg.intervalMs : 30000);
				// The QUIET lane first: a disagreement over topics nobody is publishing
				// is expected worker lifecycle - a respawn holds none of its siblings'
				// quiet history and can never re-learn it - so it is a deduplicated
				// log-only diagnostic and NEVER a restart trigger. Only counts and an
				// epoch cross into the record.
				if (typeof msg.quietHash === 'number') {
					const quietDivergence = stateHashDetector.recordQuiet(msg.threadId, msg.quietHash, liveThreadIds, epochMs);
					if (quietDivergence) {
						emitOperationalEvent({
							source: 'svelte-adapter-ws',
							component: 'runtime.divergence',
							event: 'divergence.quiet-state',
							severity: 'warn',
							dataClass: 'operational',
							message: 'Workers disagree about quiet-topic history; this is expected after a worker restart and never triggers a restart.',
							attributes: {
								epoch: quietDivergence.epoch,
								workers: liveThreadIds.length,
								minorityWorkers: quietDivergence.minorityThreadIds.length
							}
						});
					}
				}
				const divergence = stateHashDetector.record(msg.threadId, msg.hash, liveThreadIds, epochMs);
				if (divergence) {
					const minoritySet = new Set(divergence.minorityThreadIds);
					const diagnosticId = beginDivergenceCollection(divergence, liveThreadIds);
					// The production signal references ONLY an opaque diagnostic id.
					// Per-thread hashes, roles and keyed sequence summaries are retained
					// behind the authenticated lookup, not copied into logs.
					emitOperationalEvent({
						source: 'svelte-adapter-ws',
						component: 'runtime.divergence',
						event: 'divergence.detected',
						severity: 'error',
						dataClass: 'pseudonymous',
						message: 'Cross-worker state divergence was detected; evidence is retained behind the authenticated diagnostic lookup.',
						attributes: { diagnosticId }
					});
					// Notice each live worker so it increments its own registry counter
					// with its role - the primary holds no registry over the thread
					// boundary. Epoch-deduped at the detector, so one increment per role
					// per divergent epoch.
					for (const [w, workerMeta] of workers) {
						if (!liveThreadIds.includes(workerMeta.threadId)) continue;
						const role = minoritySet.has(workerMeta.threadId) ? 'minority' : 'majority';
						w.postMessage({
							type: 'state-divergence',
							epoch: divergence.epoch,
							role,
							diagnosticId,
							topicLimit: DIVERGENCE_TOPIC_LIMIT
						});
					}
					// Action gate, default OFF: only when explicitly enabled does the
					// primary terminate the minority worker(s); the existing exit handler
					// respawns them under the restart budget so they reconnect and
					// re-converge. Off means log and count, never auto-kill.
					if (bootSettings.restartOnStateDivergence) {
						for (const [w] of workers) {
							if (minoritySet.has(w.threadId)) {
								console.error(`[svelte-adapter-ws/runtime.primary] asking minority worker %d to exit to re-converge (${ENV_PREFIX}RESTART_ON_STATE_DIVERGENCE=1)`, w.threadId);
								requestWorkerExit(w, 1);
							}
						}
					}
				}
			} else if (msg.type === 'state-divergence-detail') {
				const entry = divergenceCollections.get(msg.diagnosticId);
				const reporter = meta?.threadId;
				if (entry && Number.isInteger(reporter) && entry.expectedThreadIds.includes(reporter)) {
					entry.reports.set(reporter, {
						threadId: reporter,
						summary: msg.summary
					});
					if (entry.reports.size === entry.expectedThreadIds.length) {
						finishDivergenceCollection(msg.diagnosticId);
					}
				}
			} else if (msg.type === 'relay-gap') {
				// A worker found a hole in a relay stream that is dense by
				// construction, so it lost frames its siblings received - it has
				// already logged which ones and counted them on its own registry.
				// Nothing is compared here: unlike a divergent hash, the reporter
				// names ITSELF, so there is no majority to weigh and no way to act
				// on the wrong worker. Only a thread id and a frame count crossed
				// the boundary.
				console.error('[svelte-adapter-ws/runtime.primary] relay-gap worker=%d frames=%d', msg.threadId, msg.count);
				// Same action gate as a divergence, for the same reason: the worker
				// is missing state its siblings have, and a restart is what re-syncs
				// it. Off by default - logged and counted, never auto-killed.
				if (bootSettings.restartOnStateDivergence) {
					console.error(`[svelte-adapter-ws/runtime.primary] asking worker %d to exit to re-sync after a relay gap (${ENV_PREFIX}RESTART_ON_STATE_DIVERGENCE=1)`, msg.threadId);
					requestWorkerExit(worker, 1);
				}
			} else if (msg.type === 'metrics-request') {
				// A worker's scrape route wants the cluster-wide picture. Ask every
				// worker that has confirmed ready - an unbooted one has no registry
				// to report and would only burn the deadline - then hand the replies
				// back to the requester to merge. Join a collection already in
				// flight rather than starting a second.
				if (!metricsCollections.join(worker, msg.id)) {
					// Every worker the cluster is CONFIGURED to run, not just those
					// currently ready. A worker that is down or restarting is exactly
					// the case an operator needs to see, and counting only the live
					// roster would report a shrunken cluster as complete.
					const targets = [];
					for (const [w, m] of workers) if (m.ready) targets.push({ worker: w, threadId: m.threadId });
					if (targets.length === 0) {
						// No worker is ready - a restart storm, which is exactly when
						// the carried counter totals matter most. Omitting them here
						// would make every counter family vanish from the document and
						// reappear later at its carried value, which Prometheus reads
						// as a new series rather than a continuing one.
						const only = metricsCollections.retiredReport();
						try {
							worker.postMessage({
								type: 'metrics-result', id: msg.id,
								reports: only === null ? [] : [only], expected: num, reporting: 0
							});
						} catch { /* requester already gone */ }
					} else {
						const entry = metricsCollections.begin(worker, msg.id, targets.map((t) => t.threadId));
						entry.expected = num;
						// The primary's deadline is shorter than the requester's, so the
						// requester's timer is a backstop rather than the normal path and
						// a partial answer still reports which workers were missing.
						const budget = Math.max(25, Math.floor((typeof msg.timeoutMs === 'number' ? msg.timeoutMs : 2000) * 0.8));
						entry.timer = setTimer(finishMetricsCollection, budget);
						if (typeof entry.timer?.unref === 'function') entry.timer.unref();
						let done = false;
						for (const t of targets) {
							try {
								t.worker.postMessage({ type: 'metrics-collect', id: msg.id });
							} catch {
								// Worker died between the ready check and the send. Counted
								// off by thread id so it cannot be double-counted, and its
								// last known counter totals still reach the document.
								done = metricsCollections.missed(t.threadId);
							}
						}
						if (done) finishMetricsCollection();
					}
				}
			} else if (msg.type === 'metrics-report') {
				if (metricsCollections.note(msg.id, msg.threadId, msg.samples)) finishMetricsCollection();
			} else if (msg.type === 'metrics-final') {
				metricsCollections.noteFinal(msg.threadId, msg.samples);
			}
		});

		worker.on('exit', (code) => {
			// A worker that was killed did not count its connections out.
			Atomics.sub(openConnections, 0, Atomics.exchange(connections.mine, 0, 0));
			const meta = workers.get(worker);
			// The dead worker's slot ({ role, index }) drives the respawn so
			// its replacement re-occupies the SAME slot in the SAME role with
			// the same replayed workerData.app.
			const role = meta?.role ?? 'io';
			// The id stamped at spawn, NOT worker.threadId: Node nulls the
			// handle before emitting 'exit', so reading it here yields -1.
			const deadThreadId = meta?.threadId ?? -1;
			// Carry this worker's final COUNTER totals forward. Its replacement
			// starts from zero, and without the carry the cluster sum would drop by
			// whatever it had accumulated - which Prometheus reads as a counter
			// reset, spiking every rate() on every routine worker restart.
			metricsCollections.retire(deadThreadId);
			// Drop its posture too. A worker that died while in siege would
			// otherwise hold the deployment at siege for as long as the primary
			// runs, and the aggregate is the WORST worker by design.
			postureAggregate.retire(deadThreadId);
			// And leaves the hash comparison. A thread that will never report
			// again must not hold an epoch bucket open, or the lane stops judging
			// the workers that are still alive.
			stateHashDetector.forget(deadThreadId);
			// A dead worker will never answer an open collection. Counting it off
			// here - keyed, so a worker that already answered is not counted twice -
			// lets the collection finish now instead of waiting out its full
			// deadline, which every scrape overlapping a restart would otherwise pay.
			if (metricsCollections.missed(deadThreadId)) finishMetricsCollection();
			// Release the relay rings: close() unblocks each side's pending
			// Atomics wait so no promise (or the SharedArrayBuffer it retains)
			// outlives the worker.
			if (meta?.ringReader) meta.ringReader.close();
			if (meta?.ringWriter) meta.ringWriter.close();
			workers.delete(worker);
			exit_requested.delete(worker);
			if (!shutting_down) {
				// Each worker owns its listen socket in reuseport mode - when
				// it dies, the kernel stops routing to it automatically, so
				// there is no acceptor to pause. Charge the attempt against
				// THIS slot only and schedule ITS own respawn after ITS own
				// backoff. onExhausted (exit) fires from inside the supervisor
				// when the slot passes its attempt cap.
				const slot = meta?.slot ?? { role, index: 0 };
				const outcome = restartSupervisor.noteExit(slot);
				if (outcome && !('exhausted' in outcome)) {
					emitLifecycleEvent('cluster.worker.restarting', 'An exited worker is scheduled to restart.',
						{
							threadId: deadThreadId, role: slot.role, index: slot.index, code,
							delayMs: outcome.delay, attempt: outcome.attempts, maxAttempts: RESTART_MAX_ATTEMPTS
						},
						() => console.log(
							`[svelte-adapter-ws] Worker thread ${deadThreadId} (${slot.role}#${slot.index}) exited with code ${code}, ` +
							`restarting in ${outcome.delay}ms... (attempt ${outcome.attempts}/${RESTART_MAX_ATTEMPTS})`
						));
				}
			}
			// If shutting down and all workers have exited, exit immediately.
			if (shutting_down && workers.size === 0) {
				process.exit(shutdown_exit_code);
			}
		});

		worker.on('error', (err) => {
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.cluster',
				event: 'cluster.worker-error',
				severity: 'error',
				dataClass: 'application',
				message: 'A worker thread reported an error.',
				attributes: { error: diagnosticError(err) }
			});
		});
	}

	// One stable slot per desired worker. Registering every slot up front lets
	// the supervisor account for it (desired() / reconcile()) before its first
	// worker reports, and a respawn always targets the same { role, index }.
	for (let i = 0; i < io_count; i++) restartSupervisor.register({ role: 'io', index: i });
	for (let i = 0; i < compute_count; i++) restartSupervisor.register({ role: 'compute', index: i });
	for (let i = 0; i < io_count; i++) spawn_worker({ role: 'io', index: i });
	for (let i = 0; i < compute_count; i++) spawn_worker({ role: 'compute', index: i });
	// From here a latched signal has a fleet to shut down, so it waits for the
	// end of this branch instead of exiting directly.
	fleet_spawned = true;

	// --- TLS certificate hot-reload (cluster primary half) ---
	// The primary watches the cert directory and, on a renewed cert (certbot /
	// cert-manager), broadcasts {type:'tls-reload'} so every worker swaps its
	// own secure context in place (each worker validates + fingerprint-gates
	// its own apply; a bad cert keeps the previous one). The primary itself
	// terminates no TLS - reuseport workers own their listen sockets - so it
	// only tracks the disk cert's identity for observability. Live
	// connections survive a swap; node applies the new context to new
	// handshakes without re-binding.
	/** @type {{ stop: () => void } | null} */
	let primaryCertWatcher = null;
	let primaryTlsState = { hosts: [], fingerprint: null, notAfter: null, notAfterText: null };

	// Reload-path health, mirroring the per-worker record. The primary is the
	// only thing watching the cert directory in cluster mode, so a primary
	// whose watcher never started broadcasts nothing and NO worker ever picks
	// up a renewal - while every probe in the fleet stays green until the
	// served leaf expires and every handshake fails at once. Hourly sentinel,
	// armed only while degraded, silent until the leaf is inside the alert
	// window.
	const TLS_DEGRADED_CHECK_MS = 3600000;
	const primaryTlsHealth = { degraded: null, notAfter: null, notAfterText: null };
	let primaryTlsSentinel = null;
	/** Print the expiry alert immediately if the served cert is inside the window. */
	function primaryTlsExpiryAlert() {
		const alert = certExpiryAlert(primaryTlsHealth, wallEpoch());
		if (alert !== null) console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_DEGRADED_EXPIRY, alert));
	}
	function primaryTlsArmSentinel() {
		if (primaryTlsSentinel !== null) return;
		primaryTlsSentinel = setIntervalTimer(() => {
			const line = certExpiryAlert(primaryTlsHealth, wallEpoch());
			if (line !== null) console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_DEGRADED_EXPIRY, line));
		}, TLS_DEGRADED_CHECK_MS);
		if (primaryTlsSentinel && primaryTlsSentinel.unref) primaryTlsSentinel.unref();
	}
	/** A read failure: superseded by the next read that works. */
	function primaryTlsDegraded(reason) {
		primaryTlsLedger.failed(reason);
		primaryTlsExpiryAlert();
	}
	function primaryTlsDisarm() {
		if (primaryTlsSentinel !== null) {
			clearIntervalTimer(primaryTlsSentinel);
			primaryTlsSentinel = null;
		}
	}
	// Which degradations a successful read can clear is policy, and the worker
	// half already owns that policy (handler/tls-state.js). The primary reads
	// it from the same ledger rather than keeping a second copy inline: a dead
	// watch is sticky and survives any later success, because the success
	// proves a certificate was readable and proves nothing about the watcher,
	// while a read failure is superseded by the next read that works.
	const primaryTlsLedger = createTlsDegradedLedger({
		health: primaryTlsHealth,
		onRecovered: (was, still) => {
			emitLifecycleEvent('tls.primary.recovered', 'The primary can read the certificate again.',
				{ previousReason: was, remainingReason: still },
				() => {
					if (still === null) console.log(`[svelte-adapter-ws/runtime.tls] primary certificate read recovered (was: ${was})`);
					else console.log(`[svelte-adapter-ws/runtime.tls] primary certificate read recovered (was: ${was}); still degraded: ${still}`);
				});
		},
		armSentinel: () => primaryTlsArmSentinel(),
		disarmSentinel: primaryTlsDisarm
	});
	function primaryTlsRecovered() {
		primaryTlsLedger.recovered();
	}
	/** The watch-death variant: sticky, surviving every later success. */
	function primaryTlsWatchDegraded(reason) {
		primaryTlsLedger.watchFailed(reason);
		primaryTlsExpiryAlert();
	}
	function onCertChange() {
		let failure = null;
		primaryTlsState = reloadClusterTls({
			workers: workers.keys(),
			source: { certPath: ssl_cert, hosts: ssl_sni_hosts },
			state: primaryTlsState,
			onError: (err) => { failure = err && err.message ? err.message : String(err); }
		});
		primaryTlsHealth.notAfter = primaryTlsState.notAfter ?? null;
		primaryTlsHealth.notAfterText = primaryTlsState.notAfterText ?? null;
		if (failure !== null) {
			console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_PRIMARY_RELOAD_READ), failure);
			primaryTlsDegraded('the renewed certificate is unreadable on the primary');
		} else {
			primaryTlsRecovered();
		}
	}
	if (is_tls && ssl_watch) {
		// Record the boot cert's identity so the reload broadcast has a baseline to
		// report against, and its expiry so a later failure can be reported with the
		// number that says how urgent it is. A parse failure only degrades
		// primary-side observability - the workers gate on their own reads.
		try {
			primaryTlsState = readCertIdentity(ssl_cert, ssl_sni_hosts);
			primaryTlsHealth.notAfter = primaryTlsState.notAfter;
			primaryTlsHealth.notAfterText = primaryTlsState.notAfterText;
		} catch (err) {
			console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_PRIMARY_BOOT_READ), err && err.message ? err.message : err);
		}
		// Guard the watcher start: fs.watch throws ENOENT synchronously when the
		// cert's parent directory does not exist (a not-yet-mounted secret volume,
		// a mistyped path). Single-process degrades gracefully here (its cert-read
		// gates the watcher), so the cluster primary must too - log and rely on
		// the check of the files rather than crash-loop the whole process at boot.
		try {
			primaryCertWatcher = createCertWatcher({
				certPath: ssl_cert,
				keyPath: ssl_key,
				debounceMs: ssl_reload_debounce_ms,
				onChange: onCertChange,
				// A watch that dies AFTER starting arrives as an event, not a
				// throw, so the catch below never sees it - and an `error` event
				// with no listener is rethrown, which on the primary is an
				// uncaught exception that takes the whole fleet down. Reported
				// under its own id because the causes and the operator's next
				// move differ from a watch that never started. The reference is
				// KEPT: a replaced directory gets one final debounced read after
				// this report, and only `stop()` clears that timer, so a shutdown
				// inside the debounce window must still be able to reach it.
				onError: (err) => {
					console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_PRIMARY_WATCH_LOST), err && err.message ? err.message : err);
					primaryTlsWatchDegraded('the primary certificate directory watch stopped, so a renewal is noticed only by the check of the files every minute');
				}
			});
			primaryCertWatcher.start();
			const directory = dirname(ssl_cert);
			emitLifecycleEvent('tls.primary.watch-started', 'The primary is watching for cluster certificate renewals.',
				{ directory },
				() => console.log(`[svelte-adapter-ws/runtime.tls] primary watching ${directory} for certificate renewals (cluster broadcast reload)`));
		} catch (err) {
			// The watcher is kept: it goes on checking the files.
			console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_PRIMARY_WATCH), err && err.message ? err.message : err);
			// Nothing retries the watch. Sticky, because no later success can resurrect a
			// watcher - a read that works proves a certificate was readable and
			// proves nothing about the watch.
			primaryTlsWatchDegraded('the primary certificate directory watch failed to start, so a renewal is noticed only by the check of the files every minute');
		}
	}

	function force_shutdown() {
		shutdown_exit_code = 1;
		shutting_down = true;
		restartSupervisor.stopAll();
		closePostureExport();
		// Workers abort their in-flight requests and exit on their own. The
		// bounded termination fallback still handles an unresponsive worker.
		for (const [worker] of workers) requestWorkerExit(worker, 1);
		if (workers.size === 0) process.exit(1);
	}

	/** @param {'SIGINT' | 'SIGTERM'} reason */
	async function graceful_shutdown(reason) {
		if (shutting_down) { force_shutdown(); return; }
		shutting_down = true;
		// A worker still finishing its own boot can report `ready` after this
		// point; the announcement is withheld from here on for the same reason
		// a mid-boot signal withholds it.
		sd_ready_withheld = true;
		sdNotify.stopping();
		sdNotify.disarmWatchdog();
		emitLifecycleEvent('cluster.shutdown.started', 'The primary is shutting down workers.',
			{ signal: reason, workers: workers.size },
			() => console.log(`[svelte-adapter-ws] Primary received ${reason}, shutting down ${workers.size} workers...`));

		// Cancel all pending worker restarts so we don't spawn during
		// shutdown. (The supervisor also re-checks shutting_down when a timer
		// fires, so a respawn already in flight is a no-op even if it races
		// this.)
		restartSupervisor.stopAll();

		// Stop the cert-directory watcher so it never holds the loop or fires
		// a broadcast at exiting workers.
		if (primaryCertWatcher) { primaryCertWatcher.stop(); primaryCertWatcher = null; }

		// Step 1: readiness OFF on every worker, BEFORE the delay below. The
		// workers own the readiness route, so this is what makes the delay do
		// its job: a load balancer polls readiness, and it can only deregister
		// this instance during the propagation window if the answer flips at
		// the START of that window. Draining is not closing - every worker
		// keeps its listen socket open and keeps serving, so the requests the
		// balancer has not stopped sending yet are still answered.
		for (const [worker] of workers) {
			try { worker.postMessage({ type: 'drain' }); } catch { /* worker already exiting */ }
		}
		emitLifecycleEvent('cluster.draining', 'The primary requested a readiness drain on all workers.',
			{ workers: workers.size },
			() => console.log(`[svelte-adapter-ws/runtime.primary] Readiness now reports NOT ready on ${workers.size} worker(s); still accepting.`));

		// Step 2: keep accepting connections until the load balancer has had
		// time to remove this pod from rotation (Kubernetes rolling updates).
		// SHUTDOWN_DELAY_MS=0 (default) skips this and is correct for non-k8s
		// deploys.
		if (shutdown_delay > 0) {
			emitLifecycleEvent('cluster.shutdown.waiting', 'The primary is waiting for load balancer drain.',
				{ delayMs: shutdown_delay },
				() => console.log(`[svelte-adapter-ws/runtime.primary] Waiting ${shutdown_delay}ms for load balancer drain...`));
			await new Promise((resolve) => setTimer(resolve, shutdown_delay));
		}

		// The export's readers are told the only way the contract has: the
		// cadence stops. Closing here rather than at the last worker's exit
		// releases the path while this thread still owns it, so a restarted
		// deployment binds a path nothing is holding.
		closePostureExport();

		// Step 3: tell workers to drain and exit. Each worker bounds its OWN
		// whole teardown (hooks plus both drains) by SHUTDOWN_TIMEOUT.
		for (const [worker] of workers) {
			try { worker.postMessage({ type: 'shutdown' }); } catch { /* worker already exiting */ }
		}

		// Backstop, not the budget: the workers self-bound at SHUTDOWN_TIMEOUT,
		// so this fires one exit grace LATER and only reaches a worker whose
		// teardown machinery is itself wedged - a worker inside its budget must
		// never lose the race to its own supervisor. Each request carries its
		// own SIGKILL fallback. The last worker's exit handler
		// (workers.size === 0) performs the clean primary process.exit(0).
		//
		// SHUTDOWN_TIMEOUT=0 is the no-budget spelling, so there is no
		// force-exit to arm: each worker awaits its own hook, drain and
		// cleanup listeners for as long as they take, and cutting them off
		// from here would be the same deadline by another name.
		if (shutdown_timeout > 0) {
			const t = setTimer(() => {
				for (const [worker] of workers) requestWorkerExit(worker, 0);
			}, shutdown_timeout * 1000 + WORKER_EXIT_GRACE_MS);
			if (t && t.unref) t.unref();
		} else {
			emitLifecycleEvent('cluster.shutdown.unbounded', 'The primary will wait for workers to finish without a shutdown budget.',
				{ envPrefix: ENV_PREFIX, timeoutSeconds: 0 },
				() => console.log(`[svelte-adapter-ws/runtime.primary] ${ENV_PREFIX}SHUTDOWN_TIMEOUT=0: no shutdown budget - workers exit when their own teardown finishes, however long that takes.`));
		}
	}

	// The fleet is up and every handler above is installed, so the latch is
	// spent: a signal from here on dispatches straight into the shutdown, and
	// one taken during boot runs now, against the complete fleet.
	primary_booted = true;
	if (boot_signal) graceful_shutdown(boot_signal);
} else {
	// ── Worker thread or single-process mode ─────────────────────────────

	let shuttingDown = false;
	/** @type {string | null} */
	let latchedSignal = null;

	/**
	 * Await every 'sveltekit:shutdown' listener. `process.emit` would discard
	 * returned thenables; invoking the listeners directly lets async cleanup
	 * (draining queues, closing database pools) actually finish inside the
	 * shutdown budget.
	 *
	 * @param {string} reason
	 */
	/**
	 * Run every `sveltekit:shutdown` listener, and report whether they all
	 * settled inside the budget.
	 *
	 * Started CONCURRENTLY rather than awaited one after another: sequential
	 * awaits make one slow listener eat the budget the rest were meant to share,
	 * and a listener that never settles then denies every later one its turn
	 * entirely. A synchronous throw and a rejected promise are reported
	 * separately because they fail at different points and usually for different
	 * reasons.
	 *
	 * @param {string} reason
	 * @param {AbortSignal | null} signal
	 * @param {number | null} deadline
	 * @param {string} prefix
	 * @returns {Promise<boolean>} false when the budget expired first
	 */
	async function runShutdownCleanup(reason, signal, deadline, prefix) {
		const listeners = process.listeners('sveltekit:shutdown');
		if (listeners.length === 0) return true;
		/** @type {Promise<void>[]} */
		const pending = [];
		for (const listener of listeners) {
			try {
				const result = listener.call(process, reason, { reason, signal, deadline });
				if (result && typeof (/** @type {any} */ (result).then) === 'function') {
					pending.push(Promise.resolve(result).catch((err) => {
						// The worker tag trails the invariant text so the line stays
						// findable by its documented prefix on every thread.
						console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.SHUTDOWN_LISTENER_REJECTED,
							prefix ? ' ' + prefix.trim() : ''), err);
					}));
				}
			} catch (err) {
				console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.SHUTDOWN_LISTENER_THREW,
					prefix ? ' ' + prefix.trim() : ''), err);
			}
		}
		if (pending.length === 0) return true;
		return await Promise.race([
			Promise.all(pending).then(() => true),
			whenShutdownAborted(signal).then(() => false)
		]);
	}

	/**
	 * Resolve when `signal` aborts, and never otherwise. The never-settling half
	 * is deliberate: this is one side of a race, so "no budget" has to mean this
	 * side never wins rather than winning at once.
	 * @param {AbortSignal | null} signal
	 * @returns {Promise<void>}
	 */
	function whenShutdownAborted(signal) {
		if (!signal) return new Promise(() => {});
		if (signal.aborted) return Promise.resolve();
		return new Promise((resolve) => {
			signal.addEventListener('abort', () => resolve(), { once: true });
		});
	}

	// Node stores a timer delay in a signed 32-bit int and silently rearms
	// anything larger to 1ms, so this is the longest "never" a timer can express.
	const MAX_TIMER_MS = 2147483647;

	// How long a shutdown waits for an `init` that is still running. Long enough for
	// one that is nearly through, short enough that a supervisor which kills after 10
	// seconds never has to. At most half of SHUTDOWN_TIMEOUT, so that the requests
	// and the cleanup keep the rest.
	const INIT_STOP_WAIT_MS = 5000;

	// Settles once `start()` is through and the relay traffic it held back is
	// delivered. Never when `init` never settles.
	/** @type {PromiseWithResolvers<void>} */
	const { promise: boot, resolve: bootEnded } = Promise.withResolvers();

	/**
	 * Flip readiness and say so, exactly once whichever path arrives first.
	 *
	 * Two do: a signal taken while the server is still booting, and the shutdown
	 * sequence itself. Announcing per call would read as two separate shutdowns,
	 * and announcing only in the sequence would leave the boot-signal case
	 * silent about a drain that had already begun.
	 *
	 * @param {typeof import('./handler.js') | null} h
	 * @param {string} [prefix]
	 */
	function beginDrainAnnounced(h, prefix = '') {
		if (h?.beginDrain()) {
			emitLifecycleEvent('runtime.draining', 'Readiness is off while draining.',
				{ threadId },
				() => console.log(`[svelte-adapter-ws] ${prefix}Readiness now reports NOT ready (draining); still accepting.`));
		}
	}

	/**
	 * Exit once stdout and stderr have both taken what was just written.
	 *
	 * A pipe accepts writes asynchronously, so exiting in the same turn as the
	 * final console line can drop it - and that line is the one saying whether
	 * the shutdown was clean, which is the line a supervisor's log capture
	 * reads. Both streams, because the NOT-clean line and every indexed
	 * error go to stderr. Bounded, because a stream that never drains (a closed
	 * reader) must not be able to hold the exit open either.
	 *
	 * @param {number} code
	 */
	function exitAfterFlush(code) {
		let pending = 2;
		let done = false;
		/** @type {any} */
		let timer = null;
		const go = () => {
			if (done) return;
			done = true;
			if (timer) clearTimeout(timer); // determinism-allow: process exit, outside the replayable runtime
			process.exit(code);
		};
		const one = () => { if (--pending === 0) go(); };
		timer = setTimeout(go, 250); // determinism-allow: process exit, outside the replayable runtime
		process.stdout.write('', one);
		process.stderr.write('', one);
	}

	/** @type {(() => void) | null} */
	let closeWorkerRelay = null;

	/**
	 * Hand the primary the counts since the last scrape, among them the fatal
	 * assertion that may be the reason for this exit. The message arrives before
	 * the exit does.
	 * @param {typeof import('./handler.js')} handler
	 */
	function reportFinalMetrics(handler) {
		if (isMainThread) return;
		try { parentPort?.postMessage({ type: 'metrics-final', threadId, samples: handler.collectLocalMetrics() }); } catch { /* the exit still stands */ }
	}

	/**
	 * @param {string} reason - an OS signal name, or 'shutdown' when the
	 *   cluster primary asked this worker to go down (the primary already
	 *   spent the load-balancer delay, so it is not spent again here)
	 * @param {typeof import('./handler.js')} handler
	 */
	async function performShutdown(reason, handler) {
		if (shuttingDown) return;
		shuttingDown = true;
		// The instance the handler graph loaded, which exists by now.
		const { abortInFlightRequests } = await import('./handler/lifecycle.js');
		if (isMainThread) {
			sdNotify.stopping();
			sdNotify.disarmWatchdog();
		}
		const prefix = isMainThread ? '' : `[worker ${threadId}] `;
		emitLifecycleEvent('runtime.shutdown.started', 'Graceful shutdown started.',
			{ threadId, reason, signal: reason === 'shutdown' ? null : reason },
			() => console.log(`[svelte-adapter-ws] ${prefix}Received ${reason}, shutting down gracefully...`));

		// Step 1: readiness OFF, BEFORE the delay below. The delay exists so a load
		// balancer can deregister this instance before its sockets close, and the
		// balancer polls readiness to decide - so flipping readiness together with
		// the socket close (which is what a single shutdown step does) means new
		// requests keep being routed here for the whole propagation window and then
		// meet a closed socket. Draining is not closing: the listen socket stays
		// open and in-flight and newly arriving requests are still served.
		beginDrainAnnounced(handler, prefix);

		// Step 2: Load balancer drain delay (only for OS signals, not when the
		// primary tells us to shutdown - the primary already waited its own delay).
		if (shutdown_delay > 0 && (reason === 'SIGTERM' || reason === 'SIGINT')) {
			emitLifecycleEvent('runtime.shutdown.waiting', 'Waiting for load balancer drain.',
				{ threadId, delayMs: shutdown_delay },
				() => console.log(`[svelte-adapter-ws] ${prefix}Waiting ${shutdown_delay}ms for load balancer drain...`));
			await new Promise((resolve) => setTimeout(resolve, shutdown_delay)); // determinism-allow: process-level shutdown pacing, outside the replayable runtime
		}

		// ONE budget for everything that follows. Application code runs in two of
		// the three phases below, and an app hook that never settles used to hold
		// the process indefinitely: the timeout only ever bounded the drain, which
		// is the one phase the adapter controls. Now every phase races the same
		// AbortSignal, so SHUTDOWN_TIMEOUT is what it claims to be - a bound on the
		// whole sequence - and the phase that ran out of it is named in the log.
		// The delay above is deliberately outside the budget: it is a wait the
		// operator asked for, not work that can overrun.
		//
		// SHUTDOWN_TIMEOUT=0 means NO budget: nothing aborts, and every phase is
		// awaited to completion the way an unbounded await always did. It is the
		// only way to say "never cut my cleanup off", so it has to exist - and it
		// must not be spelled by accident, which is why the line below says so.
		//
		// The timer is deliberately NOT unref'd, and is cleared the moment the
		// sequence finishes. It is what keeps the process alive across the awaited
		// teardown: a pending promise does not hold Node's event loop open, so an
		// unref'd budget would let the process exit out from under an app's cleanup
		// the instant the loop went idle - abandoning exactly the work these phases
		// exist to wait for, and doing it silently. With no budget the timer still
		// exists for exactly that reason, and only for it: it is armed as far out
		// as Node will take (a longer delay silently becomes 1ms), so it never
		// fires - it only holds the loop open while the awaits run.
		const budget_ms = shutdown_timeout * 1000;
		const bounded = budget_ms > 0;
		const expiry = new AbortController();
		const budget_timer = bounded
			? setTimeout(() => expiry.abort(), budget_ms) // determinism-allow: process-level shutdown budget, outside the replayable runtime
			: setTimeout(() => {}, MAX_TIMER_MS); // determinism-allow: holds the loop open across the awaited teardown
		// Wall-clock, so an app hook can compare it against its own Date.now();
		// null with no budget, which is how a hook reads "nothing will cut me off"
		// rather than having to guess from a far-future number.
		const deadline = bounded ? wallEpoch() + budget_ms : null;
		// Handed to app code and raced by the phases below only when it can
		// actually fire. With no budget every phase simply awaits.
		const signal = bounded ? expiry.signal : null;
		if (!bounded) {
			emitLifecycleEvent('runtime.shutdown.unbounded', 'Shutdown will wait for hooks, requests and cleanup without a time limit.',
				{ threadId, envPrefix: ENV_PREFIX, timeoutSeconds: 0 },
				() => console.log(
					`[svelte-adapter-ws] ${prefix}${ENV_PREFIX}SHUTDOWN_TIMEOUT=0: no shutdown budget - the shutdown hook, the in-flight drain and the ` +
					'cleanup listeners are awaited for as long as they take, so a wedged one holds this process until it is killed.'
				));
		}
		const t_close = monotonicNow();

		// Steps 3 to 5 run under try/catch/finally. The budget timer is REF'D and
		// this path is invoked unawaited from the signal handler, so a throw that
		// escaped would both skip the clear and surface as an unhandled rejection:
		// the process would either die on that rejection with the clean teardown
		// never reached, or - if the app installs an unhandledRejection handler, as
		// plenty do - keep running on the ref'd timer with no exit path left at all.
		// Neither of those is an exit, which is what this function owes its caller.
		let drained = false;
		let cleaned = false;
		try {
			// A stop during `init` lets it finish, so that the hooks below can undo
			// its work, but only for a limited time: it may wait for something that
			// never comes. Without a budget nothing is cut off, `init` neither.
			await (bounded
				? Promise.race([boot, new Promise((resolve) => setTimeout(resolve, Math.min(INIT_STOP_WAIT_MS, budget_ms / 2)))]) // determinism-allow: process-level shutdown pacing
				: boot);

			// Steps 3 and 4: the hooks.ws `shutdown` hook flushes app state (last
			// metrics, cron drain, external bridge teardown), then the listen socket
			// closes, WebSocket clients get their 1001, and in-flight requests
			// finish. All of it is the built handler's close path, so a consumer
			// closing the server directly walks the same sequence this entry does;
			// the hook is bounded inside it by the signal, so a wedged hook no
			// longer keeps the socket open, and an overrun in the drain is reported
			// there with the budget that expired.
			drained = await handler.shutdown({ reason, signal, deadline, timeoutMs: budget_ms, dispose: true });

			// Step 5: the hooks.ws `dispose` hook, which no `close` hook or request
			// needs any more, then process-level cleanup, after the drain so a
			// listener closing a pool or writing a final record sees no request
			// still using it.
			await handler.dispose({ reason, signal, deadline });
			cleaned = await runShutdownCleanup(reason, signal, deadline, prefix);
			if (!cleaned) {
				console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.SHUTDOWN_LISTENERS_UNSETTLED,
					`${budget_ms}ms)${prefix ? ' ' + prefix.trim() : ''}; exiting anyway - their cleanup did NOT finish.`));
			}
		} catch (err) {
			// Nothing above is allowed to refuse the shutdown, and this path is
			// invoked unawaited from the signal handler - an escaping rejection would
			// surface as an unhandled rejection instead of an exit.
			console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.SHUTDOWN_FAILED,
				prefix ? ' ' + prefix.trim() : ''), err);
		} finally {
			clearTimeout(budget_timer); // determinism-allow: pairs with the shutdown budget above
			// The last line an operator sees, and the one that says whether anything
			// was lost. A clean stop and a stop that dropped requests look identical
			// from the outside otherwise, so the difference is stated rather than
			// left to be inferred from the absence of a warning above.
			const spent = (monotonicNow() - t_close).toFixed(0);
			if (drained && cleaned) {
				emitLifecycleEvent('runtime.shutdown.complete', 'Graceful shutdown completed.',
					{ threadId, durationMs: Number(spent) },
					() => console.log(`[svelte-adapter-ws] ${prefix}Shutdown complete in ${spent}ms.`));
			} else console.error(`[svelte-adapter-ws] ${prefix}Shutdown finished in ${spent}ms but was NOT clean (see the lines above).`);
			// A request still open is cut off by the exit, and its signal says so
			// first, also when a throw above skipped the drain that would have.
			abortInFlightRequests();
			reportFinalMetrics(handler);
			if (closeWorkerRelay !== null) closeWorkerRelay();
			else try { handler.closeRelayRingWriter?.(); } catch { /* best-effort teardown */ }
			exitAfterFlush(0);
		}
	}

	/**
	 * @param {string} signal
	 * @param {typeof import('./handler.js')} handler
	 */
	function dispatchShutdown(signal, handler) {
		// A throw out of the sequence's own machinery must still end the
		// process: an unhandled rejection here would leave a half-drained
		// server running with readiness already flipped.
		performShutdown(signal, handler).catch((err) => {
			console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.SHUTDOWN_FAILED), err);
			process.exit(1);
		});
	}

	if (isMainThread) {
		// Single-process mode. Signals are armed before the handler module
		// ever evaluates. A signal that arrives earlier is held until the module
		// exists; from then on it starts the shutdown at once, also while `start()`
		// runs: readiness leaves the rotation and the load-balancer delay begins.
		// The teardown waits for `init`, so that it meets a complete server, but
		// no longer than INIT_STOP_WAIT_MS. start() commits readiness only from its
		// starting state, so it cannot pull the instance back into rotation.
		/** @type {typeof import('./handler.js') | null} */
		let bootHandler = null;
		/** @type {(() => void) | null} */
		let abortInFlight = null;
		/** @type {(() => Promise<boolean>) | null} */
		let closeConnections = null;
		/**
		 * A second stop signal ends the process now: the requests still open
		 * have their signals aborted, and unfinished hooks and cleanup are
		 * left behind. The connections are closed first, which happens before
		 * the call returns: Windows resets a socket that is still open when the
		 * process ends, and the client loses an answer it has not read yet.
		 */
		const forceExit = () => {
			abortInFlight?.();
			void closeConnections?.();
			process.exit(1);
		};
		/** @param {typeof import('./handler.js')} handler */
		const stop = (handler) => {
			beginDrainAnnounced(handler);
			dispatchShutdown(/** @type {string} */ (latchedSignal), handler);
		};

		for (const signal of ['SIGINT', 'SIGTERM']) {
			process.on(signal, () => {
				if (latchedSignal !== null) { forceExit(); return; }
				latchedSignal = signal;
				sd_ready_withheld = true;
				if (bootHandler !== null) stop(bootHandler);
			});
		}

		const handler = await import('./handler.js');
		// The same instance the handler graph above loaded.
		({ abortInFlightRequests: abortInFlight, closeConnections } = await import('./handler/lifecycle.js'));
		bootHandler = handler;
		if (latchedSignal !== null) stop(handler);
		await handler.start(host, port);
		keepObjectsYoung();
		bootEnded();
		// An instance that took a signal mid-boot is already draining and about to
		// exit, so it never announces itself READY - telling the supervisor it came
		// up, one tick before it goes down, is how a rolling deploy convinces itself
		// the new instance is healthy.
		if (latchedSignal === null) sdReadyOnce();
	} else {
		// Worker thread startup: role decides whether this worker listens.
		// The handler graph is evaluated first (the boot-deadline watchdog on
		// the primary covers a wedge inside module evaluation), then the
		// message router registers BEFORE `await start()` so a worker still
		// running - or wedged in - its `init` hook still answers the
		// primary's liveness heartbeats. A healthy async init keeps its event
		// loop free and keeps acking, so the primary tells it apart from a
		// wedge and never boot-kills it. Until the graph is committed
		// (`booted`), only liveness, drain, terminate and the shutdown are actioned - relay
		// and other control traffic is buffered and replayed in arrival order
		// once boot completes, never dispatched into a half-built graph.
		const handler = await import('./handler.js');
		// The same instance the handler graph above loaded.
		const { abortInFlightRequests } = await import('./handler/lifecycle.js');
		/** @type {RingReader | null} */
		let relayReader = null;
		closeWorkerRelay = () => {
			const reader = relayReader;
			relayReader = null;
			try { reader?.close?.(); } catch { /* best-effort teardown */ }
			try { handler.closeRelayRingWriter?.(); } catch { /* best-effort teardown */ }
		};
		// A hard-tier fatal() ends this worker. A request still in flight is cut
		// off by that exit, and its signal says so first, as on every other way
		// out of a worker.
		const { setFatalSink } = await import('./utils/assertions.js');
		setFatalSink({
			exit: (code) => {
				reportFinalMetrics(handler);
				closeWorkerRelay();
				abortInFlightRequests();
				process.exit(code);
			}
		});
		// So does an uncaught exception, unless the application installed a
		// handler that keeps the worker alive. Read from the monitor, which
		// leaves node's own disposition standing: the thread dies and the
		// primary's worker 'error' event reports it.
		process.on('uncaughtExceptionMonitor', () => {
			if (process.listenerCount('uncaughtException') === 0) abortInFlightRequests();
		});
		const role = workerData?.role ?? 'io';
		let booted = false;
		/** @type {any[]} */
		const boot_backlog = [];

		/**
		 * Leave the ready rotation. Safe from the FIRST tick of this worker:
		 * it touches only the lifecycle state, which the handler graph
		 * imported above has already built - never a route, a socket or the
		 * relay.
		 */
		function applyDrain() {
			if (handler.beginDrain()) {
				emitLifecycleEvent('runtime.draining', 'Readiness is off while draining.',
					{ threadId },
					() => console.log(`[worker ${threadId}] Readiness now reports NOT ready (draining); still accepting.`));
			}
		}

		// Control messages that need the live handler graph. `drain` is
		// deliberately NOT one of them - it is handled ahead of this gate in
		// the message router.
		function dispatchControl(msg) {
			if (msg.type === 'shutdown') {
				dispatchShutdown('shutdown', handler);
			} else if (msg.type === 'tls-reload') {
				// Primary detected a renewed cert on disk and broadcast a
				// reload. Swap this worker's secure context in place
				// (fingerprint-gated; a torn read keeps the previous one).
				// No-op unless TLS + SSL_WATCH, so an opted-out worker
				// ignores it.
				handler.reloadTls();
			} else {
				receiveRelay(msg);
			}
		}

		const { trace } = handler;
		function receiveRelay(msg) {
			// A detached publish also clears the context inherited by the reader.
			if (trace.enabled || msg.traceContext || trace.current()) {
				trace.withContext(msg.traceContext, () => deliverRelay(msg));
			} else {
				deliverRelay(msg);
			}
		}

		function deliverRelay(msg) {
			if (msg.type === 'publish') {
				handler.relayPublish(msg.topic, msg.envelope, msg.compress, msg.seq, msg.capability, msg.event, msg.data, msg.origin, msg.ord, msg.birth, msg.generation, msg.epoch);
			} else if (msg.type === 'publish-batched') {
				handler.relayPublishBatched(msg.events, msg.compress);
			} else if (msg.type === 'publish-coalesced') {
				handler.relayPublishCoalesced(msg.topic, msg.event, msg.key, msg.json);
			}
		}
		parentPort.on('message', (msg) => {
			if (msg.type === 'drain') {
				// Applied NOW, never buffered, even mid-boot. Buffering it
				// would replay it after `start()` has already committed this
				// worker to `ready` - for an instance the primary put into
				// shutdown before it finished booting. Leaving the rotation is
				// exactly the kind of decision that must not wait for the boot
				// it is overtaking: a worker drained mid-boot never announces
				// itself ready at all (start() commits readiness only from the
				// starting state).
				applyDrain();
				return;
			}
			if (msg.type === 'metrics-collect') {
				// Answered NOW, never buffered. The mirror is module state that
				// exists before the handler graph finishes booting, so even a
				// still-booting worker can report (with nothing, which is the
				// truth); buffering would instead reply after the collection it
				// belongs to has already timed out. Reading the mirror touches no
				// app code and no registry, so this cannot run an app callback on
				// a worker that is still inside `init`.
				try {
					parentPort.postMessage({ type: 'metrics-report', id: msg.id, threadId, samples: handler.collectLocalMetrics() });
				} catch { /* primary gone; its own deadline answers the requester */ }
				return;
			}
			if (msg.type === 'metrics-result') {
				handler.resolveMetricsSnapshot(msg.id, msg.reports, msg.expected, msg.reporting);
				return;
			}
			const action = routeWorkerMessage(msg.type, booted);
			if (action === 'ack') {
				// Liveness ack - answered even mid-init (this handler is live
				// before `await start()`) so a slow-but-healthy boot is never
				// mistaken for a wedge. The primary advances its heartbeat
				// clock on any inbound message, so this doubles as the
				// boot-liveness signal.
				parentPort.postMessage({ type: 'heartbeat-ack' });
			} else if (action === 'terminate') {
				// Primary asked us to exit (steady-state or boot-deadline
				// timeout, spill quarantine, or shutdown timeout). Honored
				// during init too so a boot-deadline escalation lands cleanly;
				// a genuinely wedged loop cannot process it and the primary
				// terminates the thread as the fallback. A plain Node worker
				// holds no native socket handles, so a direct exit is clean.
				//
				// Ahead of the exit, which would drop them with a bare
				// disconnect: a request cut off here is cut off by the
				// shutdown, and its signal says so whichever timer - this
				// worker's budget or the primary's - ran out first.
				abortInFlightRequests();
				reportFinalMetrics(handler);
				closeWorkerRelay();
				process.exit(typeof msg.code === 'number' ? msg.code : 0);
			} else if (action === 'dispatch') {
				dispatchControl(msg);
			} else {
				// buffer: handler graph not committed yet - hold relay /
				// tls-reload until boot completes, then replay in arrival order.
				boot_backlog.push(msg);
			}
		});

		if (role === 'compute') {
			// Compute worker: fire the app's `init` hook (which receives
			// `workerData.app` - the shared memory seeded in primaryInit) but
			// never bind a listen socket, so a latency-critical tick pays no
			// connection-I/O jitter. `ready` is posted once init resolves.
			await handler.start(host, port, { listen: false });
		} else {
			// Reuseport io worker: bind the shared port directly; the kernel
			// distributes incoming connections via SO_REUSEPORT. `init` fires
			// once per worker; `ready` is posted only after the hook resolves
			// so the primary's worker-ready bookkeeping matches actual
			// readiness.
			await handler.start(host, port, { reusePort: true });
		}
		if (!handler.isDraining()) parentPort.postMessage({ type: 'ready', role });

		keepObjectsYoung();

		// Handler graph is live: drain any relay / control traffic that
		// arrived during init, in arrival order, then switch to live dispatch.
		booted = true;
		for (const msg of boot_backlog) dispatchControl(msg);
		boot_backlog.length = 0;
		bootEnded();

		// The sender-side frame ceiling is applied whether or not the rings
		// are enabled: `CLUSTER_RELAY_RING_KB=0` is a documented configuration
		// and its postMessage fan-out is no more able to absorb an arbitrarily
		// large frame than the ring is. Set BEFORE the ring block for that
		// reason. The refusal event carries sizes only - no topic names cross
		// into the log.
		if (typeof workerData?.relayMaxFrameBytes === 'number' && workerData.relayMaxFrameBytes > 0) {
			handler.setRelayFrameCeiling(workerData.relayMaxFrameBytes, (lane, _topic, bytes, limit) => {
				emitOperationalEvent({
					source: 'svelte-adapter-ws',
					component: 'runtime.cluster-relay',
					event: 'cluster-relay.frame-refused',
					severity: 'warn',
					dataClass: 'pseudonymous',
					message: 'A publish was too large for the cluster relay and was not sent to other workers.',
					attributes: { lane, bytes, limitBytes: limit }
				});
			});
		}
		// Shared-memory relay rings (when the primary enabled them): outbound
		// relays ride the up ring (handler/relay.js), and inbound frames -
		// forwarded verbatim by the primary from a sibling worker - decode
		// here into the exact dispatch the postMessage path performs. Started
		// after the graph is live; the postMessage path above stays as the
		// fallback / control lane.
		if (workerData?.relayRing) {
			// The up writer carries the SAME ceilings as the primary's down
			// writers: a stalled primary must not let every publishing worker
			// spill without bound in its own heap. The action differs from the
			// down direction - a worker cannot quarantine the primary, so it
			// reports and exits through the supervised path that already
			// replaces it.
			handler.setRelayRingWriter(new RingWriter(workerData.relayRing.up, {
				maxPendingBytes: workerData.relayRing.maxPendingBytes,
				maxPendingAgeMs: workerData.relayRing.maxPendingAgeMs,
				onOverflow: (event) => {
					emitOperationalEvent({
						source: 'svelte-adapter-ws',
						component: 'runtime.cluster-relay',
						event: 'cluster-relay.up-spill-overflow',
						severity: 'error',
						dataClass: 'pseudonymous',
						message: 'This worker could not hand its relay backlog to the primary within its spill ceiling and is exiting to be replaced.',
						attributes: { reason: event.reason, droppedBytes: event.droppedBytes, pendingAgeMs: event.pendingAgeMs }
					});
					process.exit(1);
				}
			}));
			relayReader = new RingReader(workerData.relayRing.down, (frame) => {
				const msg = decodeRelayFrame(frame);
				if (msg !== null) receiveRelay(msg);
			});
			relayReader.start();
		}
		// Both relay transports are ready once the optional ring reader has started.
		try { parentPort?.postMessage({ type: 'relay-attached' }); } catch { /* primary already gone */ }
		// From here on a frame this worker never sees is a frame it LOST, and a
		// stream whose first ordinal arrives above 1 is one this worker joined
		// mid-flight rather than a hole. Outside the ring branch on purpose: a
		// worker with no ring still receives relays over postMessage, and one
		// that never latched would read every stream as born after its attach
		// and report whole histories as lost. Latched LAST, so every frame
		// already taken from the boot backlog or sitting in a ring counts as a
		// stream joined mid-flight - which at worst under-reports, and
		// over-reporting is the failure that would restart a healthy worker.
		const { markRelayAttached } = handler;
		markRelayAttached();
	}
}
