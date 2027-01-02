import type { Adapter } from '@sveltejs/kit';
import type { Attribution } from './connection.js';
import type { TraceContext, TraceOperationOptions, TraceSpan } from './observability.js';
import type { upgradeResponse } from './upgrade-response.js';

export type { Attribution } from './connection.js';
export type { ExternalBusEgressOptions } from './egress.js';

type SocketPayload = string | ArrayBuffer | SharedArrayBuffer | ArrayBufferView;

/**
 * A live server-side WebSocket handle: the first argument every hook in
 * {@link WebSocketHandler} receives, and the `ws` argument the {@link Platform}
 * per-socket methods take.
 *
 * The transport here is the `ws` library over `node:http`, so this is the
 * adapter's own facade over a `ws` socket rather than a native handle. It
 * honors the family socket contract: `send` answers the tri-state result
 * (`0` enqueued behind backpressure, `1` sent clean, `2` dropped past
 * `maxBackpressure`), and the accessors throw once the socket has closed, so
 * code that reaps dead sockets by catching that throw behaves identically.
 */
export interface WebSocket<UserData> {
	/** Send one frame. Returns `0` enqueued, `1` sent clean, `2` shed past the ceiling. */
	send(message: SocketPayload, isBinary?: boolean, compress?: boolean): number;
	/** Drop the connection abruptly, without a close handshake. */
	close(): void;
	/** Close with a code and reason. */
	end(code?: number, message?: SocketPayload): void;
	/** Control frame, at most 125 bytes. Returns the same status as send. */
	ping(message?: SocketPayload): number;
	/** Start a message buffered up to maxBackpressure and sent as a unit at the last fragment. */
	sendFirstFragment(message: SocketPayload, isBinary?: boolean, compress?: boolean): number;
	sendFragment(message: SocketPayload, compress?: boolean): number;
	sendLastFragment(message: SocketPayload, compress?: boolean): number;
	subscribe(topic: string): boolean;
	unsubscribe(topic: SocketPayload): boolean;
	/** Fan a frame out to the topic's subscribers, this socket excluded. */
	publish(topic: string, message: SocketPayload, isBinary?: boolean, compress?: boolean): boolean;
	isSubscribed(topic: SocketPayload): boolean;
	getTopics(): string[];
	/** The object the `upgrade` hook returned; the same identity for the connection's life. */
	getUserData(): UserData;
	getBufferedAmount(): number;
	/** Raw address bytes: 4 for IPv4, 16 for IPv6. */
	getRemoteAddress(): ArrayBuffer;
	getRemoteAddressAsText(): ArrayBuffer;
	/** TCP peer port, or zero when no TCP peer exists. */
	getRemotePort(): number;
	/** Batch writes. Node's socket layer batches on its own, so this runs `fn` directly. */
	cork(fn: () => void): WebSocket<UserData>;
}

/**
 * The connection methods every adapter of the family has. Annotate shared hook
 * code with it to keep to them, or with `WebSocket` for all of this one.
 * See [Socket methods on every adapter](../docs/platform-contract.md#socket-methods-on-every-adapter).
 */
export type PortableWebSocket<UserData> = Pick<WebSocket<UserData>,
	| 'cork' | 'getUserData' | 'send' | 'publish' | 'subscribe' | 'unsubscribe'
	| 'isSubscribed' | 'getBufferedAmount' | 'end' | 'close'>;

/** Path-scoped Cache-Control rule for static assets. */
export interface StaticCacheControlRule {
	/** Absolute asset path; a trailing slash selects the directory tree. */
	pattern: string;
	cacheControl: string;
}

// Not exported: svelte-adapter-uws declares no `PressureThresholds` name, it inlines this
// shape on `WebSocketOptions.pressure`. A name only this package exposes is one
// an app cannot carry back, so it stays local and the option keeps its shape.
interface PressureThresholds {
	memoryHeapUsedRatio?: number | false;
	publishRatePerSec?: number | false;
	subscriberRatio?: number | false;
	sampleIntervalMs?: number;
	topicPublishRatePerSec?: number | false;
	/** Count each publish once. Use JSON UTF-16 code units when serialized,
	 * otherwise binary frame bytes including the shared topic id when known. */
	topicPublishBytesPerSec?: number | false;
	psiCpuSome?: number | false;
	psiMemoryFull?: number | false;
	psiIoFull?: number | false;
	cpuThrottledRatio?: number | false;
}

export interface MessageAdmissionOptions {
	perConnectionRate?: number;
	globalRate?: number;
	perConnectionBytesRate?: number;
	globalBytesRate?: number;
	rateWindowMs?: number;
	perConnectionConcurrent?: number;
	globalConcurrent?: number;
	maxQueue?: number;
}

/**
 * One scope's publish-egress ceilings, each per rotation window
 * (`EgressOptions.windowMs`). Every ceiling must be a non-negative safe
 * integer; `0` (or omitted) disables that ceiling deliberately, and a value
 * of any other shape refuses the build on every intake surface.
 *
 * Size a ceiling above the largest single publish it must admit. A batch frame
 * is admitted whole or refused whole (`platform.batch()` is a loop over
 * independent publishes, not one frame), and a publish heavier than the entire
 * window allowance (a 10-entry batch under `messages: 5`, or a topic whose
 * subscriber count exceeds `deliveries`) can never fit a window: it is
 * refused on every attempt, reported through the refusal counter and the
 * throttled operational event rather than silently.
 *
 * Ceilings are held per key in a ledger bounded per scope - 4096 keys unless
 * `EgressOptions.maxKeys` sizes it. Keys approaching the bound reclaim windows that have
 * already lapsed, a little at a time, so that the lapsed ones are gone before
 * the ledger is full; a ceiling is given up only when it is full anyway and
 * nothing in it has lapsed. So the bound is on the keys LIVE at once rather
 * than on every key the worker has published to, and a population that fits
 * inside the bound keeps every ceiling however close to the bound it sits.
 * Below it the ceilings apply to every key.
 *
 * Above it - more distinct topics (or tenants) live inside one window than the
 * bound - the ledger evicts, and an evicted key stops being held to its ceiling
 * for the rest of its window. The victim is the key that has spent least of its
 * allowance among a bounded sample (`EgressOptions.evictionSample`) rather than
 * the least-spent key overall, so a group of keys that became busy together can
 * lose some of its members even while quieter keys survive elsewhere. Every
 * eviction that costs enforcement increments
 * `egress_window_evicted_total{scope}`; sustained churn there means live key
 * cardinality has outgrown the ledger, and `maxKeys` is the lever sized for it.
 * A `tenant` ceiling stays the durable one for a high-cardinality topic space:
 * tenant ids have to outnumber the ledger before the tenant scope can be
 * affected at all.
 */
export interface EgressCeilings {
	/** Maximum logical publishes per window. `0` disables. */
	messages?: number;
	/**
	 * Maximum charged wire bytes per window (serialized frame bytes summed
	 * over recipients, pre-compression). `0` disables. This ceiling refuses
	 * once the window's charge has REACHED it - the publish that crosses it
	 * is delivered and the next is refused - because a publish's byte weight
	 * exists only after serialization, which must not precede admission.
	 */
	bytes?: number;
	/**
	 * Maximum deliveries per window (local recipients times messages, an
	 * excluded socket deducted). `0` disables. Refuses the publish that
	 * would cross it.
	 */
	deliveries?: number;
}

/**
 * The `websocket.egress` section: publish-egress accounting ceilings per
 * worker. See the `egress` option on {@link WebSocketOptions} for the charge
 * law, the refusal shape, and the tenant attribution contract.
 */
export interface EgressOptions {
	/**
	 * Accounting window in milliseconds. Rotated lazily per scope key - no
	 * timer. Must be a number `>= 100` (and below the 32-bit timer ceiling,
	 * the shared bound every interval option takes).
	 * @default 1000
	 */
	windowMs?: number;
	/**
	 * Keys each scope's usage ledger may hold at once (one ledger per scope
	 * per worker, plus the tenant-resolution memo). Must be a safe integer
	 * between `1024` and `2^24` (the largest bound a V8 Map can actually
	 * hold); the ledger rounds it UP to the next power of two, because V8
	 * sizes a Map's backing table to a power of two anyway - the rounded
	 * bound holds no fewer keys in the same memory the requested value would
	 * have taken. Memory is paid only for keys actually seated (~56 bytes per
	 * entry at steady churn), so an oversized cap on a small population costs
	 * nothing; size it to the keys LIVE inside one window when
	 * `egress_window_evicted_total{scope}` shows sustained churn. There is no
	 * disable value: an unbounded ledger would turn topic cardinality into
	 * unbounded memory.
	 * @default 4096
	 */
	maxKeys?: number;
	/**
	 * Entries an at-cap eviction inspects before taking the least-active one
	 * it saw (an expired window wins outright and ends the sample). Must be a
	 * safe integer `>= 1`. A deployment that raises `maxKeys` by an order of
	 * magnitude may widen it to match; the walk stays bounded at any width,
	 * because a pass wraps the ledger at most once per eviction.
	 * @default 8
	 */
	evictionSample?: number;
	/** Ceilings applied per topic, to attributed and unattributed publishes alike. */
	topic?: EgressCeilings;
	/**
	 * Ceilings applied per tenant, keyed by the tenant a publish is charged
	 * to (the game lane sender's `attribution` tenant id, or the handler
	 * module's `egressTenantOf(topic)` result). Unattributed publishes are
	 * not bounded here - they fall under `topic` only.
	 */
	tenant?: EgressCeilings;
}

/**
 * Commit outcome reported to `options.onCommit` on `publish()` and `publishWire()`.
 * No `onCommit` is waited for. An async one that rejects is logged as
 * `runtime.callback.rejected`; a synchronous throw reaches the caller.
 */
export interface PublishCommit {
	/** Whether the native cross-worker relay actually admitted this frame. */
	relayed: boolean;
	/** The sequence number stamped onto this publish, or `null` when unstamped. */
	seq: number | null;
	/**
	 * The JSON text of the data as it was published, for a bus that sends it on
	 * without serializing it again. Read it inside the callback. A `publishWire`
	 * that needed no JSON makes it on the first read, and throws when the data has
	 * no JSON form.
	 */
	readonly json: string;
}

/** Commit outcome reported to call-level `options.onCommit` on `batch()` and `publishBatched()`. */
export interface BatchPublishCommit {
	/** Zero-based index of the committed entry (for `publishBatched`, after `coalesceKey` dedup). */
	index: number;
	topic: string;
	event: string;
	data: unknown;
	/** Whether the native cross-worker relay actually admitted this entry. */
	relayed: boolean;
	/** The sequence number stamped onto this entry, or `null` when unstamped. */
	seq: number | null;
}

/** Commit outcome reported to `options.onCommit` on `relayCoalesced()`. */
export interface RelayCoalescedCommit {
	/** Whether the native cross-worker relay actually admitted this coalesced frame. */
	relayed: boolean;
}

export type MessageOverloadReason = 'rate_limit' | 'concurrency_limit' | 'queue_full';

/** Server response for an application message shed by `messageAdmission`. */
export interface MessageOverloadedFrame {
	type: 'message-overloaded';
	reason: MessageOverloadReason;
	scope: 'connection' | 'global';
	/** Present only for a rate-limit response. */
	retryAfterMs?: number;
}

interface WaitingRoomOptions {
	/** Holding-page route the adapter serves (default '/__waiting-room'). */
	path?: string;
	/** Poll endpoint the page hits (default '/__admit-check'). */
	admitCheckPath?: string;
	/** Base seconds for the jittered Retry-After (default derived from pollIntervalMs). */
	retryAfterSeconds?: number;
	/** Page poll cadence in ms (default 2000). */
	pollIntervalMs?: number;
	/** Application name shown above the capacity message and in the title. */
	appName?: string;
	/** Service-status link: relative, or http, https, mailto, tel. */
	statusUrl?: string;
	/** Help link: relative, or http, https, mailto, tel. */
	supportUrl?: string;
	/** Incident reference shown as escaped text. */
	incidentId?: string;
	/**
	 * Module path whose default (or named `renderWaitingRoom`) export renders
	 * the page per request from a safe request facade, returning a full HTML
	 * document plus BCP 47 `lang` and `dir`. A build-serializable module path,
	 * not a live function; mutually exclusive with `template`.
	 */
	renderer?: string;
	/**
	 * Full HTML document replacing the built-in page, validated at
	 * construction against the accessible-document contract. `{{queueDepth}}`,
	 * `{{estimatedSeconds}}`, `{{pollIntervalMs}}`, `{{retryAfterSeconds}}`,
	 * `{{admitCheckPath}}`, `{{appName}}`, `{{statusUrl}}`, `{{supportUrl}}`
	 * and `{{incidentId}}` substitute the live escaped values.
	 */
	template?: string;
}

interface UpgradeAdmissionOptions {
	/** Ceiling on upgrades in flight at once; crossed requests get 503. 0 or omitted disables. */
	maxConcurrent?: number;
	/** Ceiling on reserved upgrades plus live connections, held until close. 0 or omitted disables. */
	maxConnections?: number;
	/** Pending and live connections per address on each worker. Over the limit returns 429. Default 0 disables. */
	maxConnectionsPerIp?: number;
	/** Milliseconds to the first data message before a 1008 close. Default 0 disables for receive-only clients. */
	firstMessageTimeoutMs?: number;
	/** Ceiling on handshakes completed per event-loop tick; the overflow defers. 0 or omitted disables. */
	perTickBudget?: number;
	/** Ceiling on callbacks waiting behind perTickBudget (default 1024 while pacing is on). */
	maxDeferred?: number;
	/** Reserve a fraction of maxConcurrent for the deprioritised cursor-only upgrade lane. */
	cursorLane?: { fraction?: number };
	/**
	 * Content-negotiated refusal at capacity, on by default whenever a ceiling
	 * is set: a browser navigation gets a self-polling holding page, every
	 * other client keeps the 503 with a jittered Retry-After. `false` drops the
	 * polling page; an HTML navigation then gets a minimal accessible 503.
	 */
	waitingRoom?: false | WaitingRoomOptions;
}

export interface WebSocketOptions {
	/** Module path of the WebSocket handler (default: auto-discovered src/hooks.ws.{js,ts,mjs}). */
	handler?: string;
	/** WebSocket route (default '/ws'). */
	path?: string;
	/** Authenticate preflight route (default '/__ws/auth'). */
	authPath?: string;

	/**
	 * Open the WebSocket while the browser reads the HTML, when the page asked
	 * for the connection during server rendering. Set `false` when the client
	 * connects with options the server cannot see, for example a `url` set in
	 * `src/hooks.client.js`: it would close the early socket unused.
	 *
	 * Off by itself when the handler exports `authenticate` or
	 * `upgradeAdmission.firstMessageTimeoutMs` is set.
	 *
	 * @default true
	 */
	earlyConnection?: boolean;

	/**
	 * Prefix for the reserved admin / observability route. When your WebSocket
	 * handler exports an `admin(request)` function (svelte-realtime's auth-gated
	 * introspection handler is the canonical one), the adapter auto-mounts it at
	 * `<adminPath>/*`, matched before the SSR catch-all so it never hits page
	 * routing. The handler is mount-prefix agnostic, so relocating it is a
	 * one-place change here.
	 *
	 * Set `false` to disable the auto-mount entirely - for apps that mount the
	 * `admin` handler themselves (e.g. a SvelteKit `+server.js` route with their
	 * own middleware) and do not want a second, adapter-owned mount point. No
	 * effect unless the handler exports `admin`.
	 *
	 * Must be an absolute path (starting with `/`) that differs from `path` and
	 * `authPath`.
	 * @default '/__realtime'
	 */
	adminPath?: string | false;
	/**
	 * Silence the boot warning that the auto-mounted admin route carries no
	 * adapter-level authentication.
	 *
	 * The adapter mounts `admin` without gating it - whether requests are
	 * authenticated is entirely up to the handler, and the adapter cannot
	 * inspect that - so it warns once at startup. Set this to `true` after
	 * confirming the handler validates a session cookie, bearer token or
	 * equivalent, so the line stops appearing in logs an operator has already
	 * acted on. It changes nothing about routing or authorization.
	 *
	 * @default false
	 */
	adminAuthAcknowledged?: boolean;
	/**
	 * Prometheus-style registry for admission and posture observability.
	 * Without a configured registry, the first read of `platform.metrics`
	 * or call to `platform.metricsSnapshot()` creates the built-in registry.
	 * The adapter registers and emits the following instruments.
	 *
	 * - `http_requests_total{method,outcome}` - completed HTTP requests
	 *   (counter), with a bounded verb and success/client-error/server-error/
	 *   aborted outcome.
	 * - `http_request_duration_seconds{method,outcome}` - time until an answer
	 *   is ready and handed to the socket, for a streamed one until its last
	 *   piece is out (histogram with explicit fractional-second buckets).
	 * - `upgrade_admitted_total` - upgrades accepted (counter).
	 * - `upgrade_rejected_total{reason}` - upgrades rejected before open
	 *   (counter). Reasons, roughly in the order the upgrade path can reach
	 *   them. `ambiguous_framing` comes first of all when the handshake's own
	 *   `Transfer-Encoding` names anything but chunked: a request whose end
	 *   this server and the one in front of it read differently is refused
	 *   before capacity is consulted, and the connection is closed with it.
	 *   Then `siege`, `over_capacity`, `cursor_lane`, `connection_capacity`,
	 *   and then one step that answers either `duplicate_header` - a repeated
	 *   `Host`, `Origin`, `Authorization`, `Proxy-Authorization` or
	 *   `Content-Type`, which cannot be given one reading - or
	 *   `ambiguous_framing` again, for a framing header sent empty or sent
	 *   twice, which only the whole header set shows. Then
	 *   `malformed_handshake`, which is decided before any capacity reason:
	 *   400 without exactly one Upgrade line naming `websocket` (any letter
	 *   case), a Connection that lists `upgrade`, exactly one key that is the
	 *   base64 of 16 octets, or with a repeated version line or a query
	 *   outside visible ASCII or carrying a `#`; 426 with
	 *   `Sec-WebSocket-Version: 13` for any version but 13. Then `bad_origin`,
	 *   `ip_rate_limit`, `deferred_overflow`, `auth_timeout`, `auth_rejected`,
	 *   `hook_error`. One more reason, `auth_rate_limit`, is emitted on the `connect({ auth: true })`
	 *   preflight POST rather than on an upgrade - it shares this counter
	 *   because it refuses the same client at the door in front of the
	 *   handshake. That preflight also refuses a repeated framing header
	 *   with a `400`, and THAT rejection is not counted on any series, so a
	 *   dashboard built on this counter sees duplicate-header refusals from
	 *   the upgrade path only.
	 * - `upgrade_duration_seconds{outcome}` - admit/reject/abort/error decision
	 *   duration (histogram with explicit seconds-valued buckets).
	 * - `upgrade_inflight` - live upgrades between admission and open (gauge).
	 * - `upgrade_max_concurrent`, `upgrade_per_tick_budget` - configured
	 *   per-worker limits (gauges, zero disables the corresponding limit).
	 * - `upgrade_admission_saturated` - 1 after an over_capacity refusal
	 *   until a concurrent handshake slot opens, otherwise 0 (gauge).
	 * - `upgrade_admission_recoveries_total` - one increment when that
	 *   worker regains a slot, regardless of how many upgrades it refused.
	 * - `upgrade_deferred_depth` - callbacks retained by the bounded pacing
	 *   queue (gauge).
	 * - `upgrade_deferred_oldest_age_seconds` - live age of the oldest retained
	 *   callback (gauge).
	 * - `upgrade_deferred_rejected_total` - callbacks shed because that finite
	 *   queue was full (counter).
	 * - `ws_connection_headroom` - remaining reserved-or-live connection
	 *   permits (gauge). Registered only when `maxConnections` is enabled
	 *   and updated on each permit acquire/release.
	 * - `waiting_room_queue_depth` - recent waiting-room poll requests, including repeats
	 *   (gauge, sampled; `0` when the room is off).
	 * - `protection_posture_state` - `0` normal / `1` elevated / `2` siege
	 *   (gauge, sampled).
	 * - `protection_posture_transitions_total{from,to}` - posture level
	 *   changes (counter).
	 * - `framework_assertion_violations_total{category,severity}` - framework
	 *   invariant violations, mirroring the queryable `platform.assertions`
	 *   Map. `severity` is `soft` (a recoverable `assert`) or `fatal` (a
	 *   hard-tier termination). Category cardinality is bounded by the
	 *   source-declared categories (counter).
	 * - `upgrade_rate_map_evicted_total{door}` - rate-limit entries evicted at
	 *   the map cap; `door` is `upgrade` or `auth` (counter).
	 * - `ws_connections` - live WebSocket connections on this worker (gauge,
	 *   sampled).
	 * - `ws_connection_duration_seconds{outcome}` - clean/abnormal connection
	 *   lifetime (histogram).
	 * - `ws_messages_total{kind,outcome}` - completed inbound text/binary
	 *   messages by success/error outcome (counter).
	 * - `ws_message_admission_rejected_total{reason,scope}` - application
	 *   messages shed by the established-message rate/concurrency/queue gate.
	 * - `ws_message_duration_seconds{kind,outcome}` - awaited inbound handler
	 *   duration (histogram with explicit fractional-second buckets).
	 * - `ws_subscriptions` - live topic subscriptions across this worker's
	 *   connections (gauge, sampled). Divide by `ws_connections` for the
	 *   subscriber ratio; the two are exported separately because averaging
	 *   per-worker ratios is not the cluster ratio.
	 * - `ws_publishes_total` - publish calls on this worker (counter). Counts
	 *   publishes, never per-recipient deliveries: one publish is one
	 *   logical event however many subscribers it reaches.
	 * - `ws_publish_outcomes_total{outcome}` - the fan-outs one publish call
	 *   hands to the transport, classified as delivered/no-subscribers
	 *   (counter), with no recipient walk. A publish that excludes a socket is
	 *   delivered by a per-socket walk instead, so it is counted by
	 *   `ws_publishes_total` and is absent here: the two do not sum. In the
	 *   other direction, a publish that splits its topic into cohorts - what a
	 *   `shared: true` codec's publish does - makes one fan-out per cohort it
	 *   publishes to, and contributes one outcome for each. So an outcome
	 *   answers for one FAN-OUT, not for the publish: a `no_subscribers` on a
	 *   cohort-split topic is one empty cohort, and says nothing by itself
	 *   about whether the other fan-out delivered. `ws_publishes_total` is the
	 *   count of logical publishes.
	 * - `ws_backpressure_max_bytes` - worst per-connection outbound buffered
	 *   bytes over the sampled connection set (gauge, sampled; `0` when healthy).
	 * - `ws_backpressure_connections` - sampled connections holding a
	 *   backpressured outbound queue (gauge, sampled; `0` when healthy).
	 * - `ws_dropped_frames_total` - exact outbound frames the send lane shed at the
	 *   configured backpressure limit (counter).
	 * - `ws_dropped_bytes_total` - exact payload bytes in those shed frames
	 *   (counter, bytes).
	 * - `egress_refused_total{scope}` - local `websocket.egress` refusals
	 *   (counter). No local delivery or worker relay. A Redis bus can still
	 *   relay the publish. `scope` is `topic` or `tenant`.
	 * - `egress_window_evicted_total{scope}` - live usage windows dropped at
	 *   the egress ledger's key cap (counter). Each one stops enforcing that
	 *   key's ceiling for the rest of its window, and the symptom is FEWER
	 *   refusals, so a non-zero rate here is what distinguishes a budget that
	 *   has run out of ledger room from traffic that simply fits.
	 * - `pressure_saturation` - worker saturation, `0` healthy to `1` at the
	 *   configured thresholds (gauge, sampled).
	 * - `pressure_reason` - the live pressure reason as a severity-ordered
	 *   code: `0` none, `1` subscribers, `2` publish rate, `3` psi, `4` cpu
	 *   quota, `5` capacity, `6` memory (gauge, sampled).
	 * - `pressure_reason_transitions_total{from,to}` - pressure reason changes,
	 *   including incident entry and recovery (counter). Both labels use the
	 *   bounded reason vocabulary, so brief incidents remain visible without
	 *   introducing unbounded cardinality.
	 * - `pressure_sample_timestamp_seconds` - unix time of the most recent
	 *   completed pressure sample (gauge). The sampling timer is `unref`'d; if
	 *   it stops, every sampled gauge above keeps serving its last value while
	 *   the target still reads up. Alert on this timestamp's age.
	 * - `resident_memory_bytes` - process RSS (gauge, sampled). Worker threads
	 *   share one address space, so every worker reports the same value.
	 * - `heap_used_ratio` - used fraction of the nearest memory wall: heap
	 *   against the V8 `heap_size_limit`, resident set against the cgroup
	 *   memory limit, worst-of (gauge, sampled). The heap arm is
	 *   per-isolate, so each worker has its own. Above 0.7 the send gate grants
	 *   flow-controlled connections smaller windows, half-size at the default
	 *   0.85 MEMORY threshold.
	 * - `psi_cpu_some_avg10`, `psi_memory_full_avg10`, `psi_io_full_avg10` -
	 *   kernel pressure-stall readings (gauges, sampled). Registered only when
	 *   the startup probe finds PSI; a later transient read failure writes `NaN`
	 *   instead of serving a stale reading beside a fresh sample timestamp.
	 * - `cpu_throttled_ratio` - fraction of the sampled window the cgroup CPU
	 *   quota held the process suspended (gauge, sampled). Same startup-probe and
	 *   transient-`NaN` semantics as the PSI gauges.
	 * - `open_fds` / `fd_soft_limit` - open descriptors and the soft limit
	 *   (gauges, sampled every ~5 pressure intervals). Registered only where
	 *   the source exists (Linux, macOS). Whole-process values: every worker
	 *   reports the same number.
	 * - `state_divergence_total{role}` - cross-worker state-hash divergence
	 *   detections; `role` is `majority` or `minority` (counter). Structure-only
	 *   hash, so no topic strings and no client identity.
	 * - `relay_gap_frames_total` - relayed frames proven lost to this worker
	 *   (counter). Counts frames, not incidents; a lower bound.
	 * - `relay_spill_quarantines_total{reason}` - lagging relay peers quarantined
	 *   at the finite pending-byte or pending-age ceiling (`bytes` or `age`).
	 * - `relay_spill_dropped_bytes_total` - pending relay bytes discarded at
	 *   quarantine (counter).
	 * - `relay_spill_pending_age_seconds` - worst oldest-pending age observed by
	 *   the reporting worker at quarantine (gauge). Measured from the peer's
	 *   last drain progress, so it reads "stopped draining", not "behind".
	 * - `relay_frame_refused_total{lane}` - publishes refused by the sender-side
	 *   relay frame ceiling or the fixed 65535-byte UTF-8 name limit (counter).
	 *   `publish` and `batched` retain local delivery; `coalesced` performs no
	 *   local delivery and refused values reach no sibling workers. `lane` is
	 *   `publish`, `batched`, or `coalesced`.
	 * - `relay_frame_oversized_total` - relay frames the primary refused to
	 *   reassemble at the reader ceiling, attributed once to a surviving
	 *   worker's registry (counter).
	 * - `framework_resource_growth_suspected_total{resource}` - sustained-growth
	 *   suspicions from the optional resource-growth auditor (counter).
	 *   Registered only when `resourceGrowthAuditIntervalMs` is set.
	 * - `smooth_commands_evicted_total{queue}` - queued commands evicted at
	 *   `queueCap` by the optional smooth authority (counter). `queue` is
	 *   `client` or `server`. Registered only when a smooth authority receives a
	 *   `metrics` registry.
	 *
	 * Every metric declares how it combines across worker threads. That law is
	 * executed, not merely documented: `platform.metricsSnapshot()` merges the
	 * cluster with it. See the README metrics table for the per-metric column.
	 *
	 * With metrics enabled, transport completion wrappers read a monotonic
	 * timer and emit bounded-label counters/histograms; gauges ride the existing
	 * pressure sampler. Until a registry is active the original handlers are
	 * registered unchanged and the publish sites make only a null-hook check:
	 * no timer, label, request closure, WeakMap entry, or recipient walk. A registry built with
	 * `createMetrics({ prefix: 'app_' })` prefixes its own `serialize()` output;
	 * `platform.metricsSnapshot()` deliberately stays on canonical, unprefixed
	 * manifest names so its merge law is independent of registry rendering.
	 * No client identity (IP, session) ever appears in a label.
	 *
	 * The two counters record server decisions, not client behaviour: a
	 * client that disconnects mid-upgrade is counted in neither, so their
	 * sum can read below a load balancer's attempt count under flappy
	 * clients. Instrument failures are contained - a registry that throws
	 * on emit logs once and is silenced, never disturbing the upgrade path
	 * or the sampler - while a registry that throws during instrument
	 * creation fails at startup, loudly.
	 *
	 * This is a **module path** (like `handler`), not a live object: adapter
	 * options are serialized into the build, so a registry constructed in
	 * `svelte.config.js` could never reach the production runtime. Point it at a
	 * module whose default export (or a named `metrics` / `registry` export) is
	 * the registry; the adapter populates it and exposes it on
	 * `platform.metrics`.
	 *
	 * **One instance, with the Vite plugin - or attach at runtime.** With the
	 * adapter's Vite plugin in `vite.config.js` (`import uws from 'svelte-adapter-ws/vite'` - the
	 * standard setup, it also provides dev WebSockets), the registry is bundled
	 * into the app's own server graph and deduplicated with every route that
	 * imports it, so `platform.metrics` and a direct
	 * `import { metrics } from '$lib/server/metrics.js'` read the SAME
	 * instance and either read point works. Without the plugin the adapter
	 * falls back to a standalone bundle, which instantiates the module a
	 * second time: adapter counters then land on a copy that only
	 * `platform.metrics` can reach, a direct app-graph import reads the other,
	 * empty copy, and any module-level side effect runs twice per process. The
	 * build warns when it takes that fallback. To avoid bundling a separate
	 * metrics entry altogether (for example when the metrics module carries
	 * boot-time side effects or must stay strictly inside the app's server
	 * graph), leave `metrics` unset here and call `platform.setMetrics(registry)`
	 * inside your `init({ platform })` hook instead.
	 *
	 * @example
	 * ```js
	 * // src/lib/server/metrics.js
	 * import { createMetrics } from 'svelte-adapter-uws-extensions/prometheus';
	 * export const metrics = createMetrics();
	 *
	 * // svelte.config.js
	 * adapter({
	 *   websocket: {
	 *     upgradeAdmission: { maxConcurrent: 1000, maxConnections: 50000 },
	 *     protection: 'auto',
	 *     metrics: './src/lib/server/metrics.js'
	 *   }
	 * });
	 *
	 * // src/routes/metrics/+server.js
	 * export const GET = ({ platform }) =>
	 *   new Response(platform.metrics.serialize(), {
	 *     headers: { 'content-type': 'text/plain; version=0.0.4' }
	 *   });
	 * ```
	 */
	metrics?: string;
	/** Max inbound frame bytes (default 1 MiB). */
	maxPayloadLength?: number;
	/** Idle reap timeout in seconds; 0 disables (default 120). */
	idleTimeout?: number;
	/** Outbound queue ceiling in bytes past which frames shed (default 1 MiB). */
	maxBackpressure?: number;
	/** Terminate a consumer pinned over the ceiling instead of shedding (default false). */
	closeOnBackpressureLimit?: boolean;
	/**
	 * Maximum milliseconds allowed to flush queued writes and complete a
	 * WebSocket close handshake before the transport is terminated.
	 * A positive integer no greater than 2,147,483,647.
	 * @default 5000
	 */
	closeDrainTimeoutMs?: number;
	/** Keep idle peers alive with pings (default true). */
	sendPingsAutomatically?: boolean;
	/**
	 * Enable per-message deflate compression. Pass `true` to compress, or a uWS
	 * compression constant so a config written for the family carries over
	 * unchanged: a non-zero constant reads as on, `uWS.DISABLED` (`0`) as off.
	 * Both directions negotiate no context takeover. After each complete
	 * message, the server closes the stream or returns it reset to a
	 * bounded pool shared by the worker. Text messages below 256 UTF-8 bytes
	 * and binary messages below 512 bytes always go out uncompressed.
	 *
	 * Compression is applied per frame, not blanket: text frames (`publish` /
	 * `send`) compress by default, binary codec frames (`publishWire` /
	 * `sendWire`) are opt-in, the cursor plugin stays uncompressed (its 60 Hz
	 * hot path), and the presence plugin opts in (low-frequency). Pass
	 * `{ compress: false }` to `publish` / `send` for a high-frequency,
	 * high-fan-out text topic: permessage-deflate CPU scales per subscriber, so
	 * compressing a hot broadcast to many subscribers is expensive.
	 *
	 * @default false
	 */
	compression?: boolean | number;
	/** Origin policy: 'same-origin' (default), '*', or an explicit list. */
	allowedOrigins?: 'same-origin' | '*' | string[];
	/** Seconds the upgrade admission hook may run before 504 (default 10). */
	upgradeTimeout?: number;
	/** Upgrades admitted per IP per window; 0 disables (default 10). One refused for its `Origin` does not count. */
	upgradeRateLimit?: number;
	/** Upgrade limiter window in seconds (default 10). */
	upgradeRateLimitWindow?: number;
	/** Authenticate-door requests per IP per window; 0 disables (default 30). */
	authPathRateLimit?: number;
	authPathRateLimitWindow?: number;
	upgradeAdmission?: UpgradeAdmissionOptions;
	messageAdmission?: MessageAdmissionOptions;
	/**
	 * Keys the per-topic seq registry may hold at once. Past the cap an insert
	 * evicts the least recently published unprotected topic and carries its
	 * high-water number forward, so a re-published topic always resumes above
	 * what any forgotten topic reached: a counter may skip numbers, it never
	 * repeats one. No epoch changes and no client is asked to rehydrate. When
	 * every candidate is protected the insert is admitted over the cap and the
	 * cardinality warning fires instead.
	 *
	 * A registry that rises above the cap holds that level rather than draining
	 * back to it: eviction stops further growth, it does not compact. Set `0`
	 * to disable the bound entirely. Topics published with `seq: false` never
	 * enter these registries, and a topic whose sequence comes from an external
	 * authority (a numeric `seq`) is that authority's to keep continuous.
	 *
	 * Applies to the production runtime and `createTestServer`. `vite dev`
	 * stamps per-topic sequences only on the `game` lane, so its registry is
	 * bounded by the rooms in one dev session and needs no ceiling.
	 * @default 1000000 (the cardinality warning threshold)
	 */
	maxTopicSeqEntries?: number;
	/**
	 * Publish-egress accounting ceilings - the outbound half of a tenant
	 * budget, enforced per worker at every publish-family fan-out (`publish`,
	 * `publishWire`, `publishWireBatch`, `publishBatched`, `publishGame`,
	 * `sendTo`). Every logical publish is charged as serialized wire bytes
	 * times local recipients; the optional ceilings refuse a publish BEFORE
	 * anything happens - no sequence is stamped, no frame is built, nothing
	 * reaches the transport or the cross-worker relay - so subscribers never
	 * see a sequence gap from a refusal. The caller receives the refusal shape
	 * (`false`, a zero count, or `{ seq: null, delivered: 0 }` on the game
	 * lane).
	 *
	 * Frames received over the cross-worker relay are never charged and never
	 * refused: the origin worker charged its own local recipients, and each
	 * instance owns only its own egress.
	 *
	 * The `tenant` ceilings key on the tenant a publish is charged to: the
	 * SENDER's frozen attribution (`attribution` export) on the client-relay
	 * game lane, and the handler module's `egressTenantOf(topic)` export for
	 * server-side publishes. An unattributed publish is bounded by the `topic`
	 * ceilings only. `tenantOf` cannot be configured here - a function does not
	 * survive the build's option serialization, so a `tenantOf` key in this
	 * section refuses the build and points to the handler export.
	 *
	 * Enforcement semantics, identical on production, `createTestServer`, and
	 * the dev plugin: the `messages` and `deliveries` ceilings refuse the
	 * publish that would cross them; the `bytes` ceiling refuses once the
	 * window's charged bytes have reached it, so the crossing publish is
	 * delivered and the next is refused. A batching primitive that builds one
	 * wire frame - `publishBatched`, `publishWireBatch` - is atomic: it is
	 * admitted against the pooled weight of every topic it spans and every
	 * tenant that owns them, then delivered whole or refused whole.
	 * `platform.batch()` is not one of them; it loops independent publishes, so
	 * a ceiling can admit part of a `batch()` call. Refusals are visible as
	 * `egress_refused_total{scope}` on a configured metrics registry, in
	 * `platform.pressure.egress`, and as a throttled
	 * `ADAPTER-ERR-EGRESS-REFUSED` operational event - `publishBatched` returns
	 * nothing, so those signals are its only refusal report.
	 *
	 * The charged `bytes` are the encoded UTF-8 length while a `bytes` ceiling
	 * is armed, and the character length otherwise: measuring the encoding
	 * walks the envelope, so a server that configured no budget - or one that
	 * counts messages rather than bytes - does not pay for a number nothing
	 * decides on. The two agree for ASCII.
	 */
	egress?: EgressOptions;
	pressure?: PressureThresholds;
	/**
	 * Graduated protection posture over the live `platform.pressure` signal,
	 * governing only the admission of NEW upgrades - existing connections are
	 * never affected at any level.
	 *
	 * - `'normal'` (default): today's behaviour. The posture machine is inert
	 *   and adds no work to the hot path.
	 * - `'auto'`: the adapter escalates under sustained pressure and relaxes on
	 *   recovery (escalate fast, relax slow). `normal -> elevated` on sustained
	 *   `pressure.active`; `elevated -> siege` when over-capacity upgrade
	 *   rejects run at twice the gate's admit rate. Siege steps down to
	 *   `elevated` after ten consecutive samples with a rolling
	 *   admission-capacity rejection rate below that threshold, whatever
	 *   `platform.pressure` reports. `elevated -> normal` takes ten samples
	 *   with no base pressure and no such rejection.
	 *   Refusals made solely by siege contribute only to the `siege` refusal
	 *   metric without counting as fresh admission-capacity rejects, so under a
	 *   continuing upgrade flood, `'auto'` probes `elevated` after each
	 *   recovery dwell (where configured admission ceilings still enforce
	 *   bounds) and re-escalates to `siege` if the flood continues.
	 * - `'elevated'` / `'siege'`: pin a level for incident response or testing.
	 *
	 * At `'elevated'` every refusal widens its `Retry-After` jitter. At
	 * `'siege'` new upgrades are refused at static-serve cost and
	 * `/__admit-check` always reports busy. Only the `siege` step needs a
	 * ceiling: escalating to it compares the over-capacity reject rate against
	 * the gate's admit rate, so without `upgradeAdmission.maxConcurrent` or
	 * `upgradeAdmission.maxConnections` there is no rate to compare and
	 * `'auto'` stops at `elevated` - which it still reaches on sustained
	 * pressure alone.
	 */
	protection?: 'normal' | 'elevated' | 'siege' | 'auto';
	/**
	 * Posture push-export (opt-in): listen on a local stream socket (a unix
	 * domain socket path, or a `\\.\pipe\...` named pipe on Windows) and push
	 * the live protection posture as newline-delimited JSON -
	 * `{"v":1,"posture":"elevated","reason":"PSI","value":0.83,"psi":{...},"cpuThrottle":{...}}` -
	 * to every connected consumer: once on connect, once on every posture or
	 * reason transition, and once per 1 Hz pressure sample (the steady cadence
	 * doubles as a liveness signal - silence means the adapter is gone). Built
	 * for an external edge-defense daemon or watchdog that wants the app's
	 * load state without speaking its protocol. Local-only and payload-free.
	 *
	 * With CLUSTER_WORKERS set the line describes the DEPLOYMENT: one socket
	 * cannot have several owners, so each worker reports inward and the primary
	 * serves the highest posture any worker is in, carrying that worker's own
	 * `reason` and pressure numbers, plus a `workers` count of the threads it
	 * summarizes. A worker that exits is dropped rather than remembered. A
	 * single-process deployment is unchanged and carries no `workers` field.
	 *
	 * @example
	 * ```js
	 * adapter({ websocket: { postureExport: '/run/app/posture.sock' } });
	 * ```
	 */
	postureExport?: string | { path: string } | false;
	/**
	 * Interval in milliseconds for the per-worker consistency auditor - a
	 * background check that runs the shared invariant predicates against a
	 * bounded, structure-only snapshot of the worker's live connections on a
	 * slow, jittered, unref'd timer.
	 *
	 * It runs OFF the hot path: publish, send, subscribe, and close pay nothing;
	 * the only cost is reading state the worker already maintains, on a timer
	 * that never holds the event loop open. The snapshot is bounded - a fixed
	 * slice of connections per tick, walked round-robin - so a worker with a
	 * million connections audits a constant amount of work each tick regardless
	 * of population, and the snapshot carries no payloads, no topic strings, and
	 * no client identity beyond the per-connection session id used as a log
	 * label.
	 *
	 * A detected violation logs a package-attributed `[lantean/diagnostic ...]` line and
	 * increments the queryable `platform.assertions` counter (the soft tier) - it
	 * never terminates the worker. The single exception is a subscription slot
	 * that has become a non-`Set` (heap or dispatch corruption that cannot heal):
	 * if it persists across two consecutive audits, it escalates to a deferred
	 * worker restart (exit code 78). A healthy or transient state is never killed.
	 *
	 * On by default at `5000` (5s). Set to `0` to disable entirely - no timer is
	 * scheduled and the path costs nothing. It runs in single-process AND
	 * clustered deployments alike (it is a per-worker net, not a cross-worker
	 * comparison).
	 *
	 * @default 5000
	 */
	consistencyAuditIntervalMs?: number;
	/**
	 * Interval in milliseconds for the optional per-worker resource-growth
	 * auditor - a background trend detector that samples the SIZE of the live
	 * bookkeeping collections (connections, topic index, caches) on a slow,
	 * jittered, unref'd timer and flags a series that climbs monotonically, the
	 * signature of a close / unsubscribe / eviction path that stopped shedding.
	 * It reads only Map/Set sizes, never a monotonic-by-design counter.
	 *
	 * OBSERVE-ONLY: a suspected trend logs at most one throttled warning per
	 * worker; it NEVER asserts, throws, or terminates. Distinct from
	 * `consistencyAuditIntervalMs`, which checks point-in-time invariants rather
	 * than a time-series trend.
	 *
	 * Off by default (`0` - no timer is scheduled and the path costs nothing),
	 * because a trend signal is probabilistic; the always-on structural guard is
	 * the deterministic simulator (`svelte-adapter-ws/sim`), not production.
	 * `30000` (30s) is a sensible enabled value.
	 *
	 * @default 0 (disabled)
	 */
	resourceGrowthAuditIntervalMs?: number;
	/** Allow wire-level subscribes to '__'-prefixed system topics (default false). */
	allowSystemTopicSubscribe?: boolean;
	/**
	 * Require wire-subscribe authorization. When `true`, a client-initiated `subscribe`
	 * / `subscribe-batch` frame is honored only for a topic the server already
	 * authorized for that connection via `platform.subscribe` (recorded in its
	 * subscription set), unless the app exports its own `subscribe` /
	 * `subscribeBatch` hook - in which case that hook decides every topic.
	 * Set `'strict'` for a hybrid framework/app: every topic must already have
	 * a server grant AND the application hook must allow it. This preserves the
	 * legacy `true` contract while preventing a permissive hybrid hook from
	 * bypassing a framework's tenant or room grant.
	 *
	 * This closes the bypass where a client names a topic it was never granted
	 * (a private room, another tenant's channel) and receives its fan-out,
	 * because the server-side guard ran only on the server-initiated subscribe,
	 * not the client's wire frame. Server-side `platform.subscribe` is the
	 * trusted grant-establishing path and is never gated by this.
	 * `platform.checkSubscribe(ws, topic, { requireGrant: true })` - the gate
	 * `presence.sync` and `cursor.snapshot` run - requires confirmed base-topic membership
	 * whenever wire authorization is armed or the app exports an authorization hook. A held topic must pass the
	 * hook chain, so those snapshot lanes cannot bypass tenant isolation
	 * either. (`presence.join` is invoked by the app from its own already
	 * gated subscribe path and is not covered by this.) A framework whose subscriptions
	 * are all server-initiated (svelte-realtime) arms this automatically via
	 * `platform.authorizeWireSubscribe()`; direct adapter apps set it here.
	 * The Vite dev server reads it from here unless `uws()` sets its own.
	 *
	 * By default an `upgrade` hook without an application `subscribe` or
	 * `subscribeBatch` hook requires server grants. Plugin side effects do
	 * not count as authorization. Set `false` to allow public topics.
	 * Without any of these hooks or an explicit policy, topics are public
	 * and the server warns once at startup.
	 */
	authorizeWireSubscribe?: boolean | 'strict';
	/** Allow non-ASCII wire topic names (default false). */
	allowNonAsciiTopics?: boolean;
	/**
	 * Require CSRF signals on the authenticate door (default true).
	 *
	 * Set `false` to accept native (non-browser) clients that send neither.
	 * A request that names an `Origin` still has to pass `allowedOrigins`, and
	 * `Sec-Fetch-Site: cross-site` without an `Origin` is refused. List the
	 * origin of a webview or of a page on another site that uses the endpoint.
	 */
	authPathRequireOrigin?: boolean;
	/** Compress credentialed SSR responses despite BREACH exposure (default false). */
	compressCredentialedResponses?: boolean;
	/** Run 'same-origin' without a host pin (audited apps only; default false). */
	unsafeSameOriginWithoutHostPin?: boolean;
	/**
	 * Module path whose default (or named `primaryInit`) export runs ONCE in
	 * the cluster primary before any worker spawns; its return value is
	 * replayed as `workerData.app` to every worker and respawn
	 * (SharedArrayBuffers ride by reference). Only consulted when
	 * CLUSTER_WORKERS is set at runtime.
	 */
	primaryInit?: string;
	/** Cluster worker roles: how many of the CLUSTER_WORKERS total are compute workers (no listen socket). */
	workers?: { compute?: number };

	/**
	 * Interval in milliseconds for the cross-worker state-hash reporter
	 * (clustered mode only). When greater than `0`, each worker periodically
	 * folds a structure-only projection of its per-topic delivered-sequence
	 * map into a single 32-bit hash and reports it to the primary, which
	 * compares the live workers' hashes per primary-assigned epoch and logs a
	 * `divergence.detected` event (and increments the `state_divergence_total`
	 * metric when a `metrics` registry is configured) if they disagree at rest.
	 *
	 * Divergence means a publish that reached some workers did not reach
	 * another - a relay drop, partial fan-out, or a frame one worker failed to
	 * apply - which a single-worker deployment can never have. Only the integer
	 * hash and the worker's thread id cross the thread boundary: no topic
	 * strings, no payloads, no client identity.
	 *
	 * Off by default (`0`): no reporter timer is scheduled and the path costs
	 * nothing. In single-process mode the reporter never runs regardless of
	 * this value (there are no other workers to compare against). The detection
	 * is observe-only; the optional auto-restart of a diverged worker is a
	 * separate primary-level switch (`RESTART_ON_STATE_DIVERGENCE=1`) that
	 * defaults off. `30000` (30s) is a sensible enabled value.
	 *
	 * @default 0 (disabled)
	 */
	stateHashIntervalMs?: number;
}

export interface BodyLimitRule {
	/** Decoded absolute pathname including SvelteKit's base. No query, fragment or dot segments. */
	path: string;
	/** Match this path and descendants at a segment boundary. Exact match by default. */
	prefix?: boolean;
	/**
	 * Uppercase HTTP methods, compared with the request method in upper case. Omit
	 * to match every method. A fallback handler can receive any method, so list every
	 * method that should share the budget. GET and HEAD bodies are never read, so no
	 * rule applies to them and neither may be listed.
	 */
	methods?: string[];
	/** Maximum received bytes, including multipart framing. A nonnegative safe integer. */
	bytes: number;
}

export interface AdapterOptions {
	/**
	 * Dedicated output directory, relative to the working directory or absolute.
	 * The build removes its previous contents. Never target a project root or its parents.
	 * @default 'build'
	 */
	out?: string;
	/** Emit .br/.gz siblings for static assets (default true). */
	precompress?: boolean | null | '' | 0;
	/**
	 * Environment variable prefix (default ''). The Vite plugin also uses this
	 * prefix for its ORIGIN pin; with a prefix set, bare ORIGIN is ignored.
	 * The runtime's prefixed SSL_CIPHER_POLICY defaults to aead for TLS 1.2.
	 * Compatibility mode restores Node's default cipher selection.
	 */
	envPrefix?: string;
	/** Liveness probe path or false (default '/healthz'). Answers GET and HEAD. */
	healthCheckPath?: string | false;
	/** Readiness probe path or false (default '/readyz'). Answers GET and HEAD with the same status. */
	readinessCheckPath?: string | false;
	/** Readiness-gated SSR warmup: true (default, warms '/'), false, or { paths }. */
	warmup?: boolean | { paths: string[] };

	/** Per-route ceilings for request body bytes. Matching rules narrow BODY_SIZE_LIMIT. */
	bodyLimits?: BodyLimitRule[];
	/**
	 * Extra response headers for static and prerendered assets. Pass a plain
	 * object of string values (not a `Map`, `Headers` or array); keys are
	 * case-insensitive.
	 *
	 * The handler's own transfer / caching / range headers cannot be
	 * overridden (`content-type`, `content-encoding`, `content-range`,
	 * `content-length`, `transfer-encoding`, `date`, `etag`,
	 * `last-modified`, `cache-control`, `vary`, `accept-ranges`); supplying
	 * one logs a build warning and is ignored. Use `staticCacheControl` for
	 * path-specific cache policies.
	 */
	staticHeaders?: Record<string, string>;
	/** Path-scoped Cache-Control rules for static assets. */
	staticCacheControl?: StaticCacheControlRule[];
	/** Serve dot-segment static paths (default false; .well-known stays served). */
	staticDotfiles?: boolean;

	/**
	 * Send Last-Modified for mutable static and prerendered files with a
	 * representable file time. By default only entity tags are used and
	 * date preconditions are ignored.
	 * @default false
	 */
	staticLastModified?: boolean;

	/**
	 * Module path to an optional vendor-neutral tracing provider. The module's
	 * default or named tracing export implements startSpan(name, options)
	 * using the types from svelte-adapter-ws/observability. The adapter
	 * extracts validated W3C traceparent / tracestate headers, keeps the
	 * resulting context active across async native work, and exposes it through
	 * platform.trace and platform.traceContext.
	 *
	 * The provider may return an OpenTelemetry Span directly: its
	 * spanContext(), recordException(), and end() methods are recognized. When
	 * omitted, tracing is a no-op and the native hot path does not allocate
	 * spans.
	 *
	 * @example './src/lib/server/tracing.js'
	 */
	tracing?: string;
	/**
	 * Accept incoming W3C trace context from all peers (default), only
	 * through a proxy listed in TRUSTED_PROXIES, or never. This affects
	 * native HTTP and WebSocket ingress when tracing is enabled.
	 */
	trustTraceparent?: 'always' | 'proxy' | 'never';
	/** Realtime lane: true, options object, or false/omitted for HTTP-only. */
	websocket?: boolean | WebSocketOptions | null | '' | 0;
}

export interface PressureSnapshot {
	/**
	 * Wall-clock milliseconds of the most recent completed sample, or `null`
	 * when the sampler has not folded yet - which is the only thing in this
	 * shape that distinguishes a reading from the initial placeholder, since
	 * sampled numbers start at `0` and `0` is legitimate for all of them
	 * except `memoryMB`. The live `inflightRequests` count is independent
	 * of the sampler. For sampled fields, check before rendering or alerting:
	 *
	 * ```js
	 * const p = platform.pressure;
	 * if (p.sampledAt === null) return 'not sampled yet';
	 * ```
	 *
	 * It also dates the reading, so `Date.now() - sampledAt` growing past the
	 * sample interval is a wedged sampler - the same condition the
	 * `pressure_sample_timestamp_seconds` gauge exists to alert on. Always
	 * `null` in the Vite dev plugin and in `createTestServer`, which fabricate
	 * the snapshot and never sample.
	 */
	readonly sampledAt: number | null;
	/**
	 * `true` when at least one kernel (`psi`, `cpuThrottle`, cgroup memory wall)
	 * or process-memory (`memoryMB` / RSS) source encountered a transient read
	 * failure on the latest sample (for example `EMFILE` under fd exhaustion)
	 * and retained its last known valid reading instead of collapsing to `null`
	 * or `0`. `false` when all active sources read cleanly or before sampling.
	 */
	readonly stale: boolean;
	/** `true` when `reason !== 'NONE'`. Convenience flag for boolean checks. */
	readonly active: boolean;
	/**
	 * Worker-global saturation in `0..1`. `0` is idle, `1` is saturated;
	 * higher always means more pressure. It is the worst-of the active
	 * threshold signals' distance toward their thresholds, folded with the
	 * worst per-connection internal flow-control reading. Use it for a coarse
	 * "how loaded is this worker" gauge (e.g. `value > 0.8` for a high-load
	 * guard); `reason` still names the most urgent specific signal.
	 *
	 * The per-connection component is a client-asserted report: a
	 * flow-controlled client states its own starved-send backlog when it asks
	 * for a fresh window, because the server deliberately never mirrors the
	 * client's permit consumption. The report is clamped to at most `1` and
	 * halved every sample, so the worst a hostile or broken client can do is
	 * hold `value` high while it keeps re-asserting - it can never touch
	 * `reason`, `active`, or any admission posture, which derive only from
	 * server-side counters. Automation that must resist a lying client should
	 * gate on `reason` (or the specific snapshot fields) rather than on
	 * `value` alone.
	 */
	readonly value: number;
	/**
	 * Average subscriptions per connection on this worker
	 * (`totalSubscriptions / connections`). `0` when the worker has no
	 * connections.
	 */
	readonly subscriberRatio: number;
	/** `platform.publish()` calls per second on this worker, last sample window. */
	readonly publishRate: number;
	/** Resident-set size in megabytes (`process.memoryUsage().rss`). */
	readonly memoryMB: number;
	/**
	 * Most urgent active signal. Precedence is fixed:
	 * `MEMORY > CAPACITY > CPU_QUOTA > PSI > PUBLISH_RATE > SUBSCRIBERS > NONE`.
	 * `'CAPACITY'` appears only when the protection posture is engaged
	 * (`elevated`/`siege`) and outranks every signal except `MEMORY`.
	 * `'CPU_QUOTA'` (container CFS quota suspending the process) and `'PSI'`
	 * (kernel stall time) appear only on hosts exposing those sources.
	 */
	readonly reason: 'NONE' | 'PUBLISH_RATE' | 'SUBSCRIBERS' | 'MEMORY' | 'CPU_QUOTA' | 'PSI' | 'CAPACITY';
	/**
	 * Live HTTP requests on this worker, including the current request,
	 * until response completion or abort. Includes streamed responses,
	 * excludes WebSocket upgrades and is available before the first sample.
	 */
	readonly inflightRequests: number;
	/** Highest-priority sampled signal before protection applies `CAPACITY`. */
	readonly baseReason: Exclude<PressureSnapshot['reason'], 'CAPACITY'>;
	/**
	 * Live posture, including a transition triggered by the last sample.
	 * `reason` uses the level that applied during that sample window.
	 */
	readonly protection: 'normal' | 'elevated' | 'siege';
	/**
	 * Kernel stall-time readings (avg10 percentages from `/proc/pressure`),
	 * or `null` on hosts without PSI.
	 */
	readonly psi: { cpuSome10: number, memoryFull10: number, ioFull10: number } | null;
	/**
	 * Container CFS-quota throttling over the last sample window, or `null`
	 * outside a quota-limited cgroup. `throttledRatio` is the fraction of
	 * the window the whole process sat suspended by the scheduler.
	 */
	readonly cpuThrottle: { throttledRatio: number, nrThrottledDelta: number } | null;
	/**
	 * Worst per-connection outbound queue depth (`ws.getBufferedAmount()`, in
	 * bytes) seen over the connections sampled this tick. `0` in the healthy
	 * steady state. Compare against `maxBackpressure` (1 MB default) to gauge how
	 * close the worst consumer is to the point where the send lane begins shedding frames.
	 * The walk is bounded (up to 1024 connections per tick), so on a worker
	 * holding more than that this is a bounded sample rather than an exact max.
	 */
	readonly maxBufferedBytes: number;
	/**
	 * Number of sampled connections holding a notable outbound queue (more than
	 * 64 KB of un-flushed bytes) at sample time - a wedged or slow consumer count
	 * rather than the transient in-flight bytes of a healthy flush. Bounded by
	 * the same per-tick sample cap as `maxBufferedBytes`.
	 */
	readonly backpressuredConnections: number;
	/** Exact frames the send lane dropped during the last sample window. */
	readonly droppedFrames: number;
	/** Exact payload bytes the send lane dropped during the last sample window. */
	readonly droppedBytes: number;
	/**
	 * Worker publish-egress figures for the last sample window: local
	 * deliveries (recipients times messages, exclusions deducted), charged
	 * wire bytes, and `websocket.egress` ceiling refusals per scope. All
	 * zeros while nothing publishes; the ceilings' own enforcement window
	 * (`egress.windowMs`) is independent of this reporting window.
	 *
	 * `bytes` is the encoded UTF-8 length while a `bytes` ceiling is armed -
	 * the unit that ceiling decides on - and the character length while none
	 * is, because measuring an encoding walks every envelope and nothing
	 * reads the result until a ceiling does. The two agree for ASCII
	 * payloads, which is what the adapter's own envelope framing is.
	 * In `createTestServer` these are live cumulative totals instead (the
	 * harness runs no sampler; `sampledAt` stays `null` there), and the dev
	 * plugin reports inert zeros while still enforcing the ceilings.
	 */
	readonly egress: {
		deliveries: number;
		bytes: number;
		refusedTopic: number;
		refusedTenant: number;
	};
	/**
	 * Top 5 topics by message rate during the last sample window, sorted
	 * descending by `messagesPerSec`. Each entry is
	 * `{ topic, messagesPerSec, bytesPerSec, deliveriesPerSec }`. Empty when
	 * no `platform.publish()` calls landed in the window.
	 */
	readonly topPublishers: TopicPublishRate[];
	/**
	 * Publish rate of one topic in the last completed sample window, for
	 * per-topic shedding that must not fall back on the whole worker's rate.
	 * It counts what THIS worker originated and admitted on the publish
	 * family: not frames relayed in from sibling workers or other instances,
	 * not publishes an egress ceiling refused, and not `sendTo`. A cluster
	 * wide rate is the sum over workers.
	 * The window keeps an exact record for its 4096 busiest topics by message
	 * rate. A topic among them reads its own figures with `exact: true`. Any
	 * other topic reads exact zeros when the window omitted no topic (it
	 * published nothing), and otherwise the per-dimension maximum over the
	 * omitted topics with `exact: false` - an upper bound, since an idle topic
	 * cannot be told apart from an omitted one.
	 *
	 * Returns `null` before the first sample, and always on `createTestServer`
	 * and the Vite dev plugin, which run no sampler. The answer always
	 * describes the latest window, like every other field here. A lookup with
	 * no allocation; the topic is never exported to metrics or introspection.
	 * Non-enumerable, so spreading or serialising the snapshot leaves it out.
	 *
	 * @throws {TypeError} when `topic` is not a string.
	 *
	 * @example
	 * ```js
	 * const rate = platform.pressure.publishRateFor(topic);
	 * if (rate !== null && rate.messagesPerSec > 100) return 'RATE_LIMITED';
	 * ```
	 */
	publishRateFor(topic: string): TopicPublishRateEstimate | null;

	/**
	 * The `limit` busiest topics of the last completed sample window, and a
	 * bound for all the others. Use it to rank or merge more topics than the
	 * five of `topPublishers`, for example across instances: a topic that is
	 * missing from `topics` published at most `omittedMax`, and nothing at all
	 * when `omittedMax` is zero.
	 *
	 * Counts what `publishRateFor` counts and lists at most the 4096 topics
	 * that one is exact for. Returns `null` before the first sample, and always
	 * on `createTestServer` and the Vite dev plugin. Each call reads the
	 * window's table once, so call it per sample rather than per message.
	 * Non-enumerable.
	 *
	 * @throws {TypeError} when `limit` is not a positive integer.
	 *
	 * @example
	 * ```js
	 * const top = platform.pressure.topPublishRates(20);
	 * if (top) report(top.topics, top.omittedMax.messagesPerSec);
	 * ```
	 */
	topPublishRates(limit: number): TopPublishRates | null;
}

/** The answer of {@link PressureSnapshot.topPublishRates}. */
export interface TopPublishRates {
	/** Busiest first, by `messagesPerSec`. */
	topics: TopicPublishRate[];
	/**
	 * The highest value of each figure among the topics left out of `topics`,
	 * not necessarily all of the same topic. Zero when none was left out.
	 */
	omittedMax: Omit<TopicPublishRate, 'topic'>;
}

/** One topic's figures from {@link PressureSnapshot.publishRateFor}. Frozen. */
export interface TopicPublishRateEstimate {
	readonly messagesPerSec: number;
	/** Envelope size per second, in the unit of {@link TopicPublishRate.bytesPerSec}. */
	readonly bytesPerSec: number;
	readonly deliveriesPerSec: number;
	/** False when the figures are the omitted-topic upper bound rather than this topic's own. */
	readonly exact: boolean;
}

/**
 * Per-topic publish-rate sample, surfaced via `platform.pressure.topPublishers`
 * and the `platform.onPublishRate(cb)` callback.
 */
export interface TopicPublishRate {
	topic: string;
	messagesPerSec: number;
	/**
	 * Serialized size per second, counted once per publish. Uses JSON
	 * UTF-16 code units when available, otherwise binary frame bytes,
	 * as described by `topicPublishBytesPerSec`.
	 */
	bytesPerSec: number;
	/**
	 * Egress deliveries per second for the topic (local recipients times
	 * messages). Additive: `messagesPerSec` and `bytesPerSec` keep their
	 * meanings, and no over-threshold decision reads this dimension.
	 */
	deliveriesPerSec: number;
}

/** The per-topic publish helper returned by `platform.topic(name)`. */
export interface TopicHelper {
	/** Publish a custom event to this topic. */
	publish(event: string, data?: unknown, options?: { relay?: boolean; seq?: boolean | number | bigint | null; epoch?: number | null; compress?: boolean; jitterMs?: number; onCommit?: (commit: PublishCommit) => void }): void;
	/** Shorthand for `.publish('created', data)`. Pairs with `crud()` / `lookup()`. */
	created(data?: unknown, options?: { relay?: boolean; seq?: boolean | number | bigint | null; epoch?: number | null; compress?: boolean; jitterMs?: number; onCommit?: (commit: PublishCommit) => void }): void;
	/** Shorthand for `.publish('updated', data)`. Pairs with `crud()` / `lookup()`. */
	updated(data?: unknown, options?: { relay?: boolean; seq?: boolean | number | bigint | null; epoch?: number | null; compress?: boolean; jitterMs?: number; onCommit?: (commit: PublishCommit) => void }): void;
	/** Shorthand for `.publish('deleted', data)`. Pairs with `crud()` / `lookup()`. */
	deleted(data?: unknown, options?: { relay?: boolean; seq?: boolean | number | bigint | null; epoch?: number | null; compress?: boolean; jitterMs?: number; onCommit?: (commit: PublishCommit) => void }): void;
	/** Shorthand for `.publish('set', value)`. Pairs with `count()`. */
	set(value: number, options?: { relay?: boolean; seq?: boolean | number | bigint | null; epoch?: number | null; compress?: boolean; jitterMs?: number; onCommit?: (commit: PublishCommit) => void }): void;
	/** Shorthand for `.publish('increment', amount)`. Pairs with `count()`. */
	increment(amount?: number, options?: { relay?: boolean; seq?: boolean | number | bigint | null; epoch?: number | null; compress?: boolean; jitterMs?: number; onCommit?: (commit: PublishCommit) => void }): void;
	/** Shorthand for `.publish('decrement', amount)`. Pairs with `count()`. */
	decrement(amount?: number, options?: { relay?: boolean; seq?: boolean | number | bigint | null; epoch?: number | null; compress?: boolean; jitterMs?: number; onCommit?: (commit: PublishCommit) => void }): void;
}

/** The versions the running adapter resolved for itself and its companions. */
export interface RuntimeVersionInfo {
	/** Adapter version read from the package metadata that produced this runtime. */
	adapter: string | null;
	/** Frozen wire revision parsed from protocol.schema.json. */
	protocolRevision: number | null;
	/**
	 * Actually resolved svelte-realtime version. `null` when the resolver
	 * reports the package absent; the literal `'unresolvable'` when something
	 * is present that cannot be read (a broken exports map, an invalid
	 * package config) - a configuration to fix, not an absence.
	 */
	realtime: string | null;
	/**
	 * Actually resolved extensions version. `null` when the resolver reports
	 * the package absent; the literal `'unresolvable'` when something is
	 * present that cannot be read - a configuration to fix, not an absence.
	 */
	extensions: string | null;
}

/**
 * Minimal registry contract for the `metrics` option: the subset of a
 * Prometheus-style registry the adapter calls. The `createMetrics()` registry
 * from `svelte-adapter-uws-extensions/prometheus` satisfies it as-is (and
 * owns naming concerns like a global prefix); any object with the same shape
 * works. Registration must be idempotent per name if the registry is shared
 * across consumers.
 */
export interface MetricsRegistry {
	counter(
		name: string,
		help: string,
		labelNames?: string[]
	): {
		/**
		 * Increment the counter. `value` defaults to 1; a registry that ignores it
		 * will under-count any metric the runtime increments in bulk (the relay-gap
		 * counter reports FRAMES lost, not incidents), so implement it.
		 */
		inc(labels?: Record<string, string>, value?: number): void;
	};
	gauge(
		name: string,
		help: string
	): {
		set(value: number): void;
		/**
		 * Remove this gauge's sample when its source becomes unavailable.
		 * Optional. Without it, a cgroup-only heap_used_ratio is omitted from
		 * this registry; a permanent engine ceiling remains supported.
		 */
		remove?(): void;
	};
	/**
	 * Observe a distribution. Optional: the adapter registers no histogram
	 * today, so a registry without this method satisfies the contract and
	 * nothing breaks.
	 *
	 * It is declared because a registry that omits it cannot be TOLD what
	 * buckets to use, and a duration histogram is worthless with the wrong
	 * ones. Bucket bounds are the caller's to choose and are always in the
	 * metric's own unit.
	 *
	 * Unit convention: durations are `seconds`, named with a `_seconds`
	 * suffix, with bucket bounds written as fractions of a second
	 * (`0.001`, `0.005`, `0.01`, ...). Milliseconds are not used in a metric
	 * name or value even where the source clock reports them, so a bound
	 * always reads in the same unit as the sample. Sizes are `bytes` with a
	 * `_bytes` suffix. A histogram of sub-second work whose buckets start at
	 * `1` records every sample in the first bucket and measures nothing.
	 */
	histogram?(
		name: string,
		help: string,
		options?: { labelNames?: string[]; buckets?: number[] }
	): { observe(labels?: Record<string, string>, value?: number): void };
	/**
	 * Render all metrics in Prometheus text exposition format. Present on the
	 * `createMetrics()` registry from `svelte-adapter-uws-extensions/prometheus`;
	 * optional here because the adapter itself only ever calls `counter`/`gauge`.
	 * Read it from a scrape route via `platform.metrics`.
	 *
	 * NOT required for `platform.metricsSnapshot()`, which is built from the
	 * values the adapter wrote rather than from rendered text.
	 */
	serialize?(): string;
}

/** One event about to go out to a topic's subscribers on this worker, as `observeDelivery` sees it. */
export interface LocalDelivery {
	topic: string;
	event: string;
	/** The published value. In a batch, and from another worker, parsed from its JSON form. */
	data: unknown;
	/** Connections on this worker that are to get the event, without a socket `excludeWs` leaves out. */
	recipients: number;
}

/**
 * Decides about one event on this worker, synchronously. `false` refuses it,
 * nothing or `true` lets it go out. A function also lets it go out and is then
 * called exactly once, before the publishing call returns: with `true` when the
 * transport or an `authorizeDelivery` queue took the event for at least one
 * connection, else with `false`. After a plain `publish` that means only that the
 * topic had a subscriber. The function may be async, a rejection is reported.
 */
export type DeliveryObserver = (delivery: LocalDelivery) => boolean | void | ((accepted: boolean) => void | Promise<void>);

/** One logical message presented to a recipient's delivery policy. */
export interface DeliveryAuthorizationContext {
	/**
	 * Application topic. A replay-channel frame uses the topic it replays. A
	 * server request has kind `request`. A `platform.requestTopic` delivery
	 * carries the addressed topic. Direct `platform.request` deliveries have
	 * a null topic.
	 */
	topic: string | null;
	/** Event name, or null when the frame has no event name. */
	event: string | null;
	/** Parsed JSON payload, or undefined for a compact binary frame. */
	data: unknown;
	binary: boolean;
	kind: 'message' | 'replay' | 'request';
}

/** Per-worker bounds for recipient delivery authorization. */
export interface DeliveryAuthorizationOptions {
	/**
	 * Maximum queued bytes per socket, including transport backpressure.
	 * Defaults to websocket.maxBackpressure, normally 1 MiB.
	 */
	maxPendingBytes?: number;
	/**
	 * Maximum decision and queued-close wait in milliseconds.
	 * Must be a positive integer no greater than 2,147,483,647.
	 * @default 5000
	 */
	timeoutMs?: number;
}

/**
 * The realtime platform surface exposed as `event.platform` and to every
 * WebSocket hook. The full per-method contracts follow the family
 * documentation in svelte-adapter-uws; the shapes here type the core surface.
 */
export interface Platform {
	/**
	 * Install one worker-wide recipient policy during init. True allows the
	 * logical message, and false ends its recipient with close code 1013.
	 * A rejected promise, invalid decision or deadline expiry ends the
	 * recipient with code 1011. Pending decisions keep that socket's frames
	 * in order, and protocol controls wait behind held application frames.
	 * Direct application calls to ws.send or ws.publish bypass the policy.
	 */
	authorizeDelivery(
		authorize: (ws: WebSocket<unknown>, delivery: DeliveryAuthorizationContext) => boolean | PromiseLike<boolean>,
		options?: DeliveryAuthorizationOptions
	): void;
	readonly requestId: string;
	/**
	 * Validated W3C context for the currently active HTTP, WebSocket, RPC, bus,
	 * or durable-work operation. Concurrent operations on one connection remain
	 * isolated. Null when no context exists or withContext(null) clears it.
	 */
	readonly traceContext: TraceContext | null;

	/**
	 * Vendor-neutral trace boundary. run() creates a provider span and keeps its
	 * context active across async work; inject() writes traceparent/tracestate to
	 * an outbound carrier. Explicit contexts work without a configured provider;
	 * run() then calls the callback without allocating a span.
	 */
	readonly trace: Readonly<{
		readonly enabled: boolean;
		current(): TraceContext | null;
		extract(carrier: Headers | Record<string, unknown>): TraceContext | null;
		inject<T extends Headers | Record<string, string>>(carrier: T, context?: TraceContext | null): T;
		run<T>(name: string, options: TraceOperationOptions, fn: (span: TraceSpan | null) => T): T;
		/** Activate a received context, or clear inherited context with null.
		 * Applies across awaits and restores the caller context on return or throw. */
		withContext<T>(context: TraceContext | null, fn: () => T): T;
	}>;
	/**
	 * @returns `true` when the topic had a live local subscriber or the publish
	 *   relayed to other workers. Neither confirms delivery to a client: a
	 *   subscriber past its backpressure limit still counts. `false` with no
	 *   local subscriber and no relay, or when a configured `websocket.egress`
	 *   ceiling refused the publish.
	 */
	publish(topic: string, event: string, data?: unknown, options?: {
		relay?: boolean;
		seq?: boolean | number | bigint | null;
		epoch?: number | null;
		compress?: boolean;
		jitterMs?: number;
		/**
		 * Called synchronously when this publish actually commits (including with
		 * zero local subscribers), and NEVER on an egress refusal or thrown error.
		 * `relayed` reports exact native worker-relay admission.
		 */
		onCommit?: (commit: PublishCommit) => void;
	}): boolean;
	/**
	 * Deliver a message received from an external cross-instance bus (Redis,
	 * Postgres, NATS, etc.) to local subscribers on this worker only.
	 *
	 * Exempt from local `websocket.egress` admission and egress charge (never
	 * refused even when local ceilings are exhausted), never re-relays to
	 * sibling workers, never increments publish-rate stats, and never draws the
	 * local in-memory sequence counter. Preserves explicit external `seq`
	 * (`true` throws `TypeError`), `jitterMs`, optional binary `wire` codec
	 * delivery, and resume-buffer capture.
	 */
	deliverReceived(topic: string, event: string, data?: unknown, options?: {
		seq?: number | bigint | false | null;
		epoch?: number | null;
		compress?: boolean;
		jitterMs?: number;
		wire?: {
			capability: string;
			schemaVersion: number;
			/** A pure stateful codec test. A false result promises that every connection's
			 * encode would return null. Room publishes can then share the JSON envelope. */
			canEncode?: (event: string, data: unknown) => boolean;
			encode: (event: string, data: unknown, state?: unknown) => Uint8Array | null;
			shared?: boolean;
			state?: {
				onAttach: (ws: WebSocket<any>) => unknown;
				onDetach?: (ws: WebSocket<any>, state: unknown) => void;
			};
		};
	}): boolean;
	/**
	 * Deliver an external batch locally without relaying, charging egress, or
	 * drawing sequence numbers. Each subscriber gets only its topics, in order and
	 * in one frame (split at 1 MiB). Peers without `batch` receive single events.
	 * A frame is compressed only if every entry in it opts in, either directly or
	 * through the batch default.
	 */
	deliverReceivedBatch(messages: Array<{
		topic: string;
		event: string;
		data?: unknown;
		coalesceKey?: string;
		options?: {
			seq?: number | bigint | false | null;
			/** Optional explicit uint32 replay generation token for sequenced deliveries. */
			epoch?: number | null;
			jitterMs?: number;
			compress?: boolean;
		};
	}>, options?: {
		compress?: boolean;
	}): void;
	/**
	 * Publish via a plugin-declared binary wire codec. Subscribers that
	 * advertised `wire.capability` in their `hello` frame receive a compact
	 * binary topic frame; everyone else receives the identical JSON envelope
	 * `publish()` would have sent. App authors never call this - it is the
	 * plugin-author surface for a high-throughput topic family (the cursor
	 * plugin uses it, gated by `cursor.protocol:2`).
	 *
	 * Zero-cost when no connected client wants binary: this takes the same
	 * single JSON fan-out as `publish()`. The codec's `encode` may
	 * return `null` for a frame it cannot represent, which transparently falls
	 * back to JSON for that one frame.
	 * A non-nullish codec result must be a Uint8Array. A stateless codec that
	 * throws or returns anything else refuses the call before anything is sent.
	 * A stateful one fails only for the connection it was encoding for, which
	 * gets the JSON envelope and stays on JSON until it reconnects.
	 *
	 * `data` is serialized before the seq is stamped whenever this call needs
	 * its JSON form, so a value with no JSON form (a BigInt, a cycle, a
	 * `toJSON` that throws, a function) throws `TypeError` then, with no seq,
	 * watermark or frame left behind. The call needs it unless every one of
	 * these holds when it is made: the codec has no `state` and `encode`
	 * returned bytes for this value; nothing relays the frame to other workers
	 * or holds it for a resuming client; and the topic has no local subscriber,
	 * its `shared` binary cohort serves all readers, or every live connection
	 * decodes the capability. With `shared` and `excludeWs`, only the remaining
	 * subscribers to this topic count, including any that degraded to JSON.
	 * On the first shared publish, cohort announcements run before this check
	 * unless the registry is full or the call excludes a socket. A stateful
	 * codec always needs JSON, because any connection's `encode` may return
	 * `null` once the walk runs. So the same value can go out as binary while
	 * every reader decodes it and refuse once a JSON reader is present; convert
	 * values such as a BigInt before publishing. A connection that needs the
	 * JSON form only after the stamp (its wire-id announcement was dropped
	 * under backpressure, or it joined during the call) does not receive a
	 * frame that has none, and the runtime reports it as the operational
	 * event `wire.json-fallback.unserializable`. The vite dev server delivers
	 * JSON to every client, so there it always needs the JSON form.
	 *
	 * @param topic - Topic string
	 * @param event - Event name (the codec maps it to an opcode)
	 * @param data - Payload (passed to `wire.encode`, or JSON-serialized on fallback)
	 * @param wire - The plugin's wire codec: a negotiated `capability` token, a
	 *   7-bit `schemaVersion` (0..127), an `encode(event, data, state?)` returning the
	 *   payload bytes or `null` to fall back to JSON for this frame, and an
	 *   optional `state` factory (`onAttach(ws)` / `onDetach(ws, state)`) for a
	 *   stateful codec - the framework creates one state object per connection,
	 *   passes it to `encode`, and stamps `state.schemaVersion ?? schemaVersion`
	 *   on the frame. A stateless codec (no `state`) keeps the single
	 *   encode-once-send-many fan-out; a stateful one is encoded per connection.
	 * @param options - Same `relay` / `seq` semantics as `publish()`, plus
	 *   `compress` (binary codec frames are NOT compressed by default; pass
	 *   `{ compress: true }` to opt a low-frequency codec into permessage-deflate
	 *   when `websocket.compression` is configured - the cursor hot path leaves
	 *   it off, presence opts in) and `excludeWs` (sender exclusion for echo
	 *   suppression: the frame is never delivered to that socket on any path -
	 *   binary, JSON fallback, or JSON fast path; the cross-instance relay
	 *   still fires, since the excluded socket only exists locally). `jitterMs`
	 *   is not supported on wire publishes and is ignored across all surfaces;
	 *   use `publish()`, `batch()`, or `publishBatched()` for de-herd windows.
	 * @returns `false` when an egress ceiling refused the publish. A JSON
	 *   publish (nobody advertises the capability, or the codec declined the
	 *   value) and a `shared` codec answer like `publish()`. Otherwise `true`
	 *   once the frame is committed, whether or not the topic had a subscriber.
	 */
	publishWire(
		topic: string,
		event: string,
		data: unknown,
		wire: {
			capability: string;
			schemaVersion: number;
			/** A pure stateful codec test. A false result promises that every connection's
			 * encode would return null. Room publishes can then share the JSON envelope. */
			canEncode?: (event: string, data: unknown) => boolean;
			encode: (event: string, data: unknown, state?: unknown) => Uint8Array | null;
			shared?: boolean;
			state?: {
				onAttach: (ws: WebSocket<any>) => unknown;
				onDetach?: (ws: WebSocket<any>, state: unknown) => void;
			};
		},
		options?: {
			relay?: boolean;
			seq?: boolean | number | bigint | null;
			epoch?: number | null;
			compress?: boolean;
			excludeWs?: PortableWebSocket<any>;
			/**
			 * Called synchronously when this wire publish commits (including with
			 * zero local subscribers), and NEVER on an egress refusal or error.
			 */
			onCommit?: (commit: PublishCommit) => void;
		}
	): boolean;
	sendWire(
		ws: PortableWebSocket<any>,
		topic: string,
		event: string,
		data: unknown,
		wire: {
			capability: string;
			schemaVersion: number;
			/** A pure stateful codec test. A false result promises that every connection's
			 * encode would return null. Room publishes can then share the JSON envelope. */
			canEncode?: (event: string, data: unknown) => boolean;
			encode: (event: string, data: unknown, state?: unknown) => Uint8Array | null;
			state?: {
				onAttach: (ws: WebSocket<any>) => unknown;
				onDetach?: (ws: WebSocket<any>, state: unknown) => void;
			};
		},
		options?: { compress?: boolean; seq?: number | bigint | false | null; epoch?: number | null }
	): number;
	/**
	 * Multi-entry fan-out via a STATEFUL wire codec: one tick's same-event
	 * updates delivered as ONE binary frame per capable connection (the codec's
	 * `<event>-batch` form, `{ updates }` data) and as the per-entry JSON
	 * envelopes - byte-identical to N `publishWire` calls - for everyone else.
	 * Each entry may carry its own `excludeWs` (per-entry author suppression).
	 * Sequencing, accounting, and the cross-instance relay match N
	 * `publishWire` calls (one seq and one relay envelope per entry).
	 * An entry may carry its own explicit `seq` - the cluster-authoritative
	 * number a replay backend already allocated for that frame - with exactly
	 * `publishWire({ seq: N })`'s rules: an explicit value must be a positive
	 * safe integer - `number` or `bigint`, one rule for both - or the whole
	 * batch is refused, it is stamped verbatim without advancing
	 * the counter, and on a multi-worker runtime it additionally requires
	 * `{ seq: false, relay: false }` on the options (options renounce the
	 * counter, entries carry the authority, and `relay: false` proves the
	 * multi-origin built-in relay is not also fanning out). `true`, `false`
	 * and `null` act per entry as overrides of the shared options; an entry
	 * without a `seq` draws from those options. Every explicit
	 * per-entry seq is validated before anything is stamped or delivered: an
	 * invalid one refuses the whole batch, so a mid-batch refusal cannot leave
	 * earlier entries already fanned out. That refusal names the offending
	 * entry's position. A batch-level numeric `options.seq` is always refused,
	 * on every topology and for any number of entries, including one or none,
	 * because this method stamps one seq per entry.
	 * Degradation is per connection: a codec that declines the batch falls back
	 * to per-entry encodes, a per-entry decline to that entry's JSON envelope,
	 * and a dropped frame or announce poisons the capability to JSON until
	 * reconnect. A stateless codec routes through the per-entry path unchanged.
	 * Non-null batch and per-entry codec results must be Uint8Array values.
	 * Both lanes serialize every entry that needs its JSON form before the
	 * first is stamped or sent, and the stateless lane also encodes each
	 * payload it will send first, so a value with no JSON form where one is
	 * needed, or a stateless codec that throws or returns an invalid result,
	 * refuses the whole call with nothing delivered or stamped. The stateful
	 * lane always needs every entry's JSON form. Stateless entries use the
	 * `publishWire` rules with each entry's effective exclusion. If only some
	 * entries exclude a socket on a new shared topic, the adapter checks the
	 * others for a valid JSON form before promotion. A stateful codec encodes
	 * against each connection's own state during the walk. If that fails, the
	 * connection gets the JSON form and stays on JSON for the capability until
	 * it reconnects, and the others are served as usual.
	 *
	 * The whole array is read before any of it is published. The length and the
	 * options object are pinned on entry, and every entry's `data`,
	 * `excludeWs` and `seq` are read in a pass of their own before the first
	 * envelope is built - which is where a payload's `toJSON` first runs. So
	 * application code running inside this call cannot change what the call
	 * publishes: not an entry already built, and not one whose turn has yet to
	 * come. No two subscribers are handed different bytes for the same entry,
	 * an exclusion cannot be cleared out from under the delivery walk, an
	 * exclusion cannot be installed on an entry that did not carry one, and a
	 * seq cannot be rewritten after its entry was read.
	 *
	 * What it does NOT freeze is a payload's own fields: replacing those
	 * reaches every subscriber, because each path holds the same object rather
	 * than a copy of it. Do not mutate a payload from inside one that has been
	 * handed to a publish.
	 *
	 * `jitterMs` is not supported on `publishWireBatch()` and is ignored across
	 * all surfaces; use `publish()`, `batch()`, or `publishBatched()` for
	 * de-herd windows.
	 */
	publishWireBatch(
		topic: string,
		event: string,
		entries: Array<{ data: unknown; excludeWs?: PortableWebSocket<any>; seq?: boolean | number | bigint | null }>,
		wire: {
			capability: string;
			schemaVersion: number;
			/** A pure stateful codec test. A false result promises that every connection's
			 * encode would return null. Room publishes can then share the JSON envelope. */
			canEncode?: (event: string, data: unknown) => boolean;
			encode: (event: string, data: unknown, state?: unknown) => Uint8Array | null;
			state?: {
				onAttach: (ws: WebSocket<any>) => unknown;
				onDetach?: (ws: WebSocket<any>, state: unknown) => void;
			};
		},
		options?: {
			seq?: boolean | null;
			epoch?: number | null;
			relay?: boolean;
			compress?: boolean;
			excludeWs?: PortableWebSocket<any>;
			/**
			 * Called synchronously for each entry delivered, in entry order, with
			 * its payload reference, resolved entry `seq`, and native worker-relay
			 * admission (`relayed`). Must be a function when present.
			 */
			onCommit?: (entry: { index: number; data: unknown; seq: number | boolean | undefined; relayed: boolean }) => void;
		}
	): boolean;
	sendWireBatch(
		ws: PortableWebSocket<any>,
		topic: string,
		event: string,
		entries: Array<{ data: unknown }>,
		wire: {
			capability: string;
			schemaVersion: number;
			/** A pure stateful codec test. A false result promises that every connection's
			 * encode would return null. Room publishes can then share the JSON envelope. */
			canEncode?: (event: string, data: unknown) => boolean;
			encode: (event: string, data: unknown, state?: unknown) => Uint8Array | null;
			state?: {
				onAttach: (ws: WebSocket<any>) => unknown;
				onDetach?: (ws: WebSocket<any>, state: unknown) => void;
			};
		},
		options?: { compress?: boolean }
	): number;
	/**
	 * Prepare one message for connections you pick yourself, for example inside
	 * `forEachSubscriber`. The function it returns sends the message to one
	 * connection and answers like `send`, or like `sendWire` when `wire` is given:
	 * same bytes, checks and return codes. The JSON text, and the bytes of a codec
	 * without `state`, are made for the first connection that needs them and used
	 * for the rest, so nothing is made when every connection is skipped.
	 *
	 * Use it within the same synchronous step and leave `data` unchanged until
	 * the last send. Prepare again for the next flush. `options` are read once.
	 */
	prepareSend(
		topic: string,
		event: string,
		data?: unknown,
		wire?: Parameters<Platform['sendWire']>[4] | null,
		options?: Parameters<Platform['sendWire']>[5]
	): (ws: PortableWebSocket<any>) => number;
	/** Static shared prefixes enroll the first subscriber without a full connection scan. */
	registerWireCodec(wire: {
		capability: string;
		schemaVersion: number;
		/** A pure stateful codec test. A false result promises that every connection's
		 * encode would return null. Room publishes can then share the JSON envelope. */
		canEncode?: (event: string, data: unknown) => boolean;
		encode: (event: string, data: unknown, state?: unknown) => Uint8Array | null;
		shared?: boolean;
		sharedPrefix?: string;
		sharedPrefixes?: readonly string[];
		state?: {
			onAttach: (ws: WebSocket<any>) => unknown;
			onDetach?: (ws: WebSocket<any>, state: unknown) => void;
		};
	}): void;
	registerWireCodec(prefix: string, wire: {
		capability: string;
		schemaVersion: number;
		/** A pure stateful codec test. A false result promises that every connection's
		 * encode would return null. Room publishes can then share the JSON envelope. */
		canEncode?: (event: string, data: unknown) => boolean;
		encode: (event: string, data: unknown, state?: unknown) => Uint8Array | null;
		shared?: boolean;
		sharedPrefix?: string;
		sharedPrefixes?: readonly string[];
		state?: {
			onAttach: (ws: WebSocket<any>) => unknown;
			onDetach?: (ws: WebSocket<any>, state: unknown) => void;
		};
	}): void;
	/**
	 * Publish multiple messages, returning per-message delivery results.
	 * Use an array. Array-like arguments work with a warning. Each entry must
	 * supply a string topic and event before publishing starts.
	 */
	batch(messages: {
		topic: string;
		event: string;
		data?: unknown;
		options?: {
			relay?: boolean;
			seq?: boolean | number | bigint | null;
			epoch?: number | null;
			compress?: boolean;
			jitterMs?: number;
			/** Called synchronously when this individual message commits. */
			onCommit?: (commit: PublishCommit) => void;
		};
	}[], options?: {
		/** Called synchronously for each individual message in `messages` that commits. */
		onCommit?: (entry: BatchPublishCommit) => void;
	}): boolean[];
	publishBatched(messages: Array<{
		topic: string;
		event: string;
		data?: unknown;
		coalesceKey?: string;
		options?: {
			relay?: boolean;
			seq?: boolean | number | bigint | null;
			epoch?: number | null;
			jitterMs?: number;
			/** Called synchronously when this surviving entry commits. */
			onCommit?: (commit: PublishCommit) => void;
		};
	}>, options?: {
		compress?: boolean;
		/**
		 * Called synchronously, in surviving entry order, for every entry when the
		 * batch commits (never on an egress refusal or validation error).
		 */
		onCommit?: (entry: BatchPublishCommit) => void;
	}): void;
	request<TReply = unknown>(
		ws: PortableWebSocket<any>,
		event: string,
		data?: unknown,
		options?: { timeoutMs?: number }
	): Promise<TReply>;
	requestTopic<TReply = unknown>(
		topic: string,
		event: string,
		data?: unknown,
		options?: { timeoutMs?: number }
	): Promise<Array<{ ok: true; reply: TReply } | { ok: false; error: string }>>;
	/**
	 * Send a message to a single WebSocket connection.
	 * A missing socket returns `2` (DROPPED) and warns once.
	 */
	send(ws: PortableWebSocket<any>, topic: string, event: string, data?: unknown, options?: { compress?: boolean; seq?: number | bigint | false | null; epoch?: number | null }): number;
	/**
	 * Send a message to a single connection with coalesce-by-key semantics.
	 *
	 * Each `(ws, key)` pair holds at most one pending message. If a newer
	 * `sendCoalesced` for the same `key` arrives before the previous frame
	 * drains to the wire, the older one is dropped in place: latest value
	 * wins. Insertion order is preserved across overwrites.
	 *
	 * Use for latest-value streams where intermediate values are noise -
	 * price ticks, cursor positions, presence state, typing indicators,
	 * scroll/scrub positions. For at-least-once delivery, use `send()` or
	 * `publish()` instead.
	 *
	 * Serialization is deferred to the actual flush, so a stream that
	 * overwrites the same `key` 1000 times before a single drain pays one
	 * `JSON.stringify`, not 1000.
	 *
	 * A send made from inside `toJSON` queues without recursively flushing.
	 * A newer value for the current key replaces it before its frame is sent.
	 *
	 * Topic and event names containing quotes, backslashes or control
	 * characters throw before queueing, leaving any pending value unchanged.
	 *
	 * The flush attempts immediately and again on every drain event.
	 * On backpressure or drop from the underlying socket, pumping stops
	 * and resumes when the connection drains. A value JSON cannot carry
	 * throws from this call when it flushes at once, as `send`
	 * does; one queued behind backpressure is dropped when it drains and
	 * reported as `ADAPTER-ERR-COALESCED-UNSERIALIZABLE` through the operational
	 * sink event `ws.send-coalesced.unserializable`. Register
	 * `setOperationalEventSink` from `svelte-adapter-ws/observability` to act
	 * on its connection requestId, bounded error and private key/topic/event
	 * references. Queued payload objects are not retained; identifier
	 * fields use private references and bounded error text is application-provided.
	 *
	 * @example
	 * ```js
	 * // In hooks.ws.js - cursor positions during a collaborative edit.
	 * // Each peer sees only the latest cursor for every other user;
	 * // intermediate positions are dropped under load.
	 * export function message(ws, { data, platform }) {
	 *   const msg = JSON.parse(Buffer.from(data).toString());
	 *   if (msg.event !== 'cursor') return;
	 *   const { docId, userId } = ws.getUserData();
	 *   for (const peer of getPeersOf(docId)) {
	 *     platform.sendCoalesced(peer, {
	 *       key: 'cursor:' + userId,
	 *       topic: 'doc:' + docId,
	 *       event: 'cursor',
	 *       data: { userId, x: msg.data.x, y: msg.data.y }
	 *     });
	 *   }
	 * }
	 * ```
	 *
	 * @param ws - The WebSocket connection.
	 * @param message - `{ key, topic, event, data }`. `key` identifies the
	 *   coalesce slot per connection; `topic`, `event`, `data` are the
	 *   envelope fields the client store understands.
	 */
	sendCoalesced(
		ws: PortableWebSocket<any>,
		message: { key: string; topic: string; event: string; data?: unknown }
	): void;
	/**
	 * Relay a latest-wins coalesced value across sibling worker threads without
	 * delivering to local connections on the calling worker.
	 */
	relayCoalesced(
		topic: string,
		event: string,
		data?: unknown,
		coalesceKey?: string | null,
		options?: {
			/**
			 * Called synchronously when this call commits, reporting whether the
			 * native cross-worker relay actually admitted the coalesced frame.
			 */
			onCommit?: (commit: RelayCoalescedCommit) => void;
		}
	): boolean;
	/**
	 * Send to every local connection whose userData the filter accepts, and
	 * return the number of connections the message was sent to.
	 * If the filter is not callable, an empty server warns and returns zero.
	 * With connections present, an invalid filter throws a TypeError.
	 */
	sendTo(filter: (userData: any) => boolean, topic: string, event: string, data?: unknown, options?: { compress?: boolean }): number;
	adviseReconnect(options?: { windowMs?: number; afterMs?: number; close?: boolean; filter?: (userData: any) => boolean; compress?: boolean }): number;
	readonly connections: number;
	/**
	 * A random id (a UUID string) shared by every worker of this process,
	 * worker respawns included, and different in every other process and after
	 * the process restarts. Single-process it is still present and stable for
	 * the process lifetime; `createTestServer` gives each server its own id, the
	 * cluster simulator (`svelte-adapter-ws/sim`) gives every worker of its
	 * simulated process one id derived from the seed, respawns included, and the
	 * dev server has one.
	 *
	 * It is not a secret and is safe to put on the wire. The intended use is an
	 * external fan-out (a Redis or Postgres bus) that lets the built-in cluster
	 * relay reach this process's workers: stamp outgoing messages with it and
	 * drop the incoming ones that carry this process's id and that the relay
	 * already delivered.
	 *
	 * In a multi-worker runtime, stamping `platform.processId` to drop local
	 * echoes is safe only for `{ seq: false }` (or `null`) publishes. Ordered
	 * streams with a positive authoritative `seq` require `{ seq, relay: false }`
	 * and external fan-out without the built-in relay. `onCommit` does not run
	 * when local egress refuses a publish, and nothing orders the built-in
	 * worker relay against an external bus, so an echo-dropping bus must forward
	 * only from `onCommit` (or deliver every remote frame through
	 * `platform.deliverReceived()` / `platform.deliverReceivedBatch()`).
	 *
	 * @example
	 * ```js
	 * import { threadId } from 'node:worker_threads';
	 *
	 * // Safe only for { seq: false } publishes forwarded from onCommit:
	 * platform.publish(topic, event, data, {
	 *   seq: false,
	 *   onCommit({ relayed }) {
	 *     bus.publish(channel, JSON.stringify({ origin: platform.processId, thread: threadId, relayed, topic, event, data }));
	 *   }
	 * });
	 * bus.on('message', (raw) => {
	 *   const msg = JSON.parse(raw);
	 *   // Skip our own publish, and one the built-in relay already brought here.
	 *   // `relayed` is false with one worker or a refused relay.
	 *   if (msg.origin === platform.processId && (msg.thread === threadId || msg.relayed)) return;
	 *   platform.deliverReceived(msg.topic, msg.event, msg.data, { seq: false });
	 * });
	 * ```
	 */
	readonly processId: string;
	readonly closedWsAborts: number;
	/**
	 * Per-category count of framework invariant violations on this worker,
	 * keyed by category string. The Map is live and owned by the runtime -
	 * read it, do not modify it. `introspect()` reports the same counts as a
	 * plain object.
	 */
	readonly assertions: ReadonlyMap<string, number>;
	introspect(): {
		connections: number;
		closedWsAborts: number;
		protection: 'normal' | 'elevated' | 'siege';
		maxPayloadLength: number;
		versions: RuntimeVersionInfo;
		pressure: {
			sampledAt: number | null;
			stale: boolean;
			active: boolean;
			reason: PressureSnapshot['reason'];
			inflightRequests: number;
			baseReason: PressureSnapshot['baseReason'];
			protection: PressureSnapshot['protection'];
			value: number;
			subscriberRatio: number;
			publishRate: number;
			memoryMB: number;
			maxBufferedBytes: number;
			backpressuredConnections: number;
			droppedFrames: number;
			droppedBytes: number;
			egress: {
				deliveries: number;
				bytes: number;
				refusedTopic: number;
				refusedTenant: number;
			};
		};
		assertions: Record<string, number>;
		diagnostics: {
			retained: number;
			recent: Array<{
				diagnosticId: string;
				kind: 'state-divergence';
				observedAt: number;
				complete: boolean;
				affectedStreamCount: number;
				evidenceTruncated: boolean;
			}>;
		};
	};
	diagnostic(diagnosticId: string): {
		diagnosticId: string;
		kind: 'state-divergence';
		epoch: number;
		observedAt: number;
		complete: boolean;
		evidenceTruncated: boolean;
		explainedBySequenceSummary: boolean;
		expectedWorkers: number;
		reportingWorkers: number;
		workers: Array<{
			threadId: number;
			role: 'majority' | 'minority';
			totalStreams: number;
			sampledStreams: number;
			truncated: boolean;
		}>;
		affectedStreams: Array<{
			streamId: string;
			classification: 'tail-sequence-gap' | 'stream-presence-mismatch';
			gapLowerBound: number | null;
			workers: Array<{
				threadId: number;
				role: 'majority' | 'minority';
				sequence: number | null;
			}>;
		}>;
	} | null;
	subscribers(topic: string): number;
	isWarmupRequest(request: Request): boolean;
	/**
	 * Whether this worker is ready for traffic, as `readinessCheckPath` answers
	 * it: `false` during `init` and the boot warmup, `true` while serving and
	 * `false` again once shutdown has begun.
	 *
	 * @example
	 * ```js
	 * // src/routes/readyz/+server.js, with readinessCheckPath: false
	 * export function GET({ platform }) {
	 *   return new Response(null, { status: platform.ready ? 200 : 503 });
	 * }
	 * ```
	 */
	readonly ready: boolean;
	forEachSubscriber(
		topic: string,
		fn: (ws: WebSocket<unknown>, userData: any) => void
	): void;
	readonly maxPayloadLength: number;
	bufferedAmount(ws: PortableWebSocket<any>): number;
	/**
	 * Runs the subscribe hook and joins the connection to the topic. Resolves to
	 * `null`, or to the reason of the refusal. Past 4096 unanswered calls on one
	 * connection it resolves to `'RATE_LIMITED'` until all of them are answered.
	 * Do not call it in a subscribe hook for the topic that hook is deciding,
	 * because it runs the hook again.
	 */
	subscribe(ws: PortableWebSocket<any>, topic: string): Promise<string | null>;
	/**
	 * Checks the application subscription hooks for a topic.
	 * With `requireGrant`, confirmed membership is required when wire authorization
	 * is armed, a prefix gate matches, or an exported hook lacks the observer opt-in.
	 * The adapter checks membership again when the hook settles.
	 * Past 4096 unanswered calls on one connection it resolves to `'RATE_LIMITED'`
	 * until all of them are answered.
	 *
	 * A plugin that puts connections on a channel of its own passes it as
	 * `tap`: `__name:` followed by `topic`. Confirmed membership of it then
	 * counts like that of the topic, before and after the hook. A name of
	 * another form, or for another topic, is ignored. When the answer depends on
	 * the channel alone, the call sets `tapOnly` on the options object: do not
	 * keep the connection on the channel longer than whoever put it there.
	 * Pass a new object with every call.
	 */
	checkSubscribe(
		ws: PortableWebSocket<any>,
		topic: string,
		options?: { requireGrant?: boolean; tap?: string; tapOnly?: boolean }
	): Promise<string | null>;
	/**
	 * Reads or sets the rule for subscriptions a client asks for. Arming, and a
	 * later change to strict, end the subscriptions clients already made that the
	 * new policy refuses. The client gets `subscribe-denied`.
	 */
	authorizeWireSubscribe(): 'legacy' | 'strict';
	authorizeWireSubscribe(mode: 'legacy' | 'strict'): 'legacy' | 'strict';
	/**
	 * Opt-in: ask `observer` once about every event published to a topic, before
	 * this worker sends it to the topic's subscribers. For metering application
	 * data. It covers `publish`, `batch`, `publishBatched`, `publishWire`,
	 * `publishWireBatch`, `publishGame`, `deliverReceived`,
	 * `deliverReceivedBatch` and events relayed from other workers, but not what
	 * is addressed to a connection, nor replay. An event without a subscriber on
	 * this worker is not asked about.
	 *
	 * A refused event is treated like one that nobody here is subscribed to: it
	 * is still relayed, and every worker asks its own observer. An observer that
	 * throws or returns anything else, such as a promise, refuses the event.
	 *
	 * Throws while another observer is installed. The returned function removes
	 * this one; deliveries it has already allowed are still settled.
	 */
	observeDelivery(observer: DeliveryObserver): () => void;
	/**
	 * Take a connection off a topic. Returns `true` and runs the `unsubscribe`
	 * hook when it was subscribed. A subscribe that still waits for its hook is
	 * canceled, which counts as a removal too.
	 *
	 * If the closed socket refuses the removal, this returns `false`, increments
	 * `platform.closedWsAborts` and skips the unsubscribe hook.
	 */
	unsubscribe(ws: PortableWebSocket<any>, topic: string): boolean;
	/**
	 * Authorize a connection to publish to `topic` via the client-driven relay
	 * (`game`) lane - the trusted server-side dual of `platform.subscribe`. Bind
	 * this at join, after the connection is authorized for the room.
	 *
	 * A client `game` frame carries NO topic; the server derives it from this
	 * binding, so a client can only publish to a room it was granted. A
	 * connection holds at most one publish binding (one room per socket); a
	 * second call re-binds to the new topic. This is the general
	 * publish-authorization primitive - a real-time game session is its first
	 * consumer, but any app can grant a client the right to publish to a room.
	 *
	 * The client sends `{ type: 'game', event, data, id? }`; the server stamps a
	 * monotonic per-room `seq` and fans `{ topic, event, data, seq, id? }` out to
	 * the room's other subscribers (the sender is excluded - it predicts locally
	 * from its own input). An ungranted or malformed frame is answered to the
	 * sender with `{ type: 'game-denied', reason, id? }`.
	 *
	 * Closed-WS safe: returns `false` (and bumps `platform.closedWsAborts`) if the
	 * socket has closed or is closing, otherwise binds and returns `true`. A topic
	 * `platform.subscribe` would refuse as `INVALID_TOPIC` (empty, over 256
	 * UTF-16 units, a quote, backslash, control character or unpaired
	 * surrogate) is not granted: the call returns `false` and binds nothing.
	 * Throws when the runtime has more than one I/O worker: this lane's sequencer
	 * is deliberately single-home. A clustered deployment may keep one I/O
	 * worker and use the remaining workers as compute workers, or supply an
	 * external authoritative room sequencer instead.
	 */
	grantPublish(ws: PortableWebSocket<any>, topic: string): boolean;
	/**
	 * Clear a connection's client-publish binding - the dual of `unsubscribe`,
	 * for session end. After this the connection's `game` frames are denied
	 * (`game-denied` `FORBIDDEN`) until re-granted. Idempotent: returns `true` if
	 * a binding was cleared, `false` if there was none (or the socket had closed).
	 */
	revokePublish(ws: PortableWebSocket<any>): boolean;
	publishGrant(ws: PortableWebSocket<any>): string | null;
	/** Excludes the sender during live delivery and recovery. The delivered count includes accepted and backpressured sends and excludes drops. */
	publishGame(
		senderWs: PortableWebSocket<any> | null,
		topic: string,
		event: string,
		data?: unknown,
		id?: number | string
	): { seq: number | null; delivered: number };
	readonly pressure: PressureSnapshot;
	readonly protection: 'normal' | 'elevated' | 'siege';
	/**
	 * The configured registry or the built-in registry created on first use.
	 * Register application instruments here before serving the first scrape.
	 */
	readonly metrics: MetricsRegistry;
	/**
	 * Attach a live `MetricsRegistry` to this worker at runtime, typically inside
	 * your `hooks.ws` `init({ platform })` hook.
	 *
	 * Use this instead of `WebSocketOptions.metrics` when your application owns
	 * a single shared metrics registry in its server module graph and does not
	 * want the build to bundle a second entry point for the metrics module. Every
	 * adapter counter, gauge, and optional histogram - including pre-hook upgrade
	 * refusals (`403` `bad_origin`, `429` `ip_rate_limit`, `503`
	 * `connection_capacity` / `deferred_overflow` / `over_capacity` / `siege`),
	 * transport RED metrics, and `platform.metricsSnapshot()` - binds to this
	 * registry immediately, and any pre-attach upgrade counts recorded during the
	 * boot window are replayed onto it.
	 *
	 * Reattaching the same registry is safe. You can replace the built-in
	 * registry until you register an application instrument on it. Replacing
	 * it after that, or replacing a configured registry, throws. A registry
	 * without `counter` and `gauge` factories raises a `TypeError`.
	 * Worker-local: call it from each worker's `init` hook in clustered mode.
	 *
	 * @example
	 * ```js
	 * // src/hooks.ws.js
	 * import { metrics } from '$lib/server/metrics.js';
	 *
	 * export function init({ platform }) {
	 *   platform.setMetrics(metrics);
	 * }
	 * ```
	 */
	setMetrics(registry: MetricsRegistry): void;
	/**
	 * Prometheus text merged across workers. Includes application instruments
	 * on the built-in registry. For an external registry only adapter samples
	 * are merged. This call creates the built-in registry if needed.
	 */
	metricsSnapshot(options?: { timeoutMs?: number }): Promise<string>;
	/** A listener that throws or rejects does not break the others; the error is logged. */
	onPressure(cb: (snapshot: PressureSnapshot) => void): () => void;
	/** A listener that throws or rejects does not break the others; the error is logged. */
	onPublishRate(cb: (events: TopicPublishRate[]) => void): () => void;
	topic(topic: string): TopicHelper;
	topicEpoch(topic: string): number;
	bumpTopicEpoch(topic: string): number;
	now(): number;
	monotonic(): number;
	hlc(): { wall: number; logical: number; nodeId: string };
	random: {
		float(): number;
		u32(): number;
		uuid(): string;
		bytes(n: number): Uint8Array;
	};
}

/**
 * Options accepted by `authenticateCookies.set()` and `.delete()`. Matches the
 * shape SvelteKit uses for `cookies.set()`.
 */
export interface CookieSerializeOptions {
	/** Required by `authenticateCookies.set()` and `.delete()`. */
	path: string;
	domain?: string;
	/** A finite Date; native UTC formatting ignores instance method overrides. */
	expires?: Date;
	/** In seconds. */
	maxAge?: number;
	/** Defaults to `true`. */
	httpOnly?: boolean;
	/** Defaults to `true`, except on plain HTTP at `localhost`. */
	secure?: boolean;
	partitioned?: boolean;
	/** Defaults to `'lax'`. Set to `false` to omit the attribute. */
	sameSite?: 'strict' | 'lax' | 'none' | boolean;
	/** Defaults to `true`. Set to `false` to skip URI-encoding the value. */
	encode?: boolean;
}

/**
 * SvelteKit-like cookies API available inside the `authenticate` hook.
 * Mutations via `.set()` and `.delete()` become `Set-Cookie` headers on the
 * HTTP response returned from the endpoint.
 */
export interface AuthenticateCookies {
	get(name: string): string | undefined;
	getAll(): Record<string, string>;
	set(name: string, value: string, options: CookieSerializeOptions): void;
	delete(name: string, options: CookieSerializeOptions): void;
}

/**
 * Context passed to the `upgrade` handler.
 */
export interface UpgradeContext {
	/** Request headers (all lowercase keys). */
	headers: Record<string, string>;
	/** Parsed cookies from the Cookie header. */
	cookies: Record<string, string>;
	/** The request URL path, including query string if present (e.g. '/ws?token=abc'). */
	url: string;
	/** Canonical client IP. Mapped IPv4 uses dotted decimal and IPv6 uses RFC 5952. */
	remoteAddress: string;
	/**
	 * Per-connection correlation id. Reads `X-Request-ID` from the upgrade
	 * request when present (sanitized; printable ASCII, max 128 chars), else
	 * a fresh UUID. Stamped once at upgrade and reused for every WS hook on
	 * this connection (`platform.requestId` matches in `open`, `message`,
	 * `subscribe`, `drain`, `close`, etc.).
	 */
	requestId: string;
	/** Validated W3C context active for this upgrade, or null when tracing is disabled. */
	traceContext: TraceContext | null;
}

/**
 * Context passed to the optional `authenticate` handler.
 *
 * `authenticate` runs as a normal HTTP POST before the WebSocket upgrade, so
 * any `Set-Cookie` headers from `cookies.set()` ride on a standard response
 * and work behind every proxy (unlike `Set-Cookie` on the 101 upgrade, which
 * Cloudflare Tunnel and some other strict edge proxies silently drop).
 */
export interface AuthenticateContext {
	/** The incoming request (standard `Request` object, with body). */
	request: Request;
	/** Request headers (all lowercase keys). */
	headers: Record<string, string>;
	/** SvelteKit-like cookies API. Mutations become Set-Cookie on the response. */
	cookies: AuthenticateCookies;
	/** The request URL path, including query string if present. */
	url: string;
	/** Canonical client IP, as in the upgrade hook. Honors `ADDRESS_HEADER` and `XFF_DEPTH`. */
	remoteAddress: string;
	/** Shorthand for returning `remoteAddress`. Matches the SvelteKit event shape. */
	getClientAddress: () => string;
	/** The platform API (publish, send, topic helpers, etc.). */
	platform: Platform;
}

/**
 * Context passed to the `open` handler.
 */
export interface OpenContext {
	/** The platform API - publish, send, topic helpers, etc. */
	platform: Platform;
	/**
	 * The exact `message` function mounted on the final handler object, captured
	 * before `open` runs and before any client frame is dispatched. `undefined`
	 * when the handler has no message hook.
	 *
	 * Composition layers can use this function's identity to select a fixed
	 * policy from their own registry without relying on `this` or a later message
	 * invocation. The attestation proves identity only: an unregistered wrapper
	 * does not inherit its delegate's policy and must fail closed when a fixed
	 * policy is required. The property is read-only on the context object.
	 *
	 * This same reference handles subsequent ordinary and decoded cursor messages
	 * on the connection, even if the handler object or a live export changes after
	 * open. Reading a throwing getter is contained as connection setup failure.
	 */
	readonly message?: WebSocketHandler<any>['message'];
}

/**
 * Context passed to the `drain` handler.
 */
export interface DrainContext {
	/** The platform API - publish, send, topic helpers, etc. */
	platform: Platform;
}

/**
 * Context passed to the `message` handler.
 */
export interface MessageContext {
	/** Raw message data, or UTF-8 JSON materialized on first read for a decoded compact cursor move. */
	data: ArrayBuffer;
	/** Whether the logical hook message is binary. Decoded compact cursor moves enter as JSON messages. */
	isBinary: boolean;
	/**
	 * The JSON-parsed envelope, when the adapter parsed the frame for
	 * control-message routing (subscribe / unsubscribe / hello / resume /
	 * reply / subscribe-batch) but no control type matched.
	 *
	 * Plugin-layer JSON envelope dispatchers (e.g. svelte-realtime's
	 * `createMessage({ onJsonMessage })`) consume this directly instead of
	 * re-running `TextDecoder + JSON.parse` on every frame. A decoded
	 * `cursor.move:1` frame also supplies its logical `{ type: 'cursor', topic, data }`
	 * envelope here, with `isBinary: false`.
	 *
	 * For ordinary frames, this is `undefined` when:
	 * - the frame is binary (`isBinary === true`), or
	 * - the frame did not start with `{"ty` (byte[3] !== 0x79), or
	 * - the frame was larger than 8 KiB, or
	 * - `JSON.parse` threw, or
	 * - the parsed value was not a plain object (null / array / primitive).
	 *
	 * The adapter's `websocket.maxPayloadLength` (default 1 MB) is the
	 * structural ceiling for frame size; this field adds no separate cap.
	 */
	msg?: any;
	/** The platform API - publish, send, topic helpers, etc. */
	platform: Platform;
}

/**
 * Context passed to the `close` handler.
 *
 * The `id` / `duration` / `messagesIn` / `messagesOut` / `bytesIn` /
 * `bytesOut` fields are populated only when a `close` hook is exported
 * - the adapter skips the per-connection counter bookkeeping otherwise
 * to keep the hot path zero-cost for stats-uninterested apps.
 */
export interface CloseContext {
	/** The WebSocket close code. */
	code: number;
	/** The close reason (as ArrayBuffer). */
	message: ArrayBuffer;
	/**
	 * True when the connection closed with code 4410, which the bundled client
	 * sends for `close({ leave: true })`: the user left on purpose, as opposed
	 * to a dropped network path or a page entering the back/forward cache
	 * (1000). It is the client's statement, so use it only to make a departure
	 * take effect sooner, never to grant anything. Whether per-user state may
	 * outlive this close is `mayHoldAfterClose(ctx)` from
	 * `svelte-adapter-ws/connection`.
	 */
	leave: boolean;
	/** Present only when the runtime issued this 1013 to recover a resume or relay gap. */
	recovery?: true;
	/** The platform API - publish, send, topic helpers, etc. */
	platform: Platform;
	/**
	 * Topics this connection was subscribed to via the client store's
	 * subscribe/unsubscribe protocol. Does not include topics subscribed
	 * via manual `ws.subscribe()` calls in server hooks.
	 */
	subscriptions: Set<string>;
	/**
	 * Per-connection session id, the same UUID announced to the client
	 * in the `welcome` envelope. Useful for correlating server logs with
	 * a specific socket lifecycle.
	 */
	id?: string;
	/** Connection lifetime in milliseconds (open -> close). */
	duration?: number;
	/** Count of incoming messages from the client over the connection. */
	messagesIn?: number;
	/**
	 * Count of direct outgoing messages to this specific connection
	 * (welcome, subscribe acks, replies, `platform.send`,
	 * `platform.sendCoalesced`, matched `platform.sendTo`).
	 *
	 * Topic-broadcast `platform.publish()` fan-out is **not** counted:
	 * one dispatch writes the same frame to the topic's subscriber set,
	 * and charging every recipient would put a per-subscriber accounting
	 * pass on the broadcast hot path. For aggregate publish-rate pressure
	 * use `platform.pressure.publishRate` instead.
	 */
	messagesOut?: number;
	/** Total bytes received over the connection. */
	bytesIn?: number;
	/**
	 * Total sent directly to this connection (same caveat as `messagesOut`):
	 * binary frames in bytes, text frames in UTF-16 code units - the `length`
	 * JavaScript reports, which equals the UTF-8 byte count for ASCII and
	 * undercounts non-ASCII text. An exact UTF-8 count costs a scan of every
	 * frame on every send, which this per-send stat does not pay; the same unit
	 * `topicPublishBytesPerSec` uses.
	 */
	bytesOut?: number;
}

/**
 * Context passed to the subscription hooks.
 */
export interface SubscribeContext {
	/** The platform API - publish, send, topic helpers, etc. */
	platform: Platform;
	/** The original wire topic passed to a single-topic authorization hook. */
	wireTopic?: string;
	/** Original wire topics in the same order as the batch's logical topics, when supplied. */
	wireTopics?: readonly string[];
	/** Observer authorization check. Skip joins and other subscription side effects. */
	authorizationOnly?: true;
}

/**
 * Canonical reasons for a `subscribe-denied` ack. The `subscribe` hook
 * may return any of these strings, or any other string (forwarded
 * verbatim to the client). The framework also emits `'INVALID_TOPIC'`
 * automatically when a client sends a malformed topic.
 *
 * - `'UNAUTHENTICATED'` - no valid session / user identity.
 * - `'FORBIDDEN'` - user is identified but not authorised for the topic.
 * - `'INVALID_TOPIC'` - topic failed wire-protocol validation
 *   (length / control chars). Emitted by the framework, not the hook.
 * - `'INTERNAL_ERROR'` - the subscribe or subscribeBatch hook threw or
 *   rejected. Clients can opt into bounded retries with
 *   `retryDenied: ['INTERNAL_ERROR']`.
 * - `'RATE_LIMITED'` - a per-connection subscribe bound tripped. Emitted by
 *   the framework for the landed-subscription cap, and for the in-flight
 *   authorization cap - the count of attempts currently parked in their
 *   (possibly async) hook await; an attempt refused there never reaches the
 *   hook. Hooks may also return it for their own rate policies. Settled
 *   attempts free the in-flight budget, and the stock client re-sends a
 *   topic refused for this reason on a short jittered delay, so the
 *   condition resolves without application code.
 */
export type SubscribeDenialReason =
	| 'UNAUTHENTICATED'
	| 'FORBIDDEN'
	| 'INVALID_TOPIC'
	| 'INTERNAL_ERROR'
	| 'RATE_LIMITED';

/**
 * The client-driven relay lane (the `game` lane; see `platform.grantPublish`).
 *
 * Client -> server: `{ type: 'game', event, data, id? }`. There is NO
 * client-supplied topic - the server derives it from the connection's publish
 * grant, so a client can never publish to a room it was not granted. `event` is
 * a string; `data` is arbitrary JSON; `id` is an optional client-chosen input
 * id (finite number or string) echoed to the other receivers for input ordering /
 * prediction-reconcile.
 *
 * Server -> the room (fan-out): the standard `{ topic, event, data, seq }`
 * envelope with `id` echoed when the sender supplied one. The SENDER is excluded
 * (it already holds its own input and predicts locally). `seq` is a monotonic
 * per-room counter stamped by the home worker.
 *
 * Server -> the sender, on an ungranted or malformed frame:
 * `{ type: 'game-denied', reason, id? }` (a valid `id` is echoed when present).
 */
export interface GameFrame {
	type: 'game';
	event: string;
	data?: unknown;
	id?: number | string;
}

/**
 * The `game-denied` ack sent back to the SENDER of a rejected `game` frame.
 *
 * - `'FORBIDDEN'` - the connection holds no publish grant (never granted, or
 *   revoked). Grant one with `platform.grantPublish(ws, topic)`.
 * - `'INVALID'` - a supplied id must be a finite number or a string. An invalid
 *   id is omitted from the denial. A granted frame also receives this denial if
 *   its payload cannot be serialized or its event is not a valid string name
 *   (empty, over 256 UTF-16 code units, or containing a quote, backslash, code
 *   unit below U+0020 or unpaired surrogate), and without an `id` if it is a
 *   binary frame of 8,192 bytes or more, or one whose shapes repeat more than
 *   262,144 letters of property names. No room seq is consumed.
 */
export type GameDenialReason = 'FORBIDDEN' | 'INVALID';

export interface GameDeniedFrame {
	type: 'game-denied';
	reason: GameDenialReason;
	id?: number | string;
}

/**
 * Context passed to the `resume` handler.
 *
 * Fired when a reconnecting client presents the session id from its
 * previous connection plus the per-topic seq numbers it last saw. Use
 * this to fill the disconnect gap, typically by calling
 * `replay.replay(ws, topic, sinceSeq, platform)` per entry.
 */
export interface ResumeContext {
	/**
	 * On the whole-session `resume` frame, the session id the client presents
	 * from the welcome envelope of its previous connection; on a resubscribe
	 * carrying `recover`, this connection's own session id. A presented id is
	 * not verified: use it to correlate sessions, never as an identity or an
	 * authorization.
	 */
	sessionId: string;
	/**
	 * Highest seq the client saw per topic before disconnecting. Topics
	 * the client never received a message for are absent. Pass each
	 * `(topic, sinceSeq)` to your replay buffer.
	 *
	 * The topics are named by the client. On a resubscribe carrying
	 * `recover`, each has passed that subscribe's authorization; that includes
	 * a subscribe recovering a topic a whole-session frame deferred to it. On
	 * the whole-session `resume` frame, which subscribes nothing, offsets are
	 * non-negative safe integers. Each topic is held by the connection or,
	 * with no authorization in force (both `subscribe` and `subscribeBatch`
	 * exports are falsy and `authorizeWireSubscribe`
	 * off), any well-formed topic other than a plugin channel such as
	 * `__group:*` it does not hold. Under an authorization the other topics
	 * are kept: the next subscribe frame naming one takes it, and recovers it
	 * only when that frame carries a `ref` and no `recover` field and is
	 * allowed (a `RATE_LIMITED` or `BATCH_OVERFLOW` refusal leaves it kept for
	 * the retry); your subscribe hook is not run for the frame. A refused topic is absent here and the client was told
	 * (`__replay:{topic}` `denied` on the whole-session frame,
	 * `subscribe-denied` on a resubscribe).
	 */
	lastSeenSeqs: Record<string, number>;
	/**
	 * Integer generation the client last saw per topic, for topics also in
	 * `lastSeenSeqs`. An unusable generation is omitted while its valid offset
	 * remains in `lastSeenSeqs`. Compare each to `platform.topicEpoch(topic)`: on a
	 * match the client's offset is valid and you gap-fill as usual; on a
	 * mismatch the topic's seq space reset since the client last saw it
	 * (a restart, or a per-topic authority bump), so re-read it from the
	 * source of truth instead of replaying a reset space against a stale
	 * offset. Absent (the field omitted on the wire) for a client that
	 * never received an epoch; absence is treated as a match.
	 */
	lastSeenEpochs?: Record<string, number>;
	/** The platform API - publish, send, topic helpers, etc. */
	platform: Platform;
}

// Keep the synchronous signature separate so callbacks with an ignored
// return value (such as the revocation registry's boolean open) still fit.
type SocketHook<UserData, Context> =
	| ((ws: WebSocket<UserData>, ctx: Context) => void)
	| ((ws: WebSocket<UserData>, ctx: Context) => Promise<void>);

/**
 * Shape of the user's WebSocket handler module.
 *
 * Create a file (e.g. `src/lib/server/websocket.js`) and export any
 * of these functions. All are optional - the built-in handler already
 * handles subscribe/unsubscribe for the client store.
 *
 * Every hook receives `(ws, context)` where context always includes `platform`
 * plus any hook-specific fields. This gives you full access to publish, send,
 * and topic helpers directly in your WebSocket hooks.
 *
 * @example
 * ```js
 * // src/hooks.ws.js - auto-discovered, no config needed
 *
 * export async function upgrade({ cookies }) {
 *   if (!cookies.session_id) return false; // reject with 401
 *   const user = await validateSession(cookies.session_id);
 *   if (!user) return false;
 *   return { userId: user.id }; // attach data to socket
 * }
 *
 * export function open(ws, { platform }) {
 *   // Clients behind an upgrade hook can join only the topics granted here
 *   platform.subscribe(ws, `user:${ws.getUserData().userId}`);
 *   platform.topic('users').increment();
 * }
 *
 * export function close(ws, { platform }) {
 *   platform.topic('users').decrement();
 * }
 * ```
 */
export interface WebSocketHandler<UserData = unknown> {
	/**
	 * Optional HTTP preflight that runs before the WebSocket upgrade.
	 *
	 * Recommended for any flow that needs to refresh a session cookie on WS
	 * connect. Returning cookies from this hook goes out via a standard HTTP
	 * response, which works behind every proxy. Setting `Set-Cookie` on the
	 * 101 upgrade response (via `upgradeResponse()`) is silently dropped by
	 * Cloudflare Tunnel and some other strict edge proxies.
	 *
	 * Triggered by the client store via `connect({ auth: true })`, which
	 * POSTs to `/__ws/auth` (configurable via `websocket.authPath`) before
	 * opening every WebSocket - including after reconnects.
	 *
	 * Return values:
	 * - `undefined` / `void` - success, responds 204 with any cookies set via `cookies.set()`.
	 * - `false` - respond 401 Unauthorized.
	 * - `Response` - use the returned response directly; any `cookies.set()` calls are merged in.
	 *
	 * May be async.
	 *
	 * @example
	 * ```js
	 * export function authenticate({ cookies }) {
	 *   const session = validateSessionToken(cookies.get('session'));
	 *   if (!session) return false;
	 *   cookies.set('session', renewSession(session), {
	 *     httpOnly: true, secure: true, sameSite: 'lax', path: '/', maxAge: 60 * 60 * 24 * 7
	 *   });
	 * }
	 * ```
	 */
	authenticate?: (ctx: AuthenticateContext) =>
		| Response | false | void
		| Promise<Response | false | void>;

	/**
	 * Called once after the listen socket is bound and before any
	 * `upgrade` / `open` / `message` hooks fire. Use this to capture
	 * `platform` at boot time - the canonical entry point for cron
	 * registration, warmup tasks, scheduled metrics dumps, external
	 * pubsub bridge setup, or any "I need platform before the first
	 * connection" pattern.
	 *
	 * Async-allowed. The adapter awaits the returned promise before
	 * `start()` resolves (production) or `createTestServer()` resolves
	 * (test harness). Connections accepted at the kernel level during a
	 * slow async init queue until init resolves - but `open` / `message`
	 * hooks for those queued connections may run concurrently with the
	 * tail of init's execution. For most "capture platform" patterns the
	 * race is harmless (writes are idempotent); use synchronous init or
	 * an app-level ready-gate if strict ordering matters.
	 *
	 * **Per-worker firing in clustered mode.** Each worker process calls
	 * `start()` and fires `init` independently. An app running with N
	 * workers will see N `init` calls - one per worker. Do not assume
	 * singleton semantics; if you need a singleton (e.g. a single cron
	 * publisher across the cluster), layer leader election on top.
	 *
	 * Throws re-throw to the caller: boot failure should be loud. The
	 * `start()` promise rejects, the index.js entrypoint logs it, and the
	 * process crashes - which is the right behavior for a server that
	 * cannot complete its boot work.
	 *
	 * **A stop meanwhile.** On `SIGTERM` or `SIGINT` the built server waits up
	 * to 5 seconds for a running `init`, at most half of `SHUTDOWN_TIMEOUT`, and
	 * then stops without it. `shutdown` and `dispose` do not run then. Register
	 * the cleanup of what `init` has already opened with `onShutdown()` from
	 * `svelte-adapter-ws/shutdown`: it also runs when `init` never finishes.
	 *
	 * @example
	 * ```js
	 * // hooks.ws.js
	 * let ticks = 0;
	 * let timer;
	 *
	 * export function init({ platform }) {
	 *   // Publish without waiting for the first WebSocket connection. Every worker
	 *   // runs this timer, for its own connections only.
	 *   timer = setInterval(() => {
	 *     platform.publish('clock', 'tick', ++ticks, { relay: false, seq: false });
	 *   }, 1000);
	 * }
	 * ```
	 *
	 * An app with svelte-realtime exports the `init` and `shutdown` that its
	 * `realtime()` returns, and calls them from its own hook when it needs both.
	 *
	 * **`workerData`** is whatever the `websocket.primaryInit` module returned,
	 * replayed identically to every worker (and every respawn) - the cross-worker
	 * shared memory (a `SharedArrayBuffer`, rings, a `MessagePort`) seeded once in
	 * the primary thread before any worker spawned. It is `null` in single-process
	 * mode and when no `primaryInit` is configured. A dedicated compute worker
	 * (`websocket.workers.compute`) also fires `init` with `workerData` but never
	 * binds a listen socket.
	 */
	init?: (ctx: { platform: Platform; workerData: any }) => void | Promise<void>;

	/**
	 * Called once during graceful shutdown, before the listen socket is
	 * closed and before existing WebSocket connections are kicked. Not called
	 * when `init` has not finished or has thrown. Use
	 * this for app-level teardown that needs `platform` - cron drain,
	 * last metrics dump, external pubsub bridge teardown, queue flush.
	 *
	 * Async-allowed, and awaited before the listen socket closes - but only
	 * until the shutdown budget is spent. `SHUTDOWN_TIMEOUT` (seconds,
	 * default `30`) bounds the whole shutdown sequence, this hook included:
	 * when it expires the adapter logs that the hook did not settle and
	 * closes anyway. The hook itself is not interrupted (user code cannot
	 * be), it simply stops holding the close path, so work still running
	 * past that point may be lost. `SHUTDOWN_TIMEOUT=0` is the no-budget
	 * spelling: the await is unbounded and a wedged hook holds the process
	 * until something kills it.
	 *
	 * Throws are logged and ignored: shutdown is best-effort and the
	 * adapter cannot refuse to stop. If your teardown is strictly required,
	 * surface its failure via your own logging / alerting before the
	 * adapter logs it.
	 *
	 * The context carries the budget so a hook can honour it rather than be
	 * cut off by it:
	 *
	 * - `reason` - what started the shutdown (`'SIGTERM'`, `'SIGINT'`, or
	 *   `'shutdown'` for a programmatic close).
	 * - `signal` - aborts when the budget is spent, so a flush can stop
	 *   cleanly at a consistent point. `null` when no budget is configured.
	 * - `deadline` - wall-clock epoch ms the budget expires at, to compare
	 *   against your own `Date.now()`. `null` when no budget is configured.
	 *
	 * The three budget fields are OPTIONAL because one surface does not have
	 * them: the `vite dev` plugin fires this hook with `platform` alone. A
	 * dev server has no shutdown budget to report, so read them with a
	 * default (`signal ?? null`) if your hook must also run under dev. The
	 * built server and `createTestServer` both pass all four.
	 *
	 * Per-worker firing in clustered mode, same as `init`. Each worker
	 * fires `shutdown` independently when it receives the shutdown signal.
	 *
	 * @example
	 * ```js
	 * // hooks.ws.js
	 * import { writeFile } from 'node:fs/promises';
	 *
	 * // With the `init` example above.
	 * export async function shutdown({ signal }) {
	 *   clearInterval(timer);
	 *   // The last write gives up when the shutdown budget is spent.
	 *   await writeFile('ticks.txt', String(ticks), { signal: signal ?? undefined });
	 * }
	 * ```
	 */
	shutdown?: (ctx: {
		platform: Platform;
		reason?: string | null;
		signal?: AbortSignal | null;
		deadline?: number | null;
		/** Set when the handler exports `dispose`: leave that part to it. */
		deferDispose?: true;
	}) => void | Promise<void>;

	/**
	 * Called once after `shutdown`, when every `close` hook has finished, with the
	 * promise it returned, and the requests in flight are done, before the
	 * `sveltekit:shutdown` listeners.
	 * Use it for what those still need: a message bus, a presence registry, a
	 * store of sessions. Same context, budget and error handling as `shutdown`.
	 *
	 * With this export the context of `shutdown` carries `deferDispose: true`.
	 */
	dispose?: (ctx: {
		platform: Platform;
		reason?: string | null;
		signal?: AbortSignal | null;
		deadline?: number | null;
	}) => void | Promise<void>;

	/**
	 * Called during the HTTP upgrade handshake.
	 *
	 * - Return an object to accept - it becomes `ws.getUserData()`.
	 * - Return `upgradeResponse()` directly to set handshake headers. A plain object's `__upgradeResponse` key is ordinary user data.
	 * - Return `false` to reject with 401.
	 * - `null`, `undefined`, `0`, `NaN` and `''` reject with 401 as well, bare or as the user data of `upgradeResponse()`. They are what a lookup that found nobody answers. Return `{}` to accept a visitor without user data.
	 * - Return a `Response` to reject with its status, headers and body. The connection is never opened, whatever the status.
	 * - Throw, or return an `Error`, to reject with 500.
	 * - Omit this export to accept all connections with `{}` as user data.
	 *
	 * May be async.
	 */
	upgrade?: (ctx: UpgradeContext) =>
		| UserData | false | Response
		| ReturnType<typeof upgradeResponse<UserData>>
		| Promise<UserData | false | Response | ReturnType<typeof upgradeResponse<UserData>>>;

	/**
	 * Resolve who traffic on a connection is accounted to.
	 *
	 * Called exactly once per connection at open, BEFORE the `open` hook, with
	 * the connection's `ws.getUserData()` - the server-trusted identity the
	 * `upgrade` hook established. The result is validated, frozen, stored for
	 * the connection's life, and read back via `attribution(ws)` from
	 * `svelte-adapter-ws/connection`; the bundled ratelimit plugin reads its
	 * `tenantId` when no `tenant` resolver of its own is configured.
	 *
	 * MUST be synchronous - it runs inside the open callback, ahead of every
	 * hook that needs the answer. Resolve identity itself in the async-capable
	 * `upgrade` hook; derive the attribution from userData here.
	 *
	 * Fail-closed: a throwing resolver, a promise, a misshaped result, or an
	 * id outside `[a-zA-Z0-9_-]` / 64 chars refuses the connection at open
	 * (close code 1008) with one logged error line, rather than admitting it
	 * unattributed. Returning `null` / `undefined` (or omitting the export)
	 * means unattributed and is always accepted.
	 */
	attribution?: (user: UserData) => Attribution | null | undefined;

	/**
	 * Resolve the tenant a server-side publish on `topic` is charged to, for
	 * the `websocket.egress` tenant ceilings. This is how a framework's topic
	 * namespace convention (svelte-realtime's `@t/<id>/` prefix, for one)
	 * plugs into the egress budget without the adapter hardcoding any topic
	 * grammar.
	 *
	 * MUST be a pure synchronous function of the topic string - its answers
	 * are memoized. Return a tenant id under the shared attribution rule
	 * (`[a-zA-Z0-9_-]`, 1-64 chars) or `null` / `undefined` for an
	 * unattributed topic. Fail-closed on defects: an invalid id or a throwing
	 * resolver charges the publish UNATTRIBUTED (never a mangled key) and
	 * reports `ADAPTER-ERR-EGRESS-TENANT-RESOLVER` once per worker; a defined
	 * non-function export refuses startup outright.
	 *
	 * Not consulted on the client-relay game lane, where the SENDER's frozen
	 * `attribution` tenant id is the charged tenant. The ledger keys tenants
	 * only - `principalId` rides the attribution object for the inbound
	 * limiter surfaces, because per-principal budgets are the inbound rate
	 * limiter's job while egress budgets are tenant fair-share.
	 */
	egressTenantOf?: (topic: string) => string | null | undefined;

	/**
	 * Called when a WebSocket connection is established. A throw, or a
	 * returned promise that rejects, closes this connection with 1011 and is
	 * logged as `ADAPTER-ERR-OPEN-HOOK`; other connections are unaffected.
	 */
	open?: SocketHook<UserData, OpenContext>;

	/**
	 * Called when a message is received.
	 *
	 * **Note:** subscribe/unsubscribe messages from the client store are
	 * handled automatically before this is called. You only need this for
	 * custom application-level messages.
	 *
	 * A throw, or a returned promise that rejects, closes this connection with
	 * 1011 and is logged as `ADAPTER-ERR-MESSAGE-HOOK`.
	 */
	message?: SocketHook<UserData, MessageContext>;

	/**
	 * Called when a client tries to subscribe to a topic.
	 *
	 * **Wire-level scope only.** This hook fires when a client sends a
	 * `{type:'subscribe'}` (or `{type:'subscribe-batch'}`) wire frame.
	 * Server-side code that calls `ws.subscribe(topic)` directly bypasses
	 * this hook - a subscribe on the socket handle is not intercepted. Frameworks
	 * and plugins that subscribe a connection on the user's behalf
	 * (RPC handlers, integration layers) must route through
	 * `platform.subscribe(ws, topic)` to inherit this gate. Otherwise the
	 * loader / RPC response runs and any data fans out before the
	 * client's eventual wire-level subscribe is denied.
	 *
	 * Return values:
	 * - `false` - deny with the default reason `'FORBIDDEN'`.
	 * - A string - deny with that string as the reason. The framework
	 *   recognises `'UNAUTHENTICATED'`, `'FORBIDDEN'`, `'INVALID_TOPIC'`,
	 *   `'INTERNAL_ERROR'` and `'RATE_LIMITED'` as the canonical codes. Other
	 *   strings are forwarded verbatim to the client.
	 * - `true`, `null`, `undefined` or no return - allow.
	 * - Anything else, such as a number, an object, a `Response` or an `Error` -
	 *   deny with `'INTERNAL_ERROR'` and report the type of the answer.
	 *
	 * Without a `subscribe` or `subscribeBatch` export, connections accepted by
	 * an `upgrade` hook need a server grant for each topic, unless
	 * `authorizeWireSubscribe` says otherwise. Other connections may subscribe
	 * to any non-system topic.
	 *
	 * May be async: the returned promise is awaited before the value is
	 * inspected, so `async () => false` denies just like `() => false`,
	 * and a rejection denies with `'INTERNAL_ERROR'` exactly like a throw.
	 *
	 * When the client supplied a `ref` with its subscribe op, the
	 * server emits a `{type:'subscribed', topic, ref}` ack on accept or
	 * a `{type:'subscribe-denied', topic, ref, reason}` ack on deny.
	 * Old clients that send subscribe without a `ref` get no ack
	 * (silent allow / silent deny, as before).
	 *
	 * @example
	 * ```js
	 * export function subscribe(ws, topic, { platform }) {
	 *   const { role, userId } = ws.getUserData();
	 *   if (!userId) return 'UNAUTHENTICATED';
	 *   if (topic === `user:${userId}`) return true;
	 *   if (topic === 'admin' && role === 'admin') return true;
	 *   return 'FORBIDDEN'; // every topic this hook does not know
	 * }
	 * ```
	 */
	subscribe?: (ws: WebSocket<UserData>, topic: string, ctx: SubscribeContext) =>
		| boolean | null | void | SubscribeDenialReason | string
		| Promise<boolean | null | void | SubscribeDenialReason | string>;

	/**
	 * Optional batch variant of `subscribe`. Called once when a client
	 * sends a `subscribe-batch` frame (typically on reconnect, where
	 * the client resubscribes to every topic it had before in a single
	 * message). Use this to authorise N topics with one DB query
	 * instead of N.
	 *
	 * **Wire-level scope only.** Same caveat as `subscribe`: server-side
	 * code that calls `ws.subscribe(topic)` directly does not pass through
	 * this hook. Frameworks subscribing on the user's behalf must route
	 * through `platform.subscribe(ws, topic)` - one call per topic, the
	 * per-topic `subscribe` hook fires for each. This hook is exclusively
	 * the optimization point for client-initiated bulk authorization.
	 *
	 * Receives the set of pre-validated topics (already filtered for
	 * `INVALID_TOPIC`) and returns a record mapping the topics you
	 * want to deny to a reason. Use:
	 *
	 * - `false` -> deny with the default reason `'FORBIDDEN'`.
	 * - A string -> deny with that string as the reason. Canonical
	 *   codes are `'UNAUTHENTICATED'`, `'FORBIDDEN'`, `'INVALID_TOPIC'`,
	 *   `'INTERNAL_ERROR'` and `'RATE_LIMITED'`. Other strings are forwarded
	 *   verbatim to the client.
	 * - Omit a topic, or give it `true`, `null` or `undefined` -> allow.
	 * - Any other value, such as a number, an object or a promise -> deny
	 *   with `'INTERNAL_ERROR'`.
	 *
	 * Returning `undefined`, `null` or `{}` from the hook means "allow
	 * everything". Any other answer that is not a plain object, such as
	 * `false`, a string, an array or a `Map`, denies the whole batch with
	 * `'INTERNAL_ERROR'`. May be async: the returned promise is awaited before
	 * its entries are read, and a rejection denies the whole batch with
	 * `'INTERNAL_ERROR'` exactly like a throw.
	 *
	 * If you do not export this hook, the per-topic `subscribe` hook
	 * is called once per topic in the batch (unchanged behaviour).
	 *
	 * @example
	 * ```js
	 * export async function subscribeBatch(ws, topics, { platform }) {
	 *   const { userId } = ws.getUserData();
	 *   const allowed = await db.allowedTopics(userId, topics);
	 *   const allowedSet = new Set(allowed);
	 *   const denials = {};
	 *   for (const topic of topics) {
	 *     if (!allowedSet.has(topic)) denials[topic] = 'FORBIDDEN';
	 *   }
	 *   return denials;
	 * }
	 * ```
	 */
	subscribeBatch?: (
		ws: WebSocket<UserData>,
		topics: string[],
		ctx: SubscribeContext
	) =>
		| Record<string, boolean | null | undefined | SubscribeDenialReason | string> | null | void
		| Promise<Record<string, boolean | null | undefined | SubscribeDenialReason | string> | null | void>;

	/**
	 * Called with the wire topic when a client unsubscribes (ref count reached zero).
	 *
	 * Use this to clean up per-topic state like presence or group membership
	 * without waiting for the socket to close. It also runs when the subscribe
	 * hook admitted a topic and the adapter then refused it with
	 * `'RATE_LIMITED'`, because the connection had no subscription left, and a
	 * second time once an async subscribe hook has finished for a topic that was
	 * unsubscribed meanwhile.
	 *
	 * Fire-and-forget, unlike `subscribe`: the adapter neither awaits nor
	 * tracks a returned promise, so nothing bounds work suspended in one. A
	 * throw, or the rejection of a promise the hook returned, is contained and
	 * reported once as `ADAPTER-ERR-UNSUBSCRIBE-HOOK` with the topic and the
	 * connection's request id; the connection and its remaining subscriptions
	 * are unaffected. Cleanup that must finish before the socket is reused
	 * needs its own owner inside the hook.
	 */
	unsubscribe?: (ws: WebSocket<UserData>, topic: string, ctx: SubscribeContext) => void | Promise<void>;

	/**
	 * Called when the connection's send buffer drains (buffered data was
	 * written; check `ws.getBufferedAmount()` for what is left). Use this for
	 * flow control when sending large or frequent messages. A
	 * throw, or a returned promise that rejects, closes this connection with
	 * 1011 and is logged as `ADAPTER-ERR-DRAIN-HOOK`.
	 */
	drain?: SocketHook<UserData, DrainContext>;

	/**
	 * Called when a reconnecting client presents a previous session id and
	 * the per-topic sequence numbers it last saw. Use this to fill the gap
	 * caused by the disconnect window, typically by calling
	 * `replay.replay(ws, topic, sinceSeq, platform)` from the replay plugin
	 * for each topic the client cares about.
	 *
	 * If you do not export this hook, reconnects still work; the client
	 * just falls through to live mode without a gap fill (same as a cold
	 * connect). Wire it up only when your app needs in-flight events that
	 * landed during a brief network blip.
	 *
	 * The `lastSeenSeqs` object keys are topic names, values are the
	 * highest `seq` the client received before disconnect. Topics the
	 * client never received a message for are absent. The client names
	 * these topics, and the server has already decided which of them this
	 * connection may read before calling this hook (see
	 * `ResumeContext.lastSeenSeqs`). A whole-session `resume` with no eligible
	 * offsets receives a `resumed` acknowledgment without calling the hook.
	 *
	 * The hook may be async. On a resubscribe carrying `recover`, while it runs
	 * the server buffers any live frame published to a recovering topic and
	 * flushes it once the connection goes live, so a message that lands
	 * mid-resume is never lost. On the whole-session frame a topic may already
	 * be live and nothing is held back, so the client orders by `seq`. Return the highest
	 * `seq` you delivered per topic - a `{ [topic]: seq }` map, or a bare number
	 * for a single-topic resume - and the server de-duplicates those buffered
	 * frames against it exactly. Return nothing and they are still delivered, but
	 * a frame from the narrow window between the buffer opening and your backend
	 * read may arrive twice (at-least-once) instead of exactly once.
	 *
	 * @example
	 * ```js
	 * import { createReplay } from 'svelte-adapter-ws/plugins/replay';
	 * const replay = createReplay({ size: 500 });
	 *
	 * export function resume(ws, { lastSeenSeqs, platform }) {
	 *   for (const [topic, sinceSeq] of Object.entries(lastSeenSeqs)) {
	 *     replay.replay(ws, topic, sinceSeq, platform);
	 *   }
	 * }
	 * ```
	 *
	 * @example
	 * ```js
	 * // Exact de-dup: report the highest seq delivered per topic.
	 * export async function resume(ws, { lastSeenSeqs, platform }) {
	 *   const covered = {};
	 *   for (const [topic, sinceSeq] of Object.entries(lastSeenSeqs)) {
	 *     covered[topic] = await myBackend.replay(ws, topic, sinceSeq, platform);
	 *   }
	 *   return covered;
	 * }
	 * ```
	 */
	resume?: (ws: WebSocket<UserData>, ctx: ResumeContext) =>
		void | Record<string, number> | number | Promise<void | Record<string, number> | number>;

	/**
	 * Called when the connection closes. A throw, or a returned promise that
	 * rejects, is logged as `ADAPTER-ERR-CLOSE-HOOK`; the adapter's own cleanup
	 * for the connection still runs.
	 */
	close?: SocketHook<UserData, CloseContext>;
}

export default function adapter(options?: AdapterOptions): Adapter;

/**
 * Live context passed to a custom `waitingRoom.template`. All numeric fields
 * are UX estimates surfaced for the holding page, never an admission input.
 */
export interface WaitingRoomContext {
	/** Polls seen in the last poll interval (a UX estimate, not an admission input). */
	queueDepth: number;
	/** Rolling drain-rate estimate in seconds (a UX estimate). */
	estimatedSeconds: number;
	/** Configured page poll cadence in ms. */
	pollIntervalMs: number;
	/** Configured base for the jittered Retry-After in seconds. */
	retryAfterSeconds: number;
	/** The poll endpoint path the page should fetch. */
	admitCheckPath: string;
	/** Configured application name, or an empty string when omitted. */
	appName: string;
	/** Configured service-status URL, or an empty string when omitted. */
	statusUrl: string;
	/** Configured support URL, or an empty string when omitted. */
	supportUrl: string;
	/** Configured incident reference, or an empty string when omitted. */
	incidentId: string;
}

/** Synchronous request facade passed to a waiting-room renderer module. */
export interface WaitingRoomRequestContext {
	/** Uppercase request method. */
	readonly method: string;
	/** Path plus query string for the holding-page request. */
	readonly url: string;
	/** Case-insensitive request-header lookup; absent headers return `null`. */
	readonly headers: {
		get(name: string): string | null;
	};
}

/** Per-request context passed to a locale-aware waiting-room renderer. */
export interface WaitingRoomRendererContext extends WaitingRoomContext {
	readonly request: WaitingRoomRequestContext;
}

/**
 * One accessible document baseline for every custom waiting path.
 *
 * At runtime `body` is parsed and validated for a doctype; valid
 * `html[lang]` and `html[dir]`; non-empty title and body; exposed main
 * landmark and non-empty status live region; and an exposed enabled named recovery
 * control or non-empty safe link. Comments and hidden, inert, template, script,
 * and style subtrees cannot satisfy the contract. Renderer `lang` and
 * `dir` are authoritative and are applied before that validation.
 */
export interface AccessibleWaitingDocument {
	/**
	 * A full HTML document containing an `<html>` element. This is trusted
	 * application HTML; escape every request/configuration value you interpolate.
	 */
	body: string;
	/** Valid BCP 47 language tag; emitted as `Content-Language` and `html[lang]`. */
	lang: string;
	/** Document direction; emitted as `html[dir]`. */
	dir: 'ltr' | 'rtl' | 'auto';
	/**
	 * Optional extra response headers. Adapter-owned framing, cache, language,
	 * and variation headers cannot be overridden.
	 */
	headers?: Record<string, string>;
}

/** Compatibility name for the document returned by a waiting-room renderer. */
export interface WaitingRoomRendererResult extends AccessibleWaitingDocument {}

/** Synchronous build-bundled renderer for a localized waiting-room document. */
export type WaitingRoomRenderer = (
	context: WaitingRoomRendererContext
) => AccessibleWaitingDocument;
