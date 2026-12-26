# Metrics

[Overview](../README.md) | [Reference](../README.md#documentation)

The adapter creates a registry on the first read of `platform.metrics` or
call to `platform.metricsSnapshot()`. Without a configured registry or a
first read, no instruments are bound. A scrape route can use the built-in
registry without installing another package.

```js
// src/routes/metrics/+server.js
/** @param {{ platform: import('svelte-adapter-ws').Platform }} event */
export async function GET({ platform }) {
	return new Response(await platform.metricsSnapshot(), {
		headers: { 'content-type': 'text/plain; version=0.0.4' }
	});
}
```

The built-in registry supports counters, gauges and histograms. Their
samples are included in the cluster snapshot. Use a short, fixed set of
label values and keep user identifiers out of metrics.

```js
// src/hooks.ws.js
export function init({ platform }) {
	platform.metrics.counter('app_boot_total', 'Completed starts').inc();
}
```

The built-in registry reserves [adapter signal names](#signals), including
plugin counters, the three `metrics_snapshot_*` gauges, and the `_bucket`,
`_count` and `_sum` sample names of every adapter histogram. Registering an
application instrument under a reserved name throws. For example, an
application counter named `http_request_duration_seconds_count` collides
with the adapter's request count. Use a prefix such as `app_` for custom
instruments.

The registry stores up to 4096 label sets per instrument. A merged
snapshot has a separate budget of 4096 series across all instruments.
Keep label values bounded so the snapshot has room for every series.

## Use an existing registry

Call `platform.setMetrics(registry)` before registering application
instruments or passing `platform.metrics` to a Smooth authority. Read
`platform.metrics` again after `setMetrics()` returns to register on the
active registry. During replacement and after it succeeds, calling
`counter()`, `gauge()` or `histogram()` on a held reference to the old
built-in registry throws; if binding fails, the original registry accepts
registrations again. The adapter replays its counters on attachment.
Replacing the built-in registry after an application or plugin has
registered instruments throws to protect their samples. A supplied registry
controls its own names. With an external registry, the cluster snapshot
contains only the metrics the adapter records.

`websocket.metrics` is a **module path**, not a live object - adapter options
are serialized into the build, so a registry constructed in
your adapter configuration could never reach the production runtime. Point it at a
module whose default export (or a named `metrics` / `registry` export) is a
Prometheus-shaped registry; the adapter populates it and republishes it as
`platform.metrics`.

```js
// src/lib/server/metrics.js
import { createMetrics } from 'svelte-adapter-uws-extensions/prometheus';
export const metrics = createMetrics();
```

In the adapter options, with [the Vite plugin](../README.md#configure-vite) installed, point to this file.

```js
import adapter from 'svelte-adapter-ws';

adapter({ websocket: { metrics: './src/lib/server/metrics.js' } });
```

If your application already owns a shared registry, leave `websocket.metrics`
unset and attach the live object in your WebSocket handler's `init` hook:

```js
// src/hooks.ws.js
import { metrics } from '#lib/server/metrics.js';

export function init({ platform }) {
	platform.setMetrics(metrics);
}
```

The SvelteKit 3 starter maps `#lib/*` to `./src/lib/*` in the `imports`
field of `package.json`. On SvelteKit 2 use `$lib/server/metrics.js` instead.

The adapter registers its instruments on that object and replays bounded
pre-attachment upgrade refusal counts. Reattaching the same registry is
idempotent. Attaching a different registry to the same worker throws. Call
`setMetrics` in each worker's `init` when running in a cluster. Applications
with WebSockets disabled can call it from their server code.

For a single worker, you can serve the registry's own output when it provides `serialize()`.

```js
// src/routes/metrics/+server.js
/** @param {{ platform: import('svelte-adapter-ws').Platform }} event */
export function GET({ platform }) {
	const registry = platform.metrics;
	if (!registry.serialize) return new Response('Metrics unavailable', { status: 503 });
	return new Response(registry.serialize(), {
		headers: { 'content-type': 'text/plain; version=0.0.4' }
	});
}
```

The registry contract is four methods, two of them optional:

| Method | Required | Returns, and what a registry must get right |
| ---------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `counter(name, help, labelNames?)` | yes      | `{ inc(labels?, value?) }`. Implement `value`: `ws_publishes_total` is incremented once per pressure sample with the whole window's publish count, so a registry that ignores `value` reports roughly one publish per second on a server doing thousands - a wrong number that looks plausible. The relay-gap counter increments in bulk the same way. |
| `gauge(name, help)`                | yes      | `{ set(value), remove?() }`. Optional `remove()` retracts an unavailable sample. No label names: every adapter gauge is unlabelled, and `set` receives the bare number.                                                                                                                                                                                                                                               |
| `histogram(name, help, options?)`  | no       | `{ observe(labels?, value?) }`. Takes an **options object** - `{ labelNames, buckets }` - not a positional `labelNames`, because a registry that cannot be told which buckets to use silently falls back to its own.                                                                                                                                   |
| `serialize()`                      | no       | Prometheus text exposition. Any route that renders `platform.metrics` itself needs it, and that is always one worker's view; `platform.metricsSnapshot()` is built from mirrored values and never calls it.                                                                                                                   |

Use `platform.pressure.publishRateFor(topic)` to read message, byte and
delivery rates from the last completed window. It returns `null` before
the first sample and on Vite and test servers. The busiest 4096 topics
have exact rates. When the sampler omits any topics, other lookups return
upper bounds with `exact: false`.

Check `platform.pressure.stale` before using a sample as a fresh reading.
On a transient memory or kernel read error, the sampler retains the last
usable readings and reports `ADAPTER-ERR-PRESSURE-SAMPLE` at most once per
minute for each failing phase. PSI and CPU throttling follow the service
cgroup. A missing source stays absent.

The `heap_used_ratio` sample is unavailable when neither an engine ceiling nor a
finite cgroup limit is known. Pressure decisions use zero then: the `MEMORY` reason
stays silent, the memory contribution to pressure is zero, and send-gate windows do
not shrink for memory. The worker metric mirror removes a previous sample when a
cgroup-only limit becomes unlimited and resumes when a finite limit returns. External
registries can follow these transitions with optional `gauge.remove()`. Without
removal, they receive this gauge only when a latched engine ceiling makes its
availability permanent. Empty HELP/TYPE metadata may remain registered. A throwing
removal method is contained like other metric failures; the external sample may
remain stale, while the worker mirror still clears it. PSI and resident-memory
measurements remain independent.

Durations are **seconds with fractional bucket bounds**; sizes are **bytes** with a `_bytes` suffix. That convention matters most for `histogram`: buckets that start at `1` put a 5 ms call and a 900 ms call in the same bucket and measure nothing. **`createMetrics()` defaults to millisecond-shaped buckets beginning at `1`**, so every adapter duration histogram passes an explicit seconds-valued bucket list. A registry may omit the optional `histogram` factory for backward compatibility; counters still register, while duration families are absent and the public manifest says so instead of silently using wrong defaults.

The Aggregate column describes how `platform.metricsSnapshot()` combines worker samples. `sum` means the workers hold disjoint parts of one whole; `max` means they report the same underlying quantity (or the worst one is the useful answer); `min` is freshness, where the stalest worker is the cluster-level reading.

No client identity - address or session - ever reaches a label.

## Signals

The [signal manifest](../src/runtime/observability-manifest.js) declares scope, label values, units and merge formulas. A dash means no labels or no derived formula.

| Metric | Type | Labels | Unit | Aggregate | Formula | Operator notes |
|---|---|---|---|---|---|---|
| `http_requests_total` | counter | method,outcome | count | sum | - | Completed HTTP requests. `method` is a bounded verb or `other`; `outcome` is `ok`, `client_error`, `server_error`, or `aborted`. |
| `http_request_duration_seconds` | histogram | method,outcome | seconds | sum | - | HTTP completion duration, with explicit fractional-second buckets from 1 ms through 10 s. |
| `upgrade_admitted_total` | counter | - | count | sum | - | Upgrades accepted (the `res.upgrade()` actually ran). |
| `upgrade_rejected_total` | counter | reason | count | sum | - | Upgrades rejected before open. Reasons, in the order the upgrade path can reach them, except `ambiguous_framing`, which comes first of all when the handshake's own `Transfer-Encoding` is unreadable and again below for the shapes only the whole header set shows: `siege`, `over_capacity`, `cursor_lane`, `connection_capacity`, `duplicate_header` (a repeated `Host`, `Origin`, `Authorization`, `Proxy-Authorization` or `Content-Type`, which cannot be given one reading), `ambiguous_framing` (a header that says where the body ends two ways, or says it twice, on a handshake that carries no body - the connection is closed with the refusal), `malformed_handshake` (answered before any capacity check: `400` without exactly one Upgrade line naming `websocket`, a Connection that lists `upgrade`, exactly one key that is the base64 of 16 bytes, or with a repeated version line or a query outside visible ASCII or carrying a `#`; `426` with `Sec-WebSocket-Version: 13` for any version but 13), `bad_origin`, `ip_rate_limit`, `deferred_overflow`, `auth_timeout`, `auth_rejected`, `hook_error`. One more, `auth_rate_limit`, is emitted on the auth preflight POST rather than on an upgrade - it shares this counter because it refuses the same client at the door in front of the handshake. That preflight also answers a repeated framing header with a `400`, and that rejection is counted on no series, so a dashboard built on this counter sees duplicate-header refusals from the upgrade path only. |
| `upgrade_duration_seconds` | histogram | outcome | seconds | sum | - | Time from upgrade callback entry to admit, reject, abort, or error, with explicit 1 ms through 10 s buckets. |
| `upgrade_rate_map_evicted_total` | counter | door | count | sum | - | Rate-limit entries evicted to make room at the map cap. `door` is `upgrade` or `auth` - a sustained rate on either door means rotating client identities are churning that limiter's map faster than the periodic sweep reclaims it. |
| `upgrade_inflight` | gauge | - | count | sum | - | Live upgrades between admission and open. |
| `upgrade_max_concurrent` | gauge | - | count | sum | - | Configured concurrent upgrade limit. Zero disables the limit. |
| `upgrade_per_tick_budget` | gauge | - | count | sum | - | Configured upgrade handoffs per tick. Zero disables pacing. |
| `upgrade_admission_saturated` | gauge | - | count | sum | - | Workers waiting for a free upgrade slot after an over-capacity refusal. |
| `upgrade_admission_recoveries_total` | counter | - | count | sum | - | One recovery when a slot opens, regardless of how many upgrades the worker refused. |
| `upgrade_deferred_depth` | gauge | - | count | sum | - | Upgrade callbacks retained by the bounded per-worker pacing queue. |
| `upgrade_deferred_oldest_age_seconds` | gauge | - | seconds | max | - | Age of the oldest callback retained by any worker's pacing queue; `0` when empty. |
| `upgrade_deferred_rejected_total` | counter | - | count | sum | - | Upgrade callbacks shed because the bounded pacing queue was full. The same decisions also increment `upgrade_rejected_total{reason="deferred_overflow"}`. |
| `ws_connection_headroom` | gauge | - | count | sum | - | Remaining per-worker `maxConnections` permits across reserved upgrades and live sockets. Registered only when the finite ceiling is enabled and updated on every acquire/release. |
| `waiting_room_queue_depth` | gauge | - | count | sum | - | Recent waiting-room poll requests. Repeated polls count separately. The value is `0` with the room off. |
| `protection_posture_transitions_total` | counter | from,to | count | sum | - | Posture level changes - chart it next to the rejected reasons for an incident timeline. |
| `protection_posture_state` | gauge | - | enum | max | - | The live posture: `0` normal, `1` elevated, `2` siege (sampled). Levels are severity-ordered, so the cluster reads as the most defensive posture any worker has engaged. |
| `ws_connections` | gauge | - | count | sum | - | Live WebSocket connections on this worker (sampled). |
| `ws_connection_duration_seconds` | histogram | outcome | seconds | sum | - | Connection lifetime, split into `clean` (1000/1001) and `abnormal` closure, with explicit 1 s through 24 h buckets. |
| `ws_messages_total` | counter | kind,outcome | count | sum | - | Completed inbound text/binary messages, split into successful and throwing handler outcomes. |
| `ws_message_admission_rejected_total` | counter | reason,scope | count | sum | - | Application messages shed before app-hook, binary-ingress, or game-publish work by established-message admission. `reason` is `rate_limit`, `concurrency_limit`, or `queue_full`; `scope` is `connection` or `global`. |
| `ws_message_duration_seconds` | histogram | kind,outcome | seconds | sum | - | End-to-end inbound message handling duration, including awaited hooks, with explicit 100 us through 1 s buckets. |
| `ws_subscriptions` | gauge | - | count | sum | `sum(ws_subscriptions) / sum(ws_connections)` | Live topic subscriptions across this worker's connections (sampled). Divide by `ws_connections` for the subscriber ratio - the two are exported separately rather than as a precomputed ratio, because averaging per-worker ratios is not the cluster ratio, while summing numerator and denominator is. |
| `ws_publishes_total` | counter | - | count | sum | - | Publish calls made on this worker. Counts publishes, never per-recipient deliveries: a publish is one logical event however many subscribers it reaches, and per-recipient cost belongs to the egress ledger. A counter rather than the sampler's precomputed rate, so the query picks its own window. |
| `ws_publish_outcomes_total` | counter | outcome | count | sum | - | Every fan-out one publish call hands to the transport, classified as `delivered` or `no_subscribers`; aggregate only, never a per-recipient breakdown. Per fan-out, not per logical publish: a publish that excludes a socket takes the per-socket walk and is absent from this counter, while a publish on a `shared: true` codec's topic makes one fan-out per cohort it publishes to and is counted once for each, so a `no_subscribers` there answers for one cohort and says nothing by itself about what the other fan-out delivered. `ws_publishes_total` counts the logical publishes. |
| `ws_backpressure_max_bytes` | gauge | - | bytes | max | - | Worst per-connection outbound buffered bytes over the sampled connection set (`0` when healthy). Compare against `maxBackpressure` for headroom before the send lane sheds. |
| `ws_backpressure_connections` | gauge | - | count | sum | - | Sampled connections holding a backpressured outbound queue (`0` when healthy). |
| `ws_dropped_frames_total` | counter | - | count | sum | - | Exact outbound frames the send lane shed at the configured backpressure limit. |
| `ws_dropped_bytes_total` | counter | - | bytes | sum | - | Exact payload bytes in outbound frames the send lane shed at the configured backpressure limit. |
| `egress_refused_total` | counter | scope | count | sum | - | Publishes refused pre-hoc by a configured `websocket.egress` ceiling: nothing was delivered, relayed, or sequence-stamped for them, unlike the backpressure drops above, which shed frames already accepted for delivery. `scope` is `topic` or `tenant`; per-window figures ride `platform.pressure.egress`. |
| `egress_window_evicted_total` | counter | scope | count | sum | - | Live usage windows dropped at the egress ledger key cap, one per evicted key. The evicted key stops being held to its ceiling for the rest of its window, and because the symptom is fewer refusals, this is the only signal that distinguishes a budget out of ledger room from traffic that simply fits. `scope` is `topic` or `tenant`. |
| `pressure_saturation` | gauge | - | ratio | max | - | Worker saturation scalar, `0` healthy to `1` at the configured thresholds. |
| `pressure_reason` | gauge | - | enum | max | - | The live pressure reason as a severity-ordered code: `0` none, `1` subscribers, `2` publish rate, `3` psi, `4` cpu quota, `5` capacity, `6` memory. Ordered so the cluster reads as the worst reason any worker reported, matching the precedence the sampler itself applies. |
| `pressure_reason_transitions_total` | counter | from,to | count | sum | - | Pressure reason changes, including both incident entry and recovery. The bounded reason vocabulary keeps the transition matrix low-cardinality, and the counter preserves a brief incident that starts and recovers between scrapes. |
| `pressure_sample_timestamp_seconds` | gauge | - | seconds | min | - | Unix time of the most recent completed pressure sample. The sampling timer is `unref`'d; if it ever stops, every sampled gauge above keeps serving its last value while the target still reports up. **Alert on the age of this timestamp** - it is the only thing that separates healthy-and-steady from frozen. |
| `resident_memory_bytes` | gauge | - | bytes | max | - | Resident set size of the process. Worker threads share one address space, so every worker reports the same value. |
| `heap_used_ratio` | gauge | - | ratio | max | - | Absent when no memory ceiling is known. Used fraction of the nearest memory wall: heap against the V8 `heap_size_limit`, resident set against the cgroup memory limit, worst-of. The heap arm is per-isolate; the rss arm is process-wide, so workers converge when the container wall dominates. The worst worker is the one nearest a wall. Above 0.7 the send gate grants flow-controlled connections smaller windows, half-size at the default 0.85 MEMORY threshold. |
| `psi_cpu_some_avg10` | gauge | - | percent | max | - | Kernel pressure-stall CPU `some` avg10: percent of the last 10s any task was stalled on CPU. Registered only where the kernel exposes PSI, probed once at startup, so absent elsewhere rather than reporting a zero that reads as "no pressure". After registration, a transient read failure emits `NaN` for that sample instead of serving a stale value beside a fresh generic timestamp. |
| `psi_memory_full_avg10` | gauge | - | percent | max | - | Kernel pressure-stall memory `full` avg10. Same startup availability and transient-`NaN` semantics. |
| `psi_io_full_avg10` | gauge | - | percent | max | - | Kernel pressure-stall IO `full` avg10. Same startup availability and transient-`NaN` semantics. |
| `cpu_throttled_ratio` | gauge | - | ratio | max | - | Fraction of the sampled window the cgroup CPU quota held this process suspended. Registered only where a cgroup CPU stat is readable, probed once at startup. A transient failure emits `NaN`; recovery establishes a new delta baseline so a multi-window gap cannot fabricate a throttle spike. |
| `open_fds` | gauge | - | count | max | - | File descriptors currently open by the process (sampled every ~5 pressure intervals). Registered only where an fd directory exists (Linux, macOS). Worker threads share one process-wide table, so every worker reports the same whole-process value - `max()`, never `sum()`. |
| `fd_soft_limit` | gauge | - | count | max | - | The soft file-descriptor limit; new sockets fail with `EMFILE` at this count. Chart `open_fds` against it for connection headroom. Registered only where the limit is readable. Same whole-process note as `open_fds`. |
| `state_divergence_total` | counter | role | count | sum | - | Cross-worker state-hash divergence detections (clustered mode, when `stateHashIntervalMs` is set). `role` is `majority` or `minority`. No topic strings or client identity - the hash is structure-only. |
| `relay_gap_frames_total` | counter | - | count | sum | - | Relayed frames proven lost to this worker (interior relay gaps). Counts frames, not incidents, so a lost burst counts every frame in it. A lower bound: losses inside an already-reported window fold into that report. |
| `relay_spill_quarantines_total` | counter | reason | count | sum | - | Lagging cross-worker relay peers quarantined at the finite spill ceiling. `reason` is `bytes` or `age`; the normal clean-exit supervisor replaces the worker. |
| `relay_spill_dropped_bytes_total` | counter | - | bytes | sum | - | Pending relay bytes discarded when the lagging peer is quarantined. Counts only producer spill already outside the shared ring, not an inferred application-delivery total. |
| `relay_spill_pending_age_seconds` | gauge | - | seconds | max | - | Worst oldest-pending relay spill age observed at quarantine; `0` until a worker has seen one, so healthy is queryable as zero rather than absent. The age measures time since the peer last made drain progress - a stall detector - not how long a backlog has merely existed, so a peer draining steadily while behind never accrues it. A peer that has not yet attached its relay reader is handed no frames at all, so it never accrues one either. Compare with `CLUSTER_RELAY_MAX_PENDING_MS`; no topic or client identity is exposed. |
| `relay_frame_refused_total` | counter | lane | count | sum | - | Publishes refused by the sender's relay frame ceiling (`CLUSTER_RELAY_MAX_FRAME_KB`) or, for `publish` and `coalesced`, the fixed 65535-byte UTF-8 name limit. The `publish` and `batched` lanes retain local delivery. The `coalesced` lane performs no local delivery. Refused values reach no sibling workers. A `batched` refusal drops the entire cross-worker batch because the array travels as one frame. |
| `relay_frame_oversized_total` | counter | - | count | sum | - | Relay frames the primary refused to reassemble, decided from the length prefix before allocating for the frame. A frame this far past the sender ceiling means a peer not applying it, or a corrupt stream; the sender's relay stream is stopped and its own spill ceiling then retires it. A primary-side incident, attributed once to a surviving worker's registry like the quarantines. |
| `framework_assertion_violations_total` | counter | category,severity | count | sum | - | Framework invariant violations, mirroring the queryable `platform.assertions` Map. `severity` is `soft` (a recoverable `assert`) or `fatal` (a hard-tier termination). Category cardinality is bounded by the source-declared categories - never user input. |
| `framework_resource_growth_suspected_total` | counter | resource | count | sum | - | Sustained-growth suspicions raised by the optional resource-growth auditor. Registered only when `resourceGrowthAuditIntervalMs` is set (off by default). |
| `smooth_commands_evicted_total` | counter | queue | count | sum | - | Queued commands evicted at `queueCap` by the optional smooth authority (`queue` is `client` or `server`). Registered only when a smooth authority receives a `metrics` registry. |
| `metrics_snapshot_workers_expected` | gauge | - | count | max | - | Workers a `metricsSnapshot()` asked for a report. Present only in a snapshot document; no worker registers it. |
| `metrics_snapshot_workers_reporting` | gauge | - | count | max | - | Workers that answered before the deadline with every required counter registered and every required worker gauge sampled. Below `_expected` means the merged document is partial - every summed series may be understated, and a dip must not be read as a real drop in traffic. |
| `metrics_snapshot_degraded` | gauge | - | count | max | - | `1` when the collection did not complete at all - the primary could not be reached, or the deadline expired - so the document is one worker rather than the cluster. A worker that never heard back cannot know how many siblings it has, so `_expected` and `_reporting` would agree with each other and the document would read as complete. **This is the flag to alert on**; the expected/reporting difference catches the partial case, this catches the total one. |

## Cluster snapshots

`await platform.metricsSnapshot()` is the cluster-wide read. It is built from
the adapter samples and any built-in application instruments. It needs no
`serialize()` and stays on canonical unprefixed manifest names however the
registry renders its own output. Under `CLUSTER_WORKERS` the primary collects
every worker and merges.

Alert on both a shortfall in reporting workers and a degraded snapshot.

- When a worker misses the primary's deadline, `metrics_snapshot_workers_reporting`
  falls below `metrics_snapshot_workers_expected` and `metrics_snapshot_degraded`
  stays at `0`. The primary keeps the last reported counters and histograms
  for that worker, including application instruments from the built-in
  registry. It drops stale gauges. When a worker exits, the primary folds
  its last cumulative values into a bounded collection of retired series.
- When the requesting worker receives no primary response, it sets
  `metrics_snapshot_degraded 1`. Its local gauges remain available. It
  omits counters and histograms so a partial total cannot look like a
  counter reset. The local worker count cannot reveal a missing peer.

`metrics_snapshot_workers_expected` and `..._reporting` are how you tell a
healthy fleet from a partial one - a worker counts as reporting only once it
has registered every required counter family and sampled every required
gauge.

With the Vite plugin installed - the standard setup - the registry is bundled
into the app's own server graph and deduplicated with every route that imports
it, so `platform.metrics` and a direct import read the same object. Without
it the adapter falls back to a standalone bundle, which instantiates the
module twice: adapter counters land on a copy only `platform.metrics` reaches
and an app-graph import reads the other, empty one. The build warns when it
takes that fallback. Without esbuild, that fallback fails. Register [the Vite plugin](../README.md#configure-vite) to build the shared registry.

## Operational events

Use the public observability entry to route the structured events of the
adapter, `svelte-adapter-uws-extensions` and `svelte-realtime` to your logging
system:

```js fragment
import { setOperationalEventSink } from "svelte-adapter-ws/observability";

const restore = setOperationalEventSink((event) => {
  logger[event.severity]({ operationalEvent: event });
});
```

A sink that is set in the `init` hook receives what follows it. To capture the
start and every worker as well, put these lines into a module of their own and
load it first: `node --import ./logging.mjs build/index.js`. Each worker thread
runs that module once. `restore()` removes the sink again.

The server sends its lifecycle messages with component `runtime.lifecycle` and
severity `info`. Without a sink it prints them.

| Phase | Lifecycle events |
| --- | --- |
| Startup | `runtime.version`, `runtime.kit.initialized`, `runtime.static.indexed` |
| Routes | `runtime.websocket.auth-registered`, `runtime.websocket.registered`, `runtime.websocket.client-path`, `runtime.admin.registered` |
| Serving | `runtime.listen.bound`, `runtime.warmup.done`, `runtime.ready` |
| TLS | `tls.watch.started`, `tls.reload.served`, `tls.reload.recovered`, `tls.primary.watch-started`, `tls.primary.recovered` |
| Shutdown | `runtime.shutdown.started`, `runtime.draining`, `runtime.shutdown.waiting`, `runtime.shutdown.unbounded`, `runtime.init.unfinished`, `runtime.shutdown.complete` |
| Cluster | `cluster.starting`, `cluster.worker.listening`, `cluster.compute.ready`, `cluster.worker.restarting` |
| Cluster shutdown | `cluster.boot.cancelled`, `cluster.boot.shutdown-pending`, `cluster.shutdown.started`, `cluster.draining`, `cluster.shutdown.waiting`, `cluster.shutdown.unbounded` |

`attributes.durationMs` holds elapsed milliseconds and `attributes.port` on the
bound event the actual listening port. When a sink throws or rejects, the event
and an `operational.sink.failed` notice go to the console. The process does not
wait for a sink's promise before it exits.
