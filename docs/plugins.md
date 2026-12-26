# Plugins and authorization

[Overview](../README.md) | [Reference](../README.md#documentation)

Opt-in modules build on the adapter's public API. Where a plugin runs on both ends, it has separate
server and client entry points. A plugin that joins or leaves a connection's
topics outside the wire protocol should use `trackedSubscribe(ws, topic)` /
`trackedUnsubscribe(ws, topic)` from `svelte-adapter-ws/subscriptions`, as the
bundled plugins do. Calling `ws.subscribe` directly or writing the subscription
registry by hand bypasses the worker's subscription accounting. These helpers
record membership without minting an authorization grant: when a server grant
must survive a denied wire attempt already awaiting its hook,
`await platform.subscribe(ws, topic)` instead; once the application hook allows
it, the grant it records survives that denial. For rollback
after an admitted loader or setup fails, see
[subscription rollback](./subscription-lifecycle.md).

Use `pendingSubscribe(ws, topic, land)` when a plugin authorizes and installs
its own membership. The adapter tracks the attempt while `land` runs and can
cancel it if the socket closes or the topic is withdrawn. A function that
applications may call in their `subscribe` hook, for the topic the hook decides,
passes `{ inHook: true }` as the fourth argument: nothing is opened once that
subscribe has been taken back, and the answer is `withdrawn`. When `land` asks the
hook with `platform.checkSubscribe(ws, topic)`, pass `runsHook: true`: if the topic
is taken away meanwhile, the `unsubscribe` hook then undoes what the `subscribe`
hook has set up. Use
`registerPluginOwnedPrefix()` for a plugin namespace and `markSideEffectHooks()`
for hooks that observe or install plugin membership. This lets the adapter
continue to enforce server grants for ordinary application topics.

External bus wrappers can relay a committed publish from its `onCommit`
callback, and deliver an incoming bus message locally with
`platform.deliverReceived(topic, event, data)`. The receiving worker does
not re-relay that message. For unsequenced publishes, suppress same-process
echoes with `platform.processId` only when the commit reports `relayed: true`.
Use a [single delivery path](./platform-contract.md#sending-messages) for
ordered streams.

`registerPrefixSubscribeGate(prefix, guard)` validates a namespace on the
subscription path and can pass its logical topic to the application hook.
Use `ctx.wireTopic` in `subscribe`, or the matching entry in `ctx.wireTopics`
when supplied to `subscribeBatch`, to retain the original topic name.
`unsubscribe` receives that original name.

## Authorization model

Plugin action APIs are **authorization-free primitives**: they do not know
roles or ownership, and execute whatever trusted server code passes. Calling
`withLock(key, fn)`, `replay.replay(ws, topic, since)`, or
`idempotency.handle(key, fn)` is no more an authorization check than calling
`Map.set(key, value)` is one. The narrow exception is a client-facing observer
or replay handshake: `presence.sync()`, `cursor.snapshot()`, and
`replay.handleReplay()` (wired by `replay.hooks.message`) consult
`platform.checkSubscribe` before serving or installing their private tap, because
the built-in `message` hooks feed them a client-named topic (`replay.handleReplay()`
also waits for any in-flight subscribe on the same topic, requires confirmed
membership before and after authorization, and replies with `__replay:{topic}`
`denied` on refusal). That transport check
does not replace your application authorization for mutations or other plugin
calls. Presence and cursor snapshots require confirmed base membership when
wire authorization is armed, a prefix gate matches, or an exported hook
lacks observer-check support. The bundled stores request a fresh snapshot
after the base subscribe is acknowledged, including after reconnect.
Unarmed public deployments can opt in with `markSideEffectHooks(hooks,
names, { observerCheck: true })`. Hooks receive `authorizationOnly: true`
for observer checks and must skip joins and other subscription side effects.

Your message handler is the gate. Identity is established at connect time by
the `upgrade()` hook and stashed on the socket via `ws.getUserData()`. Your
`message()` handler reads that identity, decides whether the action is allowed,
and only then invokes the plugin.

## Presence and cursor snapshots

Route client snapshot requests through each plugin's `hooks.message`. By
default, `createPresence` and `createCursor` each allow a burst of 240
requests per socket and refill 40 per second. A reconnect to 100 rooms can
load all of them at once. For the same topic, requests within 250 ms share
one pending refresh. The plugin checks authorization again before sending
the latest state. The last cursor move that a client sends for a topic while
its request waits counts once it is let in. A refused request, such as one that
arrives before its topic is granted, spends from the burst but starts no wait.

A wire subscribe to `__presence:<topic>` or `__cursor:<topic>` counts as a
request too. One that has to wait also holds back the answers for the other
topics of its `subscribe-batch`. Unsubscribing the topic or its tap drops the
waiting request at once.

Set `snapshotRateLimit: { cooldownMs: 250, burst: 240, refillPerSec: 40 }`
on either plugin to adjust any of these defaults. A zero cooldown keeps
the socket budget. Each socket can queue twice the burst in distinct topics,
with a minimum of 512 and a maximum of 4096. New topics are dropped while
the queue is full. Set `snapshotRateLimit: false` to disable both limits or
`true` for the defaults. Direct server calls to `presence.sync()` and
`cursor.snapshot()` bypass the limits, so do not answer a client's snapshot
frame with them.

Every join sends the whole roster to the client and tells every member, so
`snapshotRateLimit` also paces the joins of `presence.hooks.subscribe`. They
have a budget of their own with the same settings, and its burst is at least
`maxTopicsPerConnection` (100), so a page or a reconnect joins all its topics
at once. A client that leaves a topic and joins it again within 250 ms joins
when that time is over: its subscription works at once, but the roster arrives
and other members see it up to 250 ms later. Fields that `presence.update` sets in
that time appear with the join, as many as one update may hold (`maxFieldsBytes`).
When it leaves before that, nobody hears of the second join. A direct `presence.join()` is not paced, so a
`subscribe` hook of your own should call `presence.hooks.subscribe(ws, topic, ctx)`
instead. Such a hook decides about every topic a client asks for, and returning
nothing admits. Return `false` or a reason for each topic it does not know before
you call the presence hook, and return the result of that call.

A connection that is in `maxTopicsPerConnection` (100) rosters still gets the
messages of its next topic, but the other members miss it there until it
subscribes to that topic again with room to spare. The server logs this once per
process. Raise the option, or call `presence.hooks.subscribe` only for topics that
show who is there.

A connection that `presence.join` or `cursors.attach` has put in the room needs no
membership of the topic itself: its page may mount the stores before or after the
call. It gets the list for as long as it is in the room, and nothing once it has
been taken out. A plugin of your own that subscribes connections to `__name:{topic}`
with `trackedSubscribe` gets the same with
`{ requireGrant: true, tap: '__name:' + topic }`. The call sets `tapOnly` on that
object when the channel alone was the reason, so pass a new object with every call,
and do not keep the connection on the channel any longer then.

A `presence-snapshot` request names the base topic in 1 to 256 UTF-16 code
units. Longer or malformed names and names starting with `__` are ignored
before they use a token or a queue slot.

## Repeated group joins

A page that subscribes to a group again within 250 ms of its last join gets the
answer and the member list when that time is over, and nobody hears of the join
when it unsubscribes first. The first subscribe is never held back, and neither
is a direct `group.join()`. A `subscribe` hook of your own that calls
`group.hooks.subscribe(ws, topic, ctx)` has to return its result, which can be a
promise.

## Replay hooks and caller sequence numbers

Export `const { message } = replay.hooks` from `src/hooks.ws.js` when replay
owns the message hook. A shared hook can dispatch a replay frame through
`replay.handleReplay(ws, topic, since, platform, reqId, epoch)`. Let that
helper wait for pending subscriptions. `ws.isSubscribed()` alone cannot tell
whether the subscription has settled. Refusals arrive on `__replay:{topic}`
as `denied` events whose `data.code` describes the refusal.

`onReplay(topic, { since, epoch })` sends the epoch with each request.
If the sequence has restarted, the server sends a terminal `rehydrate`
event with the current epoch. The store emits `truncated` once so you can
reload the topic. A trimmed history in the same generation still ends
with `truncated: true`. On an empty topic, the epoch sent with `rehydrate`
stays current across reads and a refused publish so the first stored event
can be replayed with that cursor. Reading the topic before its first
publish uses the same epoch as the subscription acknowledgement. A client
that subscribed while the topic was empty can resume from later messages
in that generation. If several servers run in one process, an unbound
buffer reads the epoch of the most recently started server still running.
After a publish, the buffer uses the platform it last published through.

You can take a sequence-zero cursor before server startup or between runs
in the same worker. Share one replay buffer between the load function and
publisher. If several buffers read the same empty topic before startup,
the first one to return an epoch takes precedence. Calling `since()` only
checks an existing cursor. The worker remembers up to 4,096 distinct
pending topics. On a fresh worker, topics read through a single buffer
can all use its initial epoch without consuming individual override slots.

A wrapper that exposes only `publish` should forward the original topic,
event, data, sequence and epoch to the built-in platform in the same call.
It can copy the options to add settings such as `compress: false`.
When several servers are running, pass the target platform directly.
A publish-only wrapper can miss the subscription epoch of an older server.
Keep each cursor with its publisher. A standalone publisher has its own
history, and clearing that history leaves the live worker's epoch alone.
Replacing a numbered history invalidates its old cursors even across
independently loaded copies of the plugin.

`replay.publish(platform, topic, event, data, { seq })` can use the sequence
number assigned by your source. The first publish selects how the topic is
numbered for the generation, and caller-supplied sequence numbers must
increase. The fifth argument accepts `seq`. Other keys such as `relay` throw.

Check `replay.features?.callerSeq === true` on the installed buffer before
passing your own numbers to a provider. The module-level `features` describes
buffers created by this module.

Each call to `replay.publish()` returns a `ReplayPublishOutcome` with
`outcome`, `phase`, `seq`, `persisted` and `broadcasted`. The in-memory buffer
returns it synchronously. A shared backend may return a promise. Check
`outcome` even with no subscribers. A committed message can have
`broadcasted: false`, and `broadcasted: true` does not prove receipt.
Only `storage-rejected` allows a local fallback without risking a duplicate.
Reconcile an indeterminate result using an application identifier.
See the [migration guide](../MIGRATION.md#check-the-replay-publish-result).

## Delivery authorization

Install a recipient policy in the WebSocket handler's `init` hook when
permissions can change after a connection subscribes:

```js
export function init({ platform }) {
	platform.authorizeDelivery((ws, delivery) => {
		// The upgrade hook attaches the application's session.
		const { session } = /** @type {{ session: {
			canReceive(topic: string | null, event: string | null): boolean
		} }} */ (ws.getUserData());
		return session.canReceive(delivery.topic, delivery.event);
	});
}
```

The policy runs for platform messages, replay, and server-initiated requests.
A `platform.requestTopic` delivery carries the addressed topic, including while
it waits. A direct `platform.request` delivery has a null topic. The policy can
return a boolean or a promise. Each recipient's queued frames preserve their
order while a decision is pending. A refusal closes that recipient with code
1013. A failed or timed-out decision closes it with code 1011. Direct
application calls to `ws.send` and `ws.publish` use the transport directly.
Raw `ws.publish` validates its topic before sending. The optional
`maxPendingBytes` and `timeoutMs` settings bound queued bytes and decision time.

In production, `platform.request` and `platform.requestTopic` share a timer for
timeouts of 500 ms or longer. These requests expire at the first 250 ms
tick on or after the deadline. Shorter timeouts retain individual timers.
Replies and disconnects cancel pending deadlines immediately.

## Resume authorization

The standalone `resume` frame installs no subscriptions. A truthy `subscribe`
or `subscribeBatch` export, or a call to `authorizeWireSubscribe()`, limits the
resume hook to topics the connection already holds. The adapter accepts
non-negative safe integer offsets and ignores unusable epochs while keeping
valid offsets. When there are no topics to replay, the adapter acknowledges
the frame with `resumed` and skips the hook. Other valid offsets wait for a
subscribe with a `ref` and no `recover` field. That subscribe uses the offset
after authorization, before live delivery. A subscription cap refusal keeps
the offset for the retry. See [the resume protocol](../PROTOCOL.md#35-resume).

## Throttle and debounce

If `platform.publish()` throws on a timer or when the limiter evicts a topic, the limiter reports [`throttle.publish-failed`](./errors.md#adapter-err-throttle-publish) once through the operational event sink. An immediate publish or explicit `flush()` throws back to the caller.

## Rate limiter bans

`limiter.ban(key, duration?)` leaves the window alone: afterwards a running
window keeps its points and refill time, and any other key starts a fresh one.
`limiter.unban(key)` does not touch the window either.

### IPv6 visitors

With `keyBy: 'ip'` a visitor with IPv6 is counted by network, as in the
adapter's built-in limits: a global address by its /64, a 6to4 address by its
/48. One home line, phone or server holds all of those addresses, so a limit per
address would hold nobody back. IPv4, IPv4-mapped, NAT64, Teredo and link-local
addresses keep a budget each. `reset`, `ban` and `unban` apply the same rule, so
`ban(address)` bans the network.

- **Many people in one network.** An office or campus often has one /64 and then
  shares a budget and a ban, as it does behind one IPv4 address. Count signed-in
  users by their id, or go back to single addresses on a network you trust with
  `keyBy: (ws) => ws.getUserData().remoteAddress`.
- **One person with many networks.** Some providers hand a customer a /56 or a
  /48, which the address does not show. Give a login a limit per account as well.
- **Keys you build yourself.** The result of a `keyBy` function is used as it is,
  and so is text around an address such as `'login:' + address`: an IPv6 visitor
  gets a new budget with every address. Use a separate limiter with
  `keyBy: 'ip'` instead.
- **Explicit keys that are not addresses.** On a limiter with `keyBy: 'ip'`, a key
  that reads like an IPv6 address is cut as well, for example `feed::42` or
  `aa:bb:cc:dd:ee:ff:00:11`. Pass a `keyBy` function to a limiter that counts
  such keys.

## Cursor moves

Cursor updates are best effort. If a scheduled update fails, the tracker
drops that frame and keeps processing newer positions for the same cursor.
A dropped frame does not count for `minMove`, so the same position can go out
again.

`move(topic, { x, y })` uses compact binary ingress when the server accepts
a `cursor.move:1` binding for the topic. A move with two finite own enumerable
coordinates and no additional properties uses a 16-byte float64 payload,
preserving JavaScript numeric precision. The application message hook sees
the same cursor message as it does on the JSON path, with the same membership
checks and sender echo. The client keeps up to 16 cursor bindings per
connection. When moving in more rooms, the client can reuse a settled binding
for a new room and sends JSON until the server confirms the replacement.
Rich payloads also use JSON. See [Cursor move binary twin](../PROTOCOL.md#68-cursor-move-binary-twin-cursormove1).

With `cursor(topic, { canvas })`, subscribe to `handle.wireMismatch` to
see the wire revisions when the worker cannot negotiate a connection.
A welcome with a missing or invalid wire revision reports
`serverRevision: null`. The worker admits a silent server after one second.
Admission or unmount clears the notice. If the first frame then arrives with
an incompatible revision, the worker closes the socket and keeps its retry
backoff. A matching welcome, even a late one, lets the tab reload again
[after the cooldown](./client.md#wire-revisions). An old canvas mount
cannot clear a newer mount's notice or trigger a reload.

The cursor decoder accepts only complete frames with finite coordinates.
Streamed positions preserve signed zero. A dropped frame leaves the last
accepted timestamp, key bindings and position history in place.

## Cursor expiry and roster renewal

`await cursors.attach(ws, topic, platform)` waits for topic authorization and
throws `SubscribeDeniedError` on denial or `WsClosedError` when the socket
closes.
A `subscribe` hook may call `attach` for the topic it is deciding: the hook
then runs once for the subscribe and once for the check.
Both runs have to give the same answer, so count against a one-time limit
before you call `attach`.
When the connection leaves the topic or is taken out of it while the hook runs,
the subscribe is refused and its `attach` does nothing. An `attach` from other
code stands for itself: take a player out of a room with `platform.unsubscribe`,
attach the connection again, and it watches the room's cursors.
`cursors.detach(ws, topic)` cancels a pending attach. The `maxMovers`
option defaults to 64 per topic per tick. Excess movers retain their latest
position for a later tick and are counted in `stats().moversDeferred`.
Set `maxMovers: Infinity` to lift the tick limit. When system-topic
subscriptions are enabled, cursor `hooks.subscribe` checks authorization
before it installs a `__cursor:<topic>` observer tap.

The `cursor()` function accepts an optional second argument with a `maxAge`
option (in milliseconds). When set, cursor entries that haven't received a
position update within that window are automatically removed. This makes clients
self-healing when the server fails to broadcast `remove` events under load. An
expired cursor reappears with its user's next position: the sweep removes stale
positions only, and keeps the user metadata each cursor is shown with until
removal, a new snapshot or expiry of the server's membership confirmation:

```js
import { cursor } from "svelte-adapter-ws/plugins/cursor/client";

const positions = cursor("canvas", { maxAge: 30_000 });
```

The in-memory cursor tracker confirms its live members every 30 seconds with a
`roster` event, marks its `join` and `catalog` entries with `renew: true`, and
emits `remove` on close, explicit removal, `maxConnections` / `maxTopics`
eviction or `clear()`. A confirmation repairs a missed `join` while the socket
stays open; if confirmations stop for 90 seconds, the client discards the
unconfirmed key and its position on the next 30-second sweep while leaving
backends that do not send `renew` alone. Each tracked connection receives a
fresh 16-character base64url roster key drawn from 96 random bits for its
tracking residency; `maxConnections` eviction, removal or `clear()` ends that
residency so readmission draws a new key and sends a new `you` and `join`
(`maxTopics` room eviction removes the room entry while keeping the connection's
key until its residency ends).

## Webhook circuit breaker

Pass `createWebhookBreaker()` as `hooks.breaker` to stop calling an endpoint
that keeps failing. After `resetMs` a single delivery probes the endpoint.
Its result closes or reopens the circuit. If that delivery ends before the
first request, for example because admission or the URL policy refused it,
`deliverWebhook` calls the release function returned by `guard()` and the
next delivery can probe. A custom breaker can return its own release
function or nothing.

Use `err.code === 'WEBHOOK_CIRCUIT_OPEN'` to handle an open circuit across
package versions. Separate copies of the breaker that share the error brand
also recognize each other's errors with `instanceof WebhookCircuitOpenError`.

## Webhook limits

`maxRedirects` takes an integer of 0 or more (default 5). `retry` takes `attempts` (an
integer of 1 or more, default 3), `initialDelayMs` (100), `maxDelayMs` (5000) and
`backoffMultiplier` (2), each 0 or more. Text that is a number, such as `'0'` from an
environment variable, counts as that number. With any other value nothing is sent and
the outcome is `ok: false` with `attempts: 0` and an error that names the option. Empty
text and a `retry` that is no object are such values: use `retry: { attempts: 1 }` for a
single request.

## Webhook URL checks

`deliverWebhook` checks the URL as written, so userinfo that URL parsing
would drop (`https://@host/`, `https://a.com\@host/`) is refused, on the
first request and on every redirect `Location`. On a NAT64 network, pass the
prefix your translator uses as `nat64Prefix` in the delivery config, for
example `nat64Prefix: '2001:db8:64::/96'`. The well-known `64:ff9b::/96`
needs no setting. The option applies to the URL, to every
resolved address and to every redirect. An IPv6 literal inside that prefix is
checked as the IPv4 address it embeds. Declare the exact prefix: a prefix of
the wrong length decodes the wrong bits and can let a private address
through. The response is closed as soon as its status line arrives, so a
receiver that sends its body slowly holds no socket after the delivery has
settled.

## Binary state and spatial cells

Use the same adapter version on the server and client, and deploy all workers
and browser assets together. Smooth and CellSnap keep schema 1 as their
capability version, so a client from another version can decode a position
incorrectly even when the capability name matches.

Smooth applies a binary update only after reading the complete frame. A
truncated value, a nonfinite coordinate, extra bytes or nonzero padding
leave the previous state and field dictionaries unchanged.

- Pass `encodeBinary(state)` to `createSmoothWireCodec` or
  `createCellWireCodec` and `decodeBinary(bytes)` to `createSmoothChannel`
  for an application-specific state layout. Return a nonempty `Uint8Array`
  for states you encode, or `null` to use the built-in representation.
  The decoder receives its own copy. With `wire.state`, encode the packed
  value and return that packed shape from the decoder for `unpack`.
  Only use an application encoder when every subscriber has its decoder.
  For cross-worker delivery, use one layout per capability across all
  topics and workers. A receiving worker selects the last codec registered
  for that capability when it encodes a relayed update.
- Publish a `cell-batch` with `{ t, entries }` for one cell and tick.
  Each entry is `{ key, data }` or `{ key, remove: true }`. A removal from
  a previous cell cannot remove an entity that has already moved.
- A discrete event published as `event` on a cell topic, the `#all` cell
  included, reaches `channel.onEvent` with `origin: 'server'`. The cell
  codec sends it as JSON. `channel.cellEvents` is `true` on channels that
  deliver these themselves, so a wrapper that reads cell events from the
  topic store can check it and skip its own delivery.
- To send `entityId` instead of `key` for rows that have both, pass
  `numericIds: true` to `createCellWireCodec`. Give each room a
  `createEntityIdRegistry()` and assign ids with `getOrAssign(key)`.
  Send the mapping to every viewer before the first update that uses it,
  including on join and resync. Resolve ids on the channel with
  `resolveEntityKey(id)` so they match the sync roster and the owner's
  key. Unmapped ids use their decimal string. Release departed keys and
  avoid reusing ids while late frames can arrive.
- Frames carry the full timestamp, so `decodeCell(payload, 1)` returns it
  exactly for any clock, a recording included. `fullTimestamp: false` on
  `createCellWireCodec` or `encodeCell` sends its low 16 bits, which saves
  about four bytes a frame. `createSmoothChannel` restores the rest from the
  server clock it estimates from sync. Include `t` in sync replies if the
  room has a clock of its own.
- To decode a short stamp yourself, pass a reference with
  `decodeCell(payload, 1, { refEpochMs })`. It must be within -32768 to
  +32767 milliseconds of the original timestamp. Without a reference the
  result is `null`. One outside that window selects the wrong 65536 ms cycle.
- States and acknowledgements reach the client as `JSON.parse` of
  `JSON.stringify` would return them. Send raw bytes through
  `encodeBinary` and `decodeBinary`.

## Smooth command pacing

`createSmoothAuthority` from `svelte-adapter-ws/plugins/smooth` accepts an
optional positive integer `maxCommandsPerTick`:

```js
import { createSmoothAuthority } from 'svelte-adapter-ws/plugins/smooth';

const authority = createSmoothAuthority({
	apply: (state, command) => ({ x: state.x + command.dx }),
	maxCommandsPerTick: 1
});
```

Each caller-driven `drain()` applies at most that many client commands per
entity, retains the remaining tail in order, and acknowledges only the applied
prefix. A limit of one bounds command steps to the tick rate; larger limits
allow bounded catch-up. Keep the authoritative tick cadence bounded. Trusted
server `inject()` commands remain unpaced, and `queueCap` still drops the oldest
commands on overflow.

Without the option, `drain()` applies all queued client commands, including
those `apply` enqueues synchronously. Bounded drains own their prefix while callbacks enqueue more work.
If `apply` throws before state commit, the whole prefix is restored ahead of
the waiting tail and the normal queue cap is reapplied; callback side effects
remain the caller's responsibility. Higher-level consumers must forward the
same setting to each authoritative owner, including cluster relay owners. The
option does not change the wire format.

## Smooth command bundling

Use one `createCommandBundler` per ordered `smooth.command:2` binding. The
server entry exports `features.commandV2`, `smoothCommandV2IngressCodec`,
`registerIngress`, the sub-op constants and the low-level codec helpers.

```js
import { createCommandBundler } from "svelte-adapter-ws/plugins/smooth/client";

/** @param {import('svelte-adapter-ws/client').IngressBinding} binding */
export function sendMoves(binding) {
  const batch = createCommandBundler({
    send: (bytes, version) => binding.send(version, bytes, { volatile: false }),
    maxBatch: 3,
  });
  batch.push(10, { dx: 2 });
  batch.push(11, { dx: 3 });
  batch.push(12, { dx: -1 }); // one frame with three commands
  return batch;
}
```

`svelte-adapter-ws/plugins/smooth/commands` exports `createCommandBundler`
alone. An app that decides at run time whether it sends binary commands can
load it there with `import()` and keep it out of the first download.

Call `batch.acknowledge(id)` when the owner acknowledgement confirms the
latest sent id on **this binding**. Only then can the next batch use a
relative first id. Earlier acknowledgements cannot confirm a later batch.
If round trips exceed the flush interval, every batch can need a full first
id. Batching still reduces frame count compared with sending each command
separately. A successful `send` commits the local id, but admission can still
drop the frame. Returning `false` drops the batch without requeue and forces
the next send to be absolute.

- `maxBatch` ranges from 1 to 4096 and defaults to 16. Call `flush()` for a
  partial batch or set `flushIntervalMs` to a positive delay from the first
  pending command. The default of 0 disables the timer.
- `absolute: true` always sends a full first id. Use it on unordered or
  unreliable transports. `redundantCommands` (0 to 16, default 0) prepends
  recent sent commands as space permits under the 4096-entry limit. Positive
  values force absolute batches. A repeated id can execute at most once.
- Call `reset()` on rebind, reconnect or fallback to another command path.
  Discard acknowledgements from previous bindings. Call `destroy()` to
  release the timer and queued commands permanently.

On the server, register `smoothCommandV2IngressCodec({ authority })` under
its `kind`. It routes batches to `authority.enqueue(key, commands, ws)` for
a string target or `{ key }`. Supply `resolveKey` for another target shape,
or `onBatch` for a custom route. Use `bind` to authorize targets and check
ownership in custom routes. `sendCenter(x, y)`, `sendCenterClear()` and
`sendAction({ data })` share that binding and call `onCenter`, `onCenterClear`
and `onAction` independently of the batch queue. The application defines the
action and can include an id, coordinates or an angle.

For custom encoders, use `prepareSmoothCommandV2` and commit only accepted
sends. Choose `absolute: true` until the peer confirms the base. See
[section 6.5 of the protocol](../PROTOCOL.md) for all field layouts.

## Binary delivery and egress

For binary egress accounting, pass the shared topic ID as the fourth argument
to `binaryFrameChargeBytes(length, seq, noSeq, topicId)`. Set `noSeq` only if
the peer negotiated `wire.noseq:1` and the frame omits a zero sequence.
The server also charges generation bytes on numbered frames. The topic
publish rate counts each message once, using JSON UTF-16 code units when
serialized and binary frame bytes when the publisher skips JSON.
Wrap `batch` and `publishBatched` separately to intercept those calls.
Replacing `platform.publish` alone only intercepts direct calls.

Set `wire.schemaVersion` and any per-connection override to an integer from
0 to 127. When a server codec omits the version, its binary frames use zero.
Bit 7 is reserved for negotiated framing. An invalid version selects
JSON delivery on the server and makes `binding.send()` return `false` on
client ingress.

A shared topic keeps the capability it announced to subscribers. Publishing
with a different shared capability sends JSON to everyone on that topic.
When only binary readers subscribe, the first shared publish can skip JSON
as soon as their topic ID announcements succeed.

With `excludeWs`, a shared stateless publish checks the remaining
subscribers to that topic. If all can read the encoded value and neither
relay nor resume needs it, the adapter skips the JSON envelope even on the
first send. `publishWireBatch` applies each entry's exclusion before
deciding which values need JSON. If only some entries exclude a socket on a
new shared topic, the adapter checks the others for a valid JSON form before
sending any entry.

Use JSON-compatible data even for binary codecs. A stateless publish can
skip JSON when all readers accept binary, but the same value may need JSON
when a reader joins or a relay or resume buffer is active. Stateful codecs
always prepare JSON before the origin stamps a sequence. See the
[wire fallback diagnostic](./errors.md#adapter-err-wire-fallback-unserializable).

A stateful codec can provide a pure `canEncode(event, data)` predicate.
Return `false` only if `encode` would return `null` for every connection.
Then `publishWire` shares a JSON envelope without attaching codec state.
`publishWireBatch` uses that path only when the codec declines the full
`<event>-batch` with `{ updates }`, every individual entry and every batch
filtered by per-entry exclusions for a recipient. Other results
preserve per-connection encoding. A thrown predicate stops the original
publish before it takes a sequence number. On relay receipt the runtime
falls back to the usual encoding path.

## Smooth drain failures

Callback failures throw `SmoothDrainError` with code `SMOOTH_DRAIN_FAILED`,
the exact original `cause`, and a non-enumerable `partial` drain result.
Other entities still commit. `failures` lists each failure, and `key` and
`commandId` identify the first. Deliver
that committed output exactly once before handling its cause. A later drain
does not replay it; failed batches retain their commands subject to `queueCap`.
The [authority delivery and callback failure guide](./smooth-authority.md)
shows how to route updates, owner acknowledgements and events through
`publishWire` and `sendWire`.

`queueCap` must be a positive integer. `stats()` reports client and injected
command evictions. `onEvict(key, count, reason)` observes each overrun, and an
optional metrics registry counts evictions by queue.
Set `validateCommand(command)` to check client commands during `enqueue()`.
Only a return value of `true` admits the command. Validation runs before a
command can evict queued work, and trusted `inject()` commands bypass it.

## Binary presence and document updates

Presence uses `presence.protocol:1` for rosters and field updates. A diff
with changed fields carries an `updates` object keyed by member. The
`presence()` store receives the same event on JSON and binary connections.
Set `createPresence({ binary: false })` to send JSON to everyone.

On a CRDT channel, set the transport's `ingress` to `{ topic }` to send
raw updates over `crdt.update:1`. Keep `sendUpdate` available for use
before the binding is ready or when the binary send is declined. The
optional `canSendBinaryUpdate(byteLength)` can also select that path.
See section 6.5 of the [wire protocol](../PROTOCOL.md).

## CRDT sync answers

`answerSync` sends the whole document in the Yjs v2 update format, `format: 2`, when the client reads it and it is shorter. That is what a first load gets, and an answer that takes back rejected edits. In our measurements a rich text of 300 paragraphs with 5,000 edits went from 659 to 405 KB, sent as base64 in JSON, a board of 200 cards after 5,000 moves from 81 to 62 KB, and a list of 1,000 objects stayed at 105 KB. Every other answer is v1, `format: 1`: a document in which edits wait for others, or with a value in an embed or a format that v2 would change (a key `__proto__`, half of a surrogate pair), and all that an open document still lacks. Live edits and uploads are v1 as well, because one typed character takes 38 bytes instead of 31 on the wire in v2. `authority.diff(topic, stateVector)` always gives v1. Send `format` and `sv` along with `diff`: the channel refuses bytes that do not fit `format`, stays `degraded` and asks again.

Yjs can take seconds to build a large document from one update when many people wrote at the same places. For such a document `answerSync` adds `pieces` to a first load in v1, and the channel builds the document from several updates, in an order that takes a fraction of the time. Send `pieces` along as well. A client that does not know the field ends with the same document.

## Sync answers for a document of your own

An application that keeps its own `Y.Doc` instead of a channel, in the browser or on the server, brings the answer into it with `applySyncAnswer`:

```js fragment
import * as Y from "yjs";
import { applySyncAnswer } from "svelte-adapter-ws/plugins/crdt/sync";

const doc = new Y.Doc();
applySyncAnswer(doc, reply, "server"); // like Y.applyUpdate, the last argument is the origin
```

It reads `diff` in the `format` of the answer and builds the document from `pieces` where the answer has them, all in one transaction. The bytes can be a `Uint8Array` or the array of numbers that JSON makes of them. An answer without `diff` changes nothing. To copy a document on the server, for a check of your own for example, ask for it without a state vector: `applySyncAnswer(doc, authority.answerSync(topic, null, false))`. The document has to come from the yjs that the adapter uses, so the function throws when two versions of yjs are installed and `doc` is from the other one.

## CRDT uploads after a sync

What a client uploads after a sync can be larger than one update may be, for example after an hour without a connection. Name the limits of your server in the sync reply: `maxUpdateBytes` and `maxDocumentBytes` of the authority and `maxFrameBytes`, the `platform.maxPayloadLength`. The channel then sends such an upload in parts. After each part it calls `sync` again, and the `sv` of the reply decides what comes next. So answer a sync after the updates that came before it on the connection; a part that is missing in the reply goes up again a second later, then after 2, 4 and up to 30 seconds, and at once after a reconnect. The channel does not give up. A part consists of whole transactions, which means that the server, a check of yours and other people only see states that the user had. Edits made meanwhile wait and go along. Until the last part is sent `synced` is false, or `degraded` is true if the channel was in sync before. A server that has lost the document gets it back in parts too. Those are cut from the document and not along transactions, so a check of yours can see a state there that nobody had. A part is measured in bytes only: an authority with `maxUpdateStructs` can still refuse one that holds many small edits.

One transaction that is larger than an update, such as a large paste, is cut between its items, and a text or a row of values between two characters or values. So `maxUpdateBytes` limits a message, not an edit. To keep a paste small, check it before the edit, and limit the document with `maxDocumentBytes`. Others see such a transaction arrive in steps. What it deletes goes last: while a large text is replaced, they see the new text grow beside the old one, and if the upload stops halfway, the old one is still there. Only a value under the same key goes when the new one arrives, which for a nested type is before its content. When others edit the same rich text meanwhile, a few characters next to a cut can keep a format too many. The channel does not cut a transaction that `maxDocumentBytes` has no room for, with the old content beside the new, or one with a value that is too large by itself. After everything before it has arrived it hands that one to `sendUpdate` as it is, for your refusal. Without limits in the reply all goes up as one update.

## Read-only CRDT mounts

A server that withdraws write access may have rejected offline edits.
If a delta cannot settle those edits, the channel requests a complete
snapshot with the empty Yjs state vector (`[0]`). On a valid reply the
mounted document shows the server's state again. Existing facets and
observers stay connected. A missing or invalid correction leaves the
mount unsynced and the channel retries. Edits through nested handles
while read-only stay local and are discarded before a new grant takes
effect. Check `readOnly` before editing.

## CRDT byte budgets

`createCrdtAuthority()` bounds each topic's retained and pending state with
`maxDocumentBytes` (1 MiB by default). Client updates are bounded by
`maxUpdateBytes` (the smaller of 256 KiB and the document limit). Cluster
updates default to the document limit and can set `maxClusterUpdateBytes`.
`admitUpdate()` reports refusals without changing the document. Loading a
persisted document over the limit rejects with `CrdtAuthorityError`. Set the
limits for your largest persisted documents before upgrading.

`maxRootTypes` separately limits the number of named top-level types in a
document to 1024 by default. Pending updates count toward that limit.
Both `acquire()` and `admitUpdate()` can report `ROOT_TYPES_LIMIT_EXCEEDED`.
Within the frame limits, an update that repeats only integrated inserts and
has no delete set returns `DUPLICATE`. If it includes new edits or a delete
set, the replica checks every root it names before applying it.
See [migration guidance](../MIGRATION.md#check-crdt-limits-before-loading-stored-documents)
for the root and client update limits.

Before it applies an update, the authority checks that the anchors of each
item are in order. The check walks the list between the two anchors. One
walk may take 64 steps per `maxSamePositionInserts`, 16,384 by default, and
all walks of one update together four times that. The search for concurrent
inserts has its own budget of 64 steps per `maxSamePositionInserts`. A client
update that needs more is refused with `UPDATE_TOO_COMPLEX`. The length of
the document does not matter to the check.

An authority remembers an update only after proving it redundant. Only
identical bytes from the same source (client or cluster) for the same
loaded document can reuse that result. Each document keeps one repeat of
up to 256 bytes. Larger repeats share eight slots across the authority,
with a limit of 256 KiB each and 1 MiB in total. The least recently used
entries leave first. Unloading a document releases its entries. Raising the
update limit does not raise these memory bounds.

Check `features.documentBudget` on the replica module when detecting support.
`authority.documentBytes(topic)` reports retained and pending bytes for a loaded
topic and returns `null` for an unloaded topic. An edit that arrives before
its predecessors is checked against the parent references already present.
The replica counts pending bytes separately so unrelated edits can proceed
without re-encoding the integrated history.

## CRDT documents whose store waits or fails

A store that only has to wait, for example for a lease that another instance holds, rejects with an error that has a numeric `retryAfterMs`. Once nobody references the replica, the write is repeated after that time (at least 100 ms, a little later when many documents wait) instead of `debounceMaxWait`. `persistNow()` repeats it within its budget, the last time shortly before the end:

```js fragment
if (!(await lease.acquire(topic)))
  throw Object.assign(new Error("another instance is saving"), { retryAfterMs: 1000 });
```

Return `false` only when the data is known to be safe elsewhere, because a replica nobody references is unloaded then. A refused lease does not say that: its holder can have missed the last edit. A replica whose store fails stays loaded and is written once the store works again. Two limits apply to a document that is still not stored a minute after the last reference was released. It no longer keeps a process alive that has nothing else to do, and all such documents of a thread take a 128th of the heap limit (encoded) at most, 32 MiB of 4 GB, because lists of small maps need 25 to 47 times that in memory. A document above half of that raises it to twice its own size. Past that the largest ones are dropped with their unsaved edits, never one that is being written: it goes when that write has failed or was given up. `onError` hears of each, without it the server logs `crdt.edits-dropped` with their number, and a later `persistNow()` does not know them any more. A `store` call that never answers counts as being written, so the limit does not cover it: give the call a timeout of its own. To keep more, raise the heap limit (`node --max-old-space-size`). To accept no edits that may get lost, let `persist.load` reject while the storage is away: no further document opens then.

## Smooth render loops

By default, `createSmoothChannel` schedules frames when you attach `onFrame`.
For a renderer with its own frame loop, pass `mode: 'pull'` and call
`channel.sample(visitor)` each frame. To skip redraws when nothing changed,
call `const frame = channel.sample()` and visit the remotes with
`channel.forEachRemote(visitor)` when `frame.changed` is true.

The visitor receives `(key, x, y, state, freshness)`. The channel reuses its
frame and local views and passes the original state objects. Treat them as
read-only and copy values you need to retain. The client exports
`SmoothRenderMode`, `SmoothSample`, `SmoothLocalSample` and `SmoothRemoteVisitor`.

Pull mode runs no internal frame loop or fallback timer. Keep sampling even
when nothing needs painting so commands flush at the configured `cmdRate`.
Commands are predicted immediately and wait for sync before transmission.
Omit the time argument in a browser. The timestamp from
`requestAnimationFrame` is relative to the browser's time origin, while
`sample(monoNow)` expects the channel's epoch-anchored monotonic clock.

`sample()` and `onFrame` can coexist with independent change tracking. Calling
`sample()` during another sample or attaching `onFrame` in pull mode still
throws.

## Smooth local placements

`createSmoothChannel` from `svelte-adapter-ws/plugins/smooth/client` applies
`snapSpeedPerSec` to local authoritative placements as well as remote motion.
The automatic policy snaps a correction whose speed over `smoothTimeMs` exceeds
eight times the peak of the last 32 tick-like command intervals; before two
measured intervals exist, only a positive numeric ceiling applies. Same-instant
catch-up commands neither establish nor evict that history, and full sync,
reset and prediction overflow clear it. A snap clears the correction and render
sweep while preserving unacknowledged command replay. `snapSpeedPerSec: 0`
disables the speed check; the separate `snapGapMs` rule still applies.

## Smooth wire decoding and acknowledgements

CellSnap decodes each record independently. For repeated layouts with
16 to 96 fields, the decoder can reuse a blank object template. It checks
every field name against the incoming bytes and returns a fresh object.
Only short ASCII names and empty slots are cached. Changing layouts fall
back to ordinary decoding without a reset or another snapshot.

Grouped Smooth updates can change labels and numeric fields together. For
known entities the decoder reuses active numeric streams and waits for the
entire group before retiring a field. An incomplete group leaves the
previous state intact. Between consecutive groups of the same size, a
repeated numeric update reuses the stream lookup for its row. Changing
the entity or field list makes the decoder resolve it again.

Cursor and Smooth append up to 16 bytes of packed numbers directly to
the frame without creating a temporary byte view. The final byte still
uses zeroes for any unused bits.

An owner acknowledgement with one changed text field writes that field
directly into the outgoing frame. The encoder remembers a detached value,
so a short label sliced from a larger string can outlive its source.
