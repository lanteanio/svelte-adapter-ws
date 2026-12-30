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

`snapshotRateLimit` also paces the joins of `presence.hooks.subscribe`, see
[repeated joins](#repeated-joins).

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

For automatic delivery, a presence tracker uses one timer to publish pending
changes across its topics. The first change to start that timer supplies the
platform and async context for the entire flush. A leave after a reconnect
grace period starts in the context of the close. If another member's join has
already started the timer, the leave goes out with that join in the join's
context, even for a different topic. Use the keys in `joins` and `leaves` to
identify the members who changed. The request trace identifies the flush.
Calling `flushDiffs()` yourself publishes pending changes in the caller's
context through the tracker's first platform.

`presence.update` strips the names the server reserves and credential-shaped
ones. The shared default denylist refuses field names longer than 64 UTF-16
code units before the memo looks them up or the matcher scans them.

A `presence-snapshot` request names the base topic in 1 to 256 UTF-16 code
units. Longer or malformed names and names starting with `__` are ignored
before they use a token or a queue slot.

### Repeated joins

Each join sends the roster to the client and announces the member to the room.
`presence.hooks.subscribe` therefore paces joins separately from snapshot requests.
It uses the same `snapshotRateLimit` settings but raises the join token budget to
at least `maxTopicsPerConnection` (default 100). A new page or reconnect can
join all 100 rooms at once with the defaults.

With a nonzero cooldown, each socket can start at most 4,096 distinct joins
before the first cooldown expires, even with more tokens. The queue holds
twice the join burst in distinct topics, with a minimum of 512 and a maximum
of 4,096. When the queue is full, the plugin drops further joins that need
to wait. The base subscription still works, but the client stays out of
that roster until a new join succeeds.

For example, suppose a fresh socket requests as many distinct topics as
`maxTopicsPerConnection` allows at the same instant. With 10,000 topics and
the default pacing, the queued joins run after 250 ms. The plugin does
not retry the 1,808 dropped joins.

| Topics requested | `snapshotRateLimit` | Joined at once | Queued | Dropped |
| ---: | --- | ---: | ---: | ---: |
| 100 | default | 100 | 0 | 0 |
| 10,000 | default | 4,096 | 4,096 | 1,808 |
| 10,000 | `{ cooldownMs: 0 }` | 10,000 | 0 | 0 |
| 10,000 | `false` | 10,000 | 0 | 0 |

A zero cooldown keeps the token budget. `snapshotRateLimit: false` disables
pacing for both snapshots and joins. Neither changes the membership limit.

By default, leaving and rejoining a room within 250 ms of the last join makes
the new join wait at least for the rest of that cooldown. Fields set by
`presence.update` while it waits appear with the join, up to one update's limit
(`maxFieldsBytes`). Leaving before then cancels the join.

A direct `presence.join()` bypasses pacing, so a `subscribe` hook of your own
should call `presence.hooks.subscribe(ws, topic, ctx)` instead. Such a hook
decides about every topic a client asks for, and returning nothing admits.
Return `false` or a reason for each topic it does not know before you call the
presence hook, and return the result of that call.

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
`replay.handleReplay(ws, msg.topic, msg.since, platform, msg.reqId, msg.epoch, msg.event)`.
Let that helper wait for pending subscriptions. `ws.isSubscribed()` alone cannot tell
whether the subscription has settled. Refusals arrive on `__replay:{topic}`
as `denied` events whose `data.code` describes the refusal.

Publish everything numbered on such a topic through the buffer, and give
other events on it, such as a typing indicator, `{ seq: false }`. Otherwise
`platform.publish()` numbers them apart from the buffer. When the last message a
client saw is one of them, its next request ends in `truncated`. The buffer
recognizes them by the event name that the client sends along, so pass
`msg.event` on, and do not use the names of its own messages for them.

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

### More topics than `maxTopics`

When one more topic than `maxTopics` gets its first message, the topic that was idle longest is dropped: it loses its messages and keeps its number and epoch. Its next message takes the next number in the same epoch.

- A client that has seen the last message goes on with live messages, also after a reconnect. It does not load again.
- A client that missed a message gets `truncated`. `read()` answers `complete: false`, and `since()` with an epoch answers `null`.
- `seq()` and `currentEpoch()` go on answering. Such a read does not bring the topic back, the next message does.
- A dropped topic without a message for 24 hours is forgotten: it starts again at 1 in a new epoch. The buffer remembers up to 10,000 dropped topics and forgets the ones dropped first.

Dropped topics do not count towards `maxTopics`. Set it above the number of topics in use at the same time, or clients that miss a message load everything again. The buffer warns once per process when as many dropped topics as `maxTopics`, but at least 10 and at most 100, get a message again within an hour ([`replay.dropped-topics-in-use`](errors.md#adapter-err-replay-dropped-topics-in-use)). Finished topics that stay quiet give no warning.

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

`platform.requestTopic` resolves at `timeoutMs` with the replies that have
arrived. In production, `platform.request` calls with a timeout of 500 ms or
longer share a timer and expire at the first 250 ms tick on or after the
deadline. Replies and disconnects cancel pending deadlines immediately.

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

With [several workers](./deployment.md) `{ seq: false }` is required as the last argument
of `publish()`. Without it `throttle()` throws, and what `debounce()` holds back never
goes out:

```js fragment
cursors.publish(platform, "cursors", "moved", { id, x, y }, { seq: false });
```

Each worker also has a timer of its own.

## Waiting for a lock

Use `locks.withLock(key, work, { maxWaitMs })` to limit how long you wait for
the lock. Leave `maxWaitMs` out to wait without a time limit. Use a finite
number from 0 to 2147483647 milliseconds (about 24 days).
An invalid value, including `Infinity` or a numeric string, rejects the promise
before `work` runs, even if the lock is free.

If the wait expires, the promise rejects with `code: 'LOCK_TIMEOUT'`. The timer
does not limit how long `work` can run. If `maxWaitersPerKey` callers (default
1000) already wait for the key, the next caller gets `LOCK_QUEUE_FULL` instead.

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

`timeoutMs` limits one HTTP attempt. `callbackTimeoutMs` limits each call to
`transform`, `url`, `validateUrl`, `resolve` or `idempotencyKey`. Both default to
10000 milliseconds and take values from 1 to 2147483647 inclusive. Neither
accepts `Infinity`.

`maxRedirects` takes an integer of 0 or more (default 5). The `retry` object
sets the limits for each URL, including each redirect target.

| Option | Accepted values | Default |
| --- | --- | --- |
| `retry.attempts` | Integer of 1 or more, including the first attempt | 3 |
| `retry.initialDelayMs` | 0 or more milliseconds | 100 |
| `retry.maxDelayMs` | 0 or more milliseconds | 5000 |
| `retry.backoffMultiplier` | 0 or more | 2 |

Use `retry: { attempts: 1 }` to disable retries and `maxRedirects: 0` to
disable redirects. The two delays and the multiplier also accept `Infinity`.
A `maxDelayMs` below 1 sets a ceiling of 1 ms. Even if you set a higher
ceiling, no retry timer exceeds 2147483647 ms.

For these limits, numeric text such as `'0'` from an environment variable
counts as a number. A missing value or `null` selects the default. With an
invalid limit, such as empty text or `retry: false`, `deliverWebhook` sends
nothing and returns `{ ok: false, attempts: 0, err }`. The error names the option.

By default, `deliverWebhook` generates a stable `idempotency-key` header.
An `idempotencyKey` callback can return `null` or `undefined` to omit it, or
a string of at most 256 characters. Only tab, printable ASCII (`U+0020` to
`U+007E`) and `U+0080` to `U+00FF` in Latin-1 are allowed. Hash or encode
other text before returning it. An invalid key gives the same zero-attempt
result without counting as an endpoint failure.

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

A Smooth group can include new entities, removals and plain positions
alongside field changes. When an entity introduces a field, other entities
in the group can use its name immediately. The client can reuse existing
numeric streams and applies the group only after reading the complete frame.
A truncated value, a nonfinite coordinate, extra bytes or nonzero padding
leave the previous state and field dictionaries unchanged. The decoder
discards new streams from a rejected group even when another entity
already uses the same field name.
The decoder reuses the field order when a known entity sends the same
fields in the same row of consecutive groups. When a field starts changing
again, the decoder can reuse the new order on the very next update.
For example, a moving entity may send `x` and `y` every tick and add
`hp` for two ticks. The second of those ticks can repeat all three
fields. A repeat needs a nonempty numeric field list.
A rejected change leaves the clock, the previous order and the stream
values available for the next group.
A removal in a group or a standalone frame clears the cached order only
after the full frame passes these checks. Reassigning the entity's ID
also clears the order. Several new entities can take the IDs of entities
absent from the group. The client can keep the other streams in place
even if more rows follow. When a removal left an ID without a state,
the decoder checks that the new state still fits. Inline keys can occupy
space without taking an ID.
If a later row refers to a reassigned ID, the decoder resolves it against
the new assignment. If a displaced entity returns, its first update
supplies a fresh set of fields.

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

## CRDT documents (replicas, sync, persistence)

You can pass `createCrdtWireCodec()` directly to `platform.publishWire` and `platform.sendWire`. With `{ binary: false }` the factory returns `null`. If you choose the setting at runtime, check the result before passing it on.

An encoder must accept an unknown payload and return `null` for values it cannot encode.

The building blocks for conflict-free shared documents: every participant holds a local replica, concurrent edits merge to the same value everywhere without a transform step, and reconnect/offline recovery is one idempotent state-vector exchange. The high-level surface lives in [svelte-realtime](https://github.com/lanteanio/svelte-realtime)'s `live.doc()` / `live.map()` / `live.array()`; the adapter ships the primitives for apps composing their own wire. Built on [yjs](https://github.com/yjs/yjs) (a regular dependency, loaded only when these subpaths are imported). Only [`applySyncAnswer`](#sync-answers-for-a-document-of-your-own) takes a Yjs document. To everything else on the public surface documents are opaque bytes.

```js fragment
// Server: the per-topic authoritative replica set + the persistence schedule.
import {
  createCrdtAuthority,
  normalizeCrdtAccess,
} from "svelte-adapter-ws/plugins/crdt/replica";
import {
  connectionAcceptsCrdtV2,
  createCrdtWireCodec,
  CRDT_TOPIC_PREFIX,
} from "svelte-adapter-ws/plugins/crdt";

const authority = createCrdtAuthority({
  persist: {
    load: (topic, { signal }) => db.loadSnapshot(topic, { signal }), // once per cold topic; concurrent joins coalesce
    store: (topic, bytes, { signal, deadline, attempt }) =>
      // debounced, compacted, flushed on empty
      db.saveSnapshot(topic, bytes, {
        signal,
        timeout: deadline && deadline - Date.now(),
      }),
  },
});
const codec = createCrdtWireCodec();

// A joiner syncs: reference the replica, answer with exactly what it lacks.
await authority.acquire(topic);
const reply = {
  // diff: the missing structs (full state for a new client), format: how to read them,
  // pieces: only for a document that takes long to build from one update
  ...authority.answerSync(topic, clientStateVector, connectionAcceptsCrdtV2(ws)),
  sv: authority.stateVector(topic), // so the client can upload what the SERVER lacks
  maxUpdateBytes: 262_144, // the limit of the authority: a larger upload comes in parts
};

// Merge a new edit; duplicate or already-held state returns null.
const bytes = authority.applyUpdate(topic, updateBytes);
if (bytes)
  platform.publishWire(
    CRDT_TOPIC_PREFIX + topic,
    "crdt",
    { op: "update", bytes: Array.from(bytes) },
    codec,
    { excludeWs: sender },
  );

// The last leaver: the final store runs before the replica unloads.
authority.release(topic);

// Graceful shutdown: flush, then act on what did NOT land. destroy() discards.
// In the `dispose` hook of hooks.ws, when the last visitors have left.
const flushed = await authority.persistNow(); // bounded by flushTimeout (default 10s)
if (!flushed.ok)
  console.error("crdt documents not persisted", flushed.dirty, flushed.failed);
authority.destroy();
```

`ok` is exactly `flushed.dirty.length === 0`, so an authority configured with no `persist.store` hook reports `ok: false` for any topic holding edits - it has nothing to make them durable with, and the snippet above logs on shutdown for an in-memory-only setup.

`answerSync` sends the whole document in the Yjs v2 update format, `format: 2`, when the client reads it and it is shorter. That is what a first load gets, and an answer that takes back rejected edits. In our measurements a rich text of 300 paragraphs with 5,000 edits went from 659 to 405 KB, sent as base64 in JSON, a board of 200 cards after 5,000 moves from 81 to 62 KB, and a list of 1,000 objects stayed at 105 KB. Every other answer is v1, `format: 1`: a document in which edits wait for others, or with a value in an embed or a format that v2 would change (a key `__proto__`, half of a surrogate pair), and all that an open document still lacks. Live edits and uploads are v1 as well, because one typed character takes 38 bytes instead of 31 on the wire in v2. `authority.diff(topic, stateVector)` always gives v1. Send `format` and `sv` along with `diff`: the channel refuses bytes that do not fit `format`, stays `degraded` and asks again.

Yjs can take seconds to build a large document from one update when many people wrote at the same places. For such a document `answerSync` adds `pieces` to a first load in v1, and the channel builds the document from several updates, in an order that takes a fraction of the time. Send `pieces` along as well. A client that does not know the field ends with the same document.

### Sync answers for a document of your own

An application that keeps its own `Y.Doc` instead of a channel, in the browser or on the server, brings the answer into it with `applySyncAnswer`:

```js fragment
import * as Y from "yjs";
import { applySyncAnswer } from "svelte-adapter-ws/plugins/crdt/sync";

const doc = new Y.Doc();
applySyncAnswer(doc, reply, "server"); // like Y.applyUpdate, the last argument is the origin
```

It reads `diff` in the `format` of the answer and builds the document from `pieces` where the answer has them, all in one transaction. The bytes can be a `Uint8Array` or the array of numbers that JSON makes of them. An answer without `diff` changes nothing. To copy a document on the server, for a check of your own for example, ask for it without a state vector: `applySyncAnswer(doc, authority.answerSync(topic, null, false))`. The document has to come from the yjs that the adapter uses, so the function throws when two versions of yjs are installed and `doc` is from the other one.

### The client channel

```js fragment
// Client: the channel owns the local replica and the recovery loop.
import { createCrdtChannel } from "svelte-adapter-ws/plugins/crdt/channel";

const channel = createCrdtChannel({ transport: { sendUpdate, sync, close } });
const cards = channel.map("cards");
cards.onChange((keys) => render(keys));
cards.set("c1", { title: "hello" }); // optimistic until the first sync
```

When you overwrite one map key many times in a transaction, the final value
can be small even if merging its earlier values takes substantial temporary
memory. This is most visible with `gc: false` on a plain `Y.Doc`. The client
channel groups long runs of deleted items before Yjs merges the remaining
groups. If only the last value matters, set it once. Splitting work into
batches also changes which intermediate values observers can see.

Edits before the first sync or while disconnected appear locally right away.
A writable sync uploads them. If the server grants read-only access, the
channel keeps the local view until it receives a complete server snapshot,
then corrects the existing facets and calls their `onChange` handlers before
reporting `synced`. That also happens when write access returns in the
meantime: the rejected edits are never sent, and `readOnly` stays true until
they are gone. An edit of a nested type while the document is read-only is
taken back in the same way. Read nested types from the facet again once
`synced` is reported, the ones from before no longer belong to the document.
Disable editing while `channel.readOnly` is true.

What a client uploads after a sync can be larger than one update may be, for example after an hour without a connection. Name the limits of your server in the sync reply: `maxUpdateBytes` and `maxDocumentBytes` of the authority and `maxFrameBytes`, the `platform.maxPayloadLength`. The channel then sends such an upload in parts. After each part it calls `sync` again, and the `sv` of the reply decides what comes next. So answer a sync after the updates that came before it on the connection; a part that is missing in the reply goes up again a second later, then after 2, 4 and up to 30 seconds, and at once after a reconnect. The channel does not give up, and `degraded` is true from the first part that the server did not take. A part consists of whole transactions, which means that the server, a check of yours and other people only see states that the user had. Edits made meanwhile wait and go along. An edit of somebody else that waits in the document for one that got lost does not hold the parts up: it goes along with the last one. Until the last part is sent `synced` is false, or `degraded` is true if the channel was in sync before. The next sync shows whether the last one arrived as well. For a delete it needs the `diff` for that, so leave an empty one in the reply too. A server that has lost the document gets it back in parts too. Those are cut from the document and not along transactions, so a check of yours can see a state there that nobody had. A part is measured in bytes only: an authority with `maxUpdateStructs` can still refuse one that holds many small edits.

One transaction that is larger than an update, such as a large paste, is cut between its items, and a text or a row of values between two characters or values. So `maxUpdateBytes` limits a message, not an edit. To keep a paste small, check it before the edit, and limit the document with `maxDocumentBytes`. Others see such a transaction arrive in steps. What it deletes goes last: while a large text is replaced, they see the new text grow beside the old one, and if the upload stops halfway, the old one is still there. Only a value under the same key goes when the new one arrives, which for a nested type is before its content. When others edit the same rich text meanwhile, a few characters next to a cut can keep a format too many. The channel does not cut a transaction that `maxDocumentBytes` has no room for, with the old content beside the new, or one with a value that no update can carry. After everything before it has arrived it hands that one to `sendUpdate` as it is, once for a connection, for your refusal. From then on `degraded` is true and later edits stay in the page, until what was too large is changed or deleted there. A value that is larger than a part goes alone, if one update and one message can hold it. A server that has lost the document gets back all but such a value and what refers to it. Without limits in the reply all goes up as one update.

A transport may also supply `ingress`, the bind target of a `crdt.update:1` binary ingress binding, and `canSendBinaryUpdate(byteLength)`: the channel then sends each update the predicate allows as raw bytes over that binding and uses `sendUpdate` while the binding is not live or the predicate refuses. The server side decodes it with `decodeCrdtIngressUpdate` from `svelte-adapter-ws/plugins/crdt`; the decoded `bytes` is a view of the received frame, so copy it before keeping it past the ingress `route` call.

### CRDT binary client sink

Importing this browser entry advertises `crdt.protocol:1` before the first
hello and installs the binary sink. Register a handler to route each decoded
opaque update to the correct mounted replica; retain the returned unsubscribe
function for component teardown.

```js fragment
import { onCrdtFrame } from "svelte-adapter-ws/plugins/crdt/client";

const off = onCrdtFrame(({ topic, op, bytes }) => {
  replicas.get(topic)?.apply(op, bytes);
});

// on component teardown
off();
```

A collaborative `text` facet additionally exposes **position anchors that survive concurrent edits** - the primitive a selection or cursor highlight needs so it stays on the same characters as other users type around it. `text.anchorRange(start, end)` encodes a `[start, end)` range as opaque bytes; `text.resolveRange(bytes)` maps them back to current `{ start, end }` offsets on any converged replica, after arbitrary concurrent inserts and deletes. The start binds right and the end binds left, so an insert exactly at either edge stays outside the range while one strictly inside extends it. The two offsets may come in either order, such as the anchor and focus of a browser selection. Two equal offsets are a caret: it stays a caret, in front of text that others insert there. Deleting the anchored text collapses the range to a caret at the deletion point, and a malformed or unresolvable blob returns `null`. `anchorRange` is a read (no write access). The bytes are opaque - no CRDT-library type crosses the API - so they ride a presence roster or any side channel; this is what `svelte-realtime`'s `live.multiplayer({ selections: 'crdt' })` is built on.

The properties that make it correct: the merge is commutative and idempotent, so apply order never matters and replaying overlap is a no-op - which collapses every recovery path (reconnect, offline, a frame lost to backpressure) into the same two-way exchange: the client sends its state vector, applies the server's diff, and uploads `encodeStateAsUpdate(localDoc, serverVector)`. The local replica IS the offline queue; there is no frame bookkeeping to lose. A dependency gap after any apply (the fingerprint of a lost frame, whatever dropped it) schedules a debounced resync through the same exchange - and because that detector needs a causally-later update to expose the gap, the healthy channel also runs the exchange on a low-frequency background cadence (`reconcileIntervalMs`, default 30s, `0` disables; finite values above 2147483647 ms are capped at that timer limit), so a lost frame with no successor - the last edit before everyone goes idle - converges within one cadence tick instead of standing until the next reconnect. If the server lacks the missing edit as well, its answer leaves the gap open. The channel then asks again at that cadence only and writes one `client.crdt.gap` warning with the topic to the browser console; an update that fills the gap still heals it at once. If that update is lost on the way to a tab, later edits of the same client make the tab ask again at once, unless they only continue edits that already wait there; then it heals at that cadence. An in-sync exchange uploads nothing and gets an answer without a diff: 234 bytes both ways for a rich text after 5,000 edits. A state vector does not cover deletions, so the channel names them with one more entry once they take more than 32 bytes: a client id made of their hash, with clock 0. Pass the vector on as it is, and send a `diff` of no bytes as such. A server that answers with plain Yjs sends all deletions with each answer. The server re-runs the document guard on each exchange (that is also how a mid-session permission change reaches a connected client), so a guard that queries a database sees roughly one call per mounted client per cadence. Persistence is never on the message path: the authority captures a consistent full-state snapshot and writes it on a debounce/max-wait/compaction schedule, with the final store gating the unload so a dirty replica is never destroyed - and stores for one topic are chained so they can never race each other out of order.

The scheduled path is best-effort - a rejected store retries at the max-wait cadence and the operator watches `onError` - but an explicit `persistNow()` is not, because a caller that awaits it is usually about to exit. It resolves (never rejects) to `{ ok, durable, declined, failed, timedOut, dirty }`, so a shutdown path can tell "every store rejected" from "everything is durable" instead of both looking like success, and it is bounded by `flushTimeout` (default 10000 ms; per call `persistNow(topic?, { timeout })`, `Infinity` to wait indefinitely) so one wedged backend cannot hold the process open until the orchestrator kills it. It waits for the edits made before the call. Later ones are listed in `dirty` as long as they are not stored, so a visitor who keeps typing does not hold it up. `ok` is exactly "nothing is left unconfirmed", so `if (result.ok) authority.destroy()` can never discard bytes - and `destroy()` discards pending edits by contract, so check the flush result before calling it. On expiry the unfinished topics are reported in `timedOut` and their `store` call's `AbortSignal` fires; that write is then abandoned - whatever it eventually answers is discarded, the replica goes back to dirty, and a fresh full-state write is scheduled - so a flush that gave up can never leave unwritten bytes looking stored. It is one rescheduled write, not an unbounded retry loop: if that one also never settles, only the next `persistNow()` recovers the topic - editing does not, because the edit's own write queues behind the wedged one - which is why a deployment that can wedge a write wants a periodic flush, such as `setInterval(() => authority.persistNow(), 60_000)`, and why a shutdown path should act on `dirty` rather than flush and exit. Leave an interval longer than the budget (10 seconds by default), and take a budget longer than your slowest write: a write that is not done when the budget ends is given up. A write that a second, longer-budget `persistNow()` is still waiting on is left running, and the `deadline` it was handed is that longer flush's: the shortest budget in the process decides for nobody but itself.

A store that only has to wait, for example for a lease that another instance holds, rejects with an error that has a numeric `retryAfterMs`. Once nobody references the replica, the write is repeated after that time (at least 100 ms, a little later when many documents wait) instead of `debounceMaxWait`. `persistNow()` repeats it within its budget, the last time shortly before the end:

```js fragment
if (!(await lease.acquire(topic)))
  throw Object.assign(new Error("another instance is saving"), { retryAfterMs: 1000 });
```

Return `false` only when the data is known to be safe elsewhere, because a replica nobody references is unloaded then. A refused lease does not say that: its holder can have missed the last edit. A replica whose store fails stays loaded and is written once the store works again. Two limits apply to a document that is still not stored a minute after the last reference was released. It no longer keeps a process alive that has nothing else to do, and all such documents of a thread take a 128th of the heap limit (encoded) at most, 32 MiB of 4 GB, because lists of small maps need 25 to 47 times that in memory. A document above half of that raises it to twice its own size. Past that the largest ones are dropped with their unsaved edits, never one that is being written: it goes when that write has failed or was given up. `onError` hears of each, without it the server logs `crdt.edits-dropped` with their number, and a later `persistNow()` does not know them any more. A `store` call that never answers counts as being written, so the limit does not cover it: give the call a timeout of its own. To keep more, raise the heap limit (`node --max-old-space-size`). To accept no edits that may get lost, let `persist.load` reject while the storage is away: no further document opens then.

The hooks receive the context they run in: `store(topic, bytes, { signal, deadline, attempt })` and `load(topic, { signal })`. `attempt` counts consecutive writes of the same unstored state that did not confirm - 1 after a durable write, and 1 however fast the edits arrive against a healthy backend - and `signal` also aborts when the topic is erased with `drop()` or the authority is destroyed. Honouring `signal` is optional; a host that ignores it can see the rescheduled write overlap the one it abandoned, so honour it if you want a topic's writes strictly serialized. `deadline` is the epoch-ms reading at which the LAST flush waiting on that write stops waiting (`null` when nothing bounds it), taken when the write is dispatched; a flush that joins a write already in flight cannot widen the reading the host took, so a host that must keep a write alive for whoever is still waiting bounds on `signal` as well. A call cancelled by `drop()` or `destroy()` does not reach `onError` - tearing down is not a persistence fault - while one cancelled by a flush deadline does, and only the flush-deadline case re-dirties the record and reschedules, since an erase or teardown has no record left.

`normalizeCrdtAccess` is the one definition of the `{read, write, comment}` access record both layers share: a boolean widens to all three rights, a partial record defaults missing rights to false. Granting write access trusts the writer with the whole document, including other writers' edits: any writer can overwrite or delete existing items in the shared document regardless of client ID, and Yjs client IDs are not bound to authenticated principals. Applications that require per-user attribution or integrity must enforce it in their own data model. The `comment` right is carried and cached in the access record, while no built-in comment-only update path exists because the server cannot structurally verify that a client update touches only comment metadata without exposing a write bypass.

### Byte budgets and atomic admission

`createCrdtAuthority` bounds both single updates and total retained document state by default so untrusted peers cannot grow server memory without limit:

- `maxUpdateBytes` (default `Math.min(262_144, maxDocumentBytes)` / up to 256 KiB): hard byte ceiling for a single client update (`source: 'client'`, the default). Oversized `Uint8Array` or `number[]` inputs are refused before copying or decoding.
- `maxDocumentBytes` (default `1_048_576` / 1 MiB, minimum `2`): hard byte ceiling for total retained document state per topic, measuring canonical encoded state PLUS unintegrated Yjs `pendingStructs` and `pendingDs` buffers. No update takes a document past it, and a client update that would take one within a few hundred bytes of it can be refused as well. What an update deletes is taken off first, so a full document can still be cut down.
- `maxClusterUpdateBytes` (default `maxDocumentBytes + maxUpdateBytes`): separate single-update byte ceiling for trusted cluster/relay updates passed with `{ source: 'cluster' }`, still subject to `maxDocumentBytes`. If you set it, leave it well above `maxUpdateBytes`: an instance that refuses what another has accepted holds a different document from then on.
- `maxRootTypes` (default `1_024`, `Infinity` for no limit): root types per document, such as `doc.getText('notes')`. Yjs looks up the name of a root type by walking all of them, for every map key and every other item without neighbours. The authority saves itself that when it encodes a document, but a browser that gets many such items does not. An update past the limit is refused with `ROOT_TYPES_LIMIT_EXCEEDED`, from clients and from the cluster, and `persist.load` rejects a stored document past it. Raise it for an app that keeps one root type per record, or keep the records in one `Y.Map`.
- `maxSubdocuments` (default `1_024`, `Infinity` for no limit): subdocuments (`new Y.Doc()` as a value) in a document. Yjs keeps about 3 KB in memory for each, however few bytes it sends for it. A client update that would add more is refused with `UPDATE_TOO_COMPLEX`. Updates with `{ source: 'cluster' }` are not, and a stored document with more still opens and takes other edits. Raise it for an app that keeps one subdocument per record.
- `maxUpdateStructs` (default `Infinity`): items in a single client update. One past the limit is refused with `UPDATE_TOO_COMPLEX`. A large paste or undo has thousands of items, and `maxUpdateBytes` bounds them already.
- `maxUpdateCopies` (default `268_435_456`, `Infinity` for no limit): array values a browser may copy for a single client update. Numbers, strings and plain objects that one client adds to a `Y.Array` next to each other form one run, and Yjs copies the rest of the run at every place where an update changes it. The authority cuts its own copy of the run in halves first, so tens of thousands of places take it a fraction of a second, and it sends a run that comes with an update in the parts it ends up in. But a browser that has the run already needs about a second for an update at the limit and minutes for the largest one, so an update past the limit is refused with `UPDATE_TOO_COMPLEX`. By default one update can replace 5,000 values scattered over a run of 100,000, every third one of 30,000, or delete every other one of 23,000. Deleting two of every four values of 60,000 is refused: every browser would stand still for four seconds. Replacing or adding many values next to each other is not affected, and neither is an update with up to 16 changes. If your app changes more at once, raise the limit, make the change in several transactions while connected, or store records as `Y.Map`s, which form no runs. Values and deletes that wait for an earlier update count together when they arrive. `{ source: 'cluster' }` and stored documents have no such limit.
- **Typed admission (`admitUpdate`):** Returns `{ ok: true, applied: true, bytes, code: null, documentBytes }` when applied, `{ ok: true, applied: false, bytes: null, code: 'DUPLICATE', documentBytes }` for idempotent duplicates, or `{ ok: false, applied: false, bytes: null, code, limit?, actual?, documentBytes? }` with `code` in `'UPDATE_TOO_LARGE' | 'DOCUMENT_TOO_LARGE' | 'ROOT_TYPES_LIMIT_EXCEEDED' | 'UPDATE_TOO_COMPLEX' | 'MALFORMED_UPDATE' | 'UNLOADED' | 'DESTROYED'`. `applyUpdate(topic, bytes, options?)` delegates to `admitUpdate` and returns `Uint8Array | null`. `documentBytes` in a result is what the document holds at most, `documentBytes(topic)` reads the exact size (or `null` when unloaded). The authority merges adjacent deleted items when it encodes the document. After edits that deleted nothing, such as typing or adding a new key, saves and sync replies skip that pass.
- **Structural admission:** an update is decoded and dry-run against the replica before Yjs applies it, so live subscribers and a replica rebuilt from `diff()` cannot end up with different documents. An editor that reconnects uploads everything its replica holds, including what others sent it, so a struct that does not fit never costs the rest of the update. An item whose neighbours are in different lists goes into the list of its left one. An empty struct takes the place of an item whose parent is not a container. A struct that contradicts the replica, because its client used the same ids twice, is left out, and an update with nothing else in it is a `DUPLICATE`. An embed, a format or an older JSON value nested more than 512 levels deep goes in as deleted, because encoding the document could run out of stack. An array or map value that deep makes an update malformed. A client's update that nests containers more than 512 levels deep is refused with `UPDATE_TOO_COMPLEX`, because Yjs deletes a container with a call for each level in it and runs out of stack after one to two thousand. One that waited for a missing update, or comes from another instance, goes in as an empty struct when it would lie deeper, so that nobody else's update is refused for it. A stored document may hold deeper ones, also when it reaches an instance that has nothing of it yet. An update that deletes more than 512 levels of them at once is refused in the same way; delete such a container from the inside, up to 512 levels at a time. `MALFORMED_UPDATE` means that the framing is malformed or that no item of a client's update lands in the list its editor put it into; the editor should then load the document again. `persist.load` and updates with `{ source: 'cluster' }`, which another instance accepted, are refused with it for malformed framing, or if an item still has no place on which all replicas agree after the authority chose new neighbours for it. No update is known that leads to the second.
- **Items with anchors out of order:** a Yjs item names its left and right neighbour. `Y.UndoManager` can restore content between two units that were never next to each other, or in reverse order, and Yjs then places the item differently live and from stored state. Such an item keeps its left anchor and gets the right one of the item holding it, or the reverse if it has no left one. Every instance picks the same pair, and what `Y.UndoManager` restores ends up where the editor that sent it shows it.
- **Replacing a map value:** When one value replaces the current entry of a key, the authority checks the value and the deletion together. A concurrent edit of the same key, a nested container or an update that could release waiting edits still goes through the full check.
- **Map deletes after undo:** an undo can restore several values of one map key as a single item. A map shows the last one, so the others go out as deleted. A later delete can include the preceding deleted values so editors that kept them together can remove the whole item. Broadcast the `bytes` of an applied result, even when they differ from the input. The next stored snapshot includes the resulting state.
- **Many inserts at one place:** Yjs compares a new item with every item between its anchors. A client update gets 16,384 of these comparisons (64 times `maxSamePositionInserts`, default `256`, `Infinity` for no limit), and as many again for items whose place does not follow from the one their writer put there just before. Past the first 16,384, all items of the update get the neighbours at their place as anchors, so that neither the server nor a connected browser has to compare them again while the document stays open. Whoever opens it from its bytes starts anew, see [documents that take long to build](#documents-that-take-long-to-build). An item whose place is not found even so goes directly next to its own anchor, for example a single entry at a place where others added 17,000. If only parked items an update releases cost that much, the update itself stays as it is. Nothing is refused, and the cost of placing an update's items grows with its size, not with the document. The editor that sent a changed update keeps the anchors it chose. It can then show another order than everybody else, at once if a place was not found and otherwise for what somebody else added there meanwhile and sends later. Sending it the `bytes` does not change that, loading the document again does.
- **Updates that arrive out of order:** what refers to content the document does not have yet waits. Once an update fills the gap, the structs it releases go out with it, so a viewer who joined in between gets them too. A long row of structs that wait for each other takes Yjs seconds with every character of the client at its end. The authority therefore keeps them away from its own Yjs, and at most 1,024 structs may wait in a document. An update that has to wait past that is refused with `UPDATE_TOO_COMPLEX`, and what it deletes stays. Deletes for clocks a client has not reached yet wait in the same way, and only about as many may wait as a later edit could afford to have cut (around a thousand by default), so one client cannot pre-place deletes that make another's next edit too complex to apply; a client update past that count is refused with `UPDATE_TOO_COMPLEX` as well. Ask the editor to sync then: its next upload has what was missing. If some of the content in an update fits, that content and the deletes are applied, and the rest is left out until the editor syncs again. Updates with `{ source: 'cluster' }` and stored documents keep more, but past 4,096 `diff()` with a state vector leaves them out until they fit. Without one it returns the whole document, for a store. Send the `bytes` to the sender as well when they are not the ones it sent. Something its update released can have been dropped, and what it adds beside that later would be missing for everybody else. Another client can have parked structs under the ids the sender uses next, and what it types under those is a `DUPLICATE` until its Yjs hears of them and takes a new client id.
- **Deletes over a long list:** when a transaction ends, Yjs merges what it deleted piece by piece and moves everything behind each piece, seconds for a list of a hundred thousand items that was built in small pieces. When more than 1,024 items are to be merged, the authority and the client channel do it in one pass, after observers, undo managers and editor bindings have read the deleted content. Reading `doc.gc` in a `beforeTransaction` callback during format cleanup does not discard the deleted text. The document is the same as with plain Yjs. A `Y.Doc` of your own does not have this.
- **Persistence loads and diffs:** `persist.load` snapshots are validated against `maxDocumentBytes` (both raw length and post-load retained+pending size) and structural integrity before loading; rejected loads leave the topic unloaded and reject `acquire()` with `CrdtAuthorityError` (`code: 'DOCUMENT_TOO_LARGE' | 'ROOT_TYPES_LIMIT_EXCEEDED' | 'UPDATE_TOO_COMPLEX' | 'MALFORMED_UPDATE'`, optional `limit`/`actual`). `diff(topic, stateVector)` bounds and validates `stateVector` and falls back to the canonical full state whenever a differential update would exceed full state or `maxDocumentBytes`. For a small update, the authority can skip encoding the full document when the number of stored Yjs structs already proves the update fits. An empty state vector asks for the whole document, so the authority can send the same bytes it used to check the size. Detect this capability via `features.documentBudget`.

### Documents that take long to build

Yjs builds a document in another order than the one its updates arrived in, and can compare far more items for that than it did for all of them together. The authority counts the comparisons before it opens a stored document, and before it takes a whole document from another instance into an empty replica. When the order of Yjs takes long, it builds the document in pieces, in an order that follows how the document was made. The result is the same document, byte for byte.

- **What is refused:** a document that takes more than 4,194,304 comparisons in both orders. A made-up one close to that opened in 1.3 seconds on a test server, the counting included. `acquire()` then rejects with `UPDATE_TOO_COMPLEX`, and `admitUpdate` returns it for the document of another instance. Whoever asks for a refused document again is answered at once. An open document is never refused for this: updates go into the document in memory, which is not built again.
- **What to do then:** replace the stored document, or open it with a larger `maxSamePositionInserts`. That raises the limit in proportion, and `Infinity` removes it. A smaller value does not lower it, so a server that is stricter with client updates still opens every document.
- **In a browser:** a page that opens the document builds it as well. With `pieces` in the first [sync answer](#sync-answers-for-a-document-of-your-own) it takes the same short way as the server. A page that already holds a part of the document builds the rest as one update.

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

`sample()` and `onFrame` can coexist with independent change tracking. With
`onFrame` attached, `sample()` reads the latest state and the last painted
coordinates, and neither sends commands nor advances playback. `sample()`,
`stats()` and `shoot()` only read the server clock estimate, so calling them
between paints leaves the drawn motion unchanged. Calling `sample()` during
another sample or attaching `onFrame` in pull mode still throws.

After a manual `resync()` or a prediction overflow the channel rebuilds from the
server's reply and drops entities missing from it, even when the page is hidden
and shown before the reply arrives.

Each reply replaces the roster: earlier updates and removals yield to it, while
later ones remain, including a cell-batch removal of a peer first named by the
reply. This also holds when the socket delivers the reply and later frames in one
read or `sync()` awaits an RPC wrapper. Return the reply object from the client's
event to `transport.sync()` directly or by a shallow copy so that order can be
retained. If you also copy the `states` array, keep its row objects and the
reply's topic, caller, timestamp and acknowledgement fields.

Keep the original `states` array, or the original reply object if it omits
`states`, when channels share an answer, headers repeat, replies can arrive after
a timeout, or application events look like sync replies. An empty copy has no row
to identify it. The client cannot distinguish identical headers, and it keeps a
limited set of headers based on how many syncs overlap. A delayed copy can
therefore lose its place when other channels keep syncing.

If `wire.state.unpack` calls `resync()` while the channel is restoring a roster
after refocus, the channel stops decoding that reply. The replacement request
keeps its own incoming updates, even if the decoder throws. Calling `destroy()`
from the decoder also releases the topic subscription, including during the first
replay of a cached update.

A new roster clears earlier cell placements. Until a valid cell update places a
peer again, a removal from any cell can remove that peer. A later placement
protects it from removals sent to its previous cell. An update on the base topic
changes state without changing the placement.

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
