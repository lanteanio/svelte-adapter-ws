# Client stores

[Overview](../README.md) | [Reference](../README.md#documentation)

Use `on(topic)` from `svelte-adapter-ws/client` to subscribe to a topic in a Svelte component. See the [complete example](../README.md#connect-the-page). For direct access to the connection, call `connect()`.
Its `send(data)` method returns `true` when the frame is handed to the current
open socket, or `false` when disconnected or paused. This reports local
admission; serialization and transport exceptions propagate. Calling `close()`
sets `status` to `failed` and `failure` to `null`.

If the network drops while the client waits for a welcome, the browser's
`online` event can start a retry while the old socket is still closing.
Queued messages wait for the new connection. An incompatible first welcome
still counts against `maxReconnectAttempts` and preserves the retry backoff
even when it arrives after the one-second grace period.

`connection.sendSerialized(text): boolean` sends a complete JSON message that
you have already encoded, without parsing or serializing it again. It returns
`true` after the open WebSocket accepts the text and `false` when the socket is
absent, connecting, closing or closed, including during SSR. It never queues a
message for reconnect. A `true` result is local transport acceptance, not
confirmation from the server. Pass a primitive string containing valid JSON;
non-string input throws `TypeError`, and errors from `WebSocket.send` propagate.

Use `connection.simulateOffline()` and `connection.resumeOnline()` for temporary
offline simulation. Pause cancels socket and authentication attempts and
suppresses retries and browser reconnect triggers while preserving subscriptions,
listeners, queued messages and the retry budget. Resume uses the configured URL
and a fresh authentication preflight, then restores subscriptions and queued
sends in FIFO order. Both methods are idempotent and inert during SSR without a
URL. Permanent close, server refusal and exhausted retries remain terminal.

Replay truncation, gaps and denial clear the saved sequence offset while
retaining its server generation; an explicit rehydrate adopts the announced
generation. Both standalone truncation and a truncated replay end follow this
rule. While an automatic recovery is unanswered, live delivery continues but
its sequence progress is held until the matching acknowledgement, so a dropped
socket retries from the last safe offset.
The `onReplay` store reports standalone or inline truncation once per outstanding
request, keeps separate replay requests correlated, stays fail-closed on a server
`denied` reply without entering live mode, and retries once with a fresh request ID
if a delayed `subscribed` acknowledgement for the topic lands on the same connection.

Module-level topic and diagnostic stores follow an explicit `connect()` after
`close()`, including accumulated helpers and binary ingress handles. Store
access and plugin construction after close do not reopen the socket; call
`connect()` to start a new session. Connection-object stores stay bound to that
object. Existing global subscriptions need no manual rebind.

A bridge to an external source can publish `__realtime.gap` after it lost
changes. The client marks a complete notice with `event.sourceGap: true`, also
on the value of `on(topic, event)`. Reload that view when you see the mark. See
[External-source delivery gaps](./source-gaps.md).

For short-lived upgrade credentials, pass `resolveUrl` to `connect()` to get a
fresh WebSocket URL on each attempt. Set `refreshOnUnauthorized` to retry a
`4401` close with fresh credentials. A `4403` revocation stays terminal. See
[Connection URL providers](./connection-url-provider.md) for the provider
contract and single-use ticket examples.

Calling `connect({ debug: true })` includes console reports for overload,
revocation, binary ingress, permanent closure and dropped sends. A page
that imports only the status store omits those reports and the unused
clock helpers. The connection still reports status changes to the store.

## Browser download sizes

Import only the helpers you need. For example, `connectCore` opens a
connection for requests and sends without subscribing to topics. Import
`connect` for the full connection API. Importing the client solely for its
side effects emits no JavaScript.

The table measures independent browser entries in bytes. Shared code means
the rows do not add up to the size of an application. The comparison uses
the same imports before and after the complete-frame codec, implicit
diagnostic, Smooth decoding and CellSnap template changes. The minified
and Brotli columns show the current build. Plugin rows use the full
subpath export.

| Import | Earlier Brotli | Minified | Brotli | Limit | Included behavior |
| --- | ---: | ---: | ---: | ---: | --- |
| `status` | 6,616 | 16,635 | 6,394 | 6,650 | Observe connection status and retries |
| `connect` | 13,704 | 41,870 | 14,022 | 14,303 | Open a connection with topic subscriptions |
| `connectCore` | 8,134 | 21,888 | 8,098 | 8,354 | Open a connection for requests and sends |
| `on` | 12,257 | 36,634 | 12,369 | 12,625 | Subscribe to a topic and receive events |
| `crud` | 12,840 | 38,355 | 12,980 | 13,240 | Apply create, update and delete events to a collection |
| Namespace `connect` and `status` | 13,880 | 42,269 | 14,202 | 14,487 | Open and observe a connection through two named members |
| Full client | 16,093 | 49,085 | 16,396 | 16,724 | All client exports, including ingress writers |
| `plugins/presence/client` | 13,257 | 39,709 | 13,339 | 13,606 | Track membership and expire stale entries |
| `plugins/replay/client` | 13,040 | 39,039 | 13,166 | 13,430 | Recover missed events from a sequence offset |
| `plugins/crdt/client` | 7,103 | 22,366 | 7,329 | 7,585 | Receive binary document frames |
| `plugins/crdt/channel` | 38,918 | 132,345 | 39,050 | 39,831 | Synchronize a local Yjs document |
| `plugins/cursor/client` | 21,696 | 65,397 | 21,934 | 22,373 | Subscribe to cursor updates and start the renderer on demand |
| `plugins/smooth/client` | 31,360 | 97,792 | 31,941 | 32,580 | Predict, interpolate and decode cell updates immediately |

These are minified browser ES modules built with esbuild 0.28.2, with
Svelte supplied by the application. Node 24.13.1 compressed each file
separately using Brotli 1.2.0 at default quality. The cursor measurement
includes all statically imported chunks and excludes the lazy canvas
renderer. Each entry can grow by 256 bytes or 2% rounded up, whichever
is larger. Smaller downloads always fit.

To print the measurements from the installed toolchain, set
`CLIENT_BUNDLE_REPORT=1` and run
`npm test -- test/client-bundles.test.js --reporter=verbose`.

## Wire revisions

The main and dedicated cursor sockets check the server's first frame.
A `welcome` with a session ID and an extra `topic` still needs a matching
`wireRevision`. A frame with both `topic` and `event` is a data event.
A custom server may start with a data event or stay silent for one second.
In either case the client opens the connection using the base JSON protocol.

When a server reports a newer revision, the tab records the attempt in
session storage before reloading. All connections share that record.
Another reload requires both a matching welcome since the last reload
and at least one minute since that reload. Silence and data events do
not confirm a match. Without usable session storage the client retries
without reloading. See [deployment guidance](../MIGRATION.md#deploy-matching-clients-and-servers-together).

## Page suspension and reconnects

On `freeze` or `pagehide` the client closes its WebSocket with code 1000,
closes any active WebTransport session and pauses retries. It tells the
cursor worker to close its dedicated socket too. A browser that has already
frozen the worker can delay that close until the worker runs again.

The first `resume`, `pageshow` or return to visibility restores the connection
with its subscriptions, replay offsets and remaining retries. The cursor worker
waits until the main connection is open. If the device slept while the socket
was disconnected, the next idle check measures silence on the new connection.

When a browser restores a page from its back/forward cache, the client can
reconnect with the page's subscriptions intact. Firefox can reload the page
instead if a WebSocket was open when navigation began, even if the client
closes it on `pagehide`. A reload starts the app again and loses in-memory
state. Check `event.persisted` in a `pageshow` listener to detect a cache
restore.

By default, the client reconnects immediately on restore, when the page
becomes visible or when the network returns. Use
`connect({ wakeJitterMs: 250 })` to spread reconnects over a random delay of
up to 250 ms. The limit is 500 ms. Overlapping wake events share one deadline.
Initial connections and ordinary retry backoff keep their usual timing.

`sendQueued(data)` holds up to 1,000 pending messages in memory and drops
the oldest on overflow. If a disconnect interrupts a flush, the first refused
message stays ahead of later sends. The client skips oversized stream records
and never replays accepted frames from this queue. A request can reply only
on the socket where it arrived.

Each store subscription releases its own reader once. Repeating an
unsubscribe call leaves the other readers subscribed.
