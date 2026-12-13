# Client stores

[Overview](../README.md) | [Reference](../README.md#documentation)

Use `on(topic)` from `svelte-adapter-ws/client` to subscribe to a topic in a Svelte component. See the [complete example](../README.md#connect-the-page). For direct access to the connection, call `connect()`.
Its `send(data)` method returns `true` when the frame is handed to the current
open socket, or `false` when disconnected or paused. This reports local
admission; serialization and transport exceptions propagate. A self-initiated
socket close reports `disconnected` before its closing handshake finishes.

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
socket retries from the last safe offset. Applications need no source change.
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
