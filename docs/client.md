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

## Types

Name the type of the data. Without it `data` is `unknown`, and an empty starting
list has no element type.

```ts
import { latest, on, once } from 'svelte-adapter-ws/client';

type Todo = { id: string; text: string };

const newTodo = on<Todo>('todos', 'created');
const todos = on<Todo>('todos').scan<Todo[]>([], (list, { event, data }) => {
  if (event === 'created') return [...list, data];
  if (event === 'updated') return list.map((t) => (t.id === data.id ? data : t));
  if (event === 'deleted') return list.filter((t) => t.id !== data.id);
  return list;
});
const recent = latest<Todo>('todos', 100);
const next = once<Todo>('todos', 'created');
```

`crud()` and `lookup()` read the type from typed starting data, or take it the
same way: `crud<Todo>('todos')`. The type is your own statement about what the
server publishes. Nothing checks the data against it in the browser.

## Tell sessions apart

Reading `sessionGeneration()` opens no connection. It returns how often the shared
connection was closed with `close()`, starting at 0. A library can stamp data it
hydrates and see later whether the user signed out in between:

```js
import { sessionGeneration } from 'svelte-adapter-ws/client';

const hydratedIn = sessionGeneration();
// later, before the first subscription
if (sessionGeneration() !== hydratedIn) {
  // close() was called since: this data belongs to the session before
}
```

Reconnects, connections the server ends, a repeated `close()` and the `connect()`
after it leave the number unchanged. `svelte-adapter-ws/client/core` exports the same function.

## What a page loads

A bundler keeps only the parts of the client that the application names. Sizes are minified and Brotli-compressed, without Svelte itself, for an application that imports nothing else of the client:

| Import | Size |
|---|---:|
| `status` | 6.5 KB |
| `connectCore` | 9.2 KB |
| `on` | 12.0 KB |
| `connect` | 14.5 KB |
| everything | 17.6 KB |

`connect()` returns a connection that can do everything, so it brings sending, server requests and the authentication and URL options with it. A page that only reads topics needs `on()` and the stores built on it, which open the connection by themselves.

The pages of one application share the code of the connection. When one page uses `connect()`, a page that only shows `status` loads about 4 KB more than in the table, but no topic code.

### The connection in parts

A framework that knows what its page uses can take the connection in parts, and a bundle keeps only the parts it names:

```js
import { getSendConnection, withManagedTopics } from "svelte-adapter-ws/client/core";

const connection = withManagedTopics(getSendConnection());
const stop = connection.onManaged("todos").subscribe((event) => event && console.log(event.data));
connection.sendQueued({ type: "join", topic: "todos" }); // platform.subscribe(ws, "todos") in the message hook
```

- `getSendConnection()` is the shared connection without `onRequest()`, `overloads`, `oversized` and what the server says about itself. `getCoreConnection()` returns the same object with all of that, so call it as well on a page that needs it.
- `withManagedTopics(connection)` adds `onManaged(topic)`, `events` and `denials` for topics that the server subscribes with `platform.subscribe()`. They send no subscribe frame, so after a reconnect the server has to subscribe them again. The last reader of a topic sends the unsubscribe frame. The events come as JSON: a bundle without `on()` and without a wire codec cannot read binary topic frames and does not ask for them. For a topic that the page subscribes, use `on()`, which adds the rest to the same connection.

## The connection opens while the page loads

A page that uses the connection as soon as it starts does not wait for its modules to open it. In a production build with the `uws()` Vite plugin, a short inline script at the top of `%sveltekit.head%` opens the WebSocket while the browser reads the HTML. The client takes that socket over, with everything that has happened on it. This needs no code.

The server decides while it renders the page. `on()`, `connect()`, `status` or a store built on them, used while a component is created, opens the connection in the browser, so the HTML does it already. These pages open nothing early, and connect as soon as their code asks for it:

- a page that only imports the client, or uses it in `onMount()`, an effect or an event handler. Call `connect()` in the component script when every visitor of the page needs the connection.
- a page with `ssr = false` or `csr = false`
- a page that calls `connect()` with `url`, `resolveUrl`, `auth` or a `path` other than `websocket.path`
- every page when the WebSocket handler exports `authenticate`, because such clients ask it before they connect, or when `upgradeAdmission.firstMessageTimeoutMs` is set, because the socket says nothing until the client has loaded

For your server it is the same connection: one upgrade with the same cookies, origin check and limits. The `upgrade` and `open` hooks run earlier, before the page is interactive, and see the cookies that the browser had when the HTML arrived. A cookie that the page's own code sets comes too late for them. A refused socket counts as the client's first attempt, with the usual wait before the next one. If the client never starts, the socket closes after ten seconds or when the page is left.

A message whose topic nobody listens to yet, such as one from the `open` hook, waits for as long as the handshake took. Without the early socket it would not have come sooner. If the server closes the socket before the client is there, the client delivers what it said and opens its own at once, and only a close of that one can be final. What your `open` hook sends then comes twice, as after any reconnect. After 1013, 4429 or a drain notice it waits as usual.

Connection options that only the browser knows, such as a `url` in `src/hooks.client.js`, still win: the client closes the early socket, opens its own, and remembers that in `sessionStorage`. That is one needless upgrade for each tab, so switch the early one off:

```js fragment
adapter({ websocket: { earlyConnection: false } })
```

With SvelteKit's [`csp` option](https://svelte.dev/docs/kit/@sveltejs-kit-vite#csp) the hash of the script is added to `script-src` by itself, also for prerendered pages. A policy that comes from elsewhere, such as a proxy or a header you set, has to allow the script like SvelteKit's own inline script. Where it does not, the browser reports a violation and the client connects as it would without the script.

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

Firefox delays repeated WebSocket handshakes after connection failures.
After a failed handshake to the page's own origin, the client in Firefox
checks reachability with a credential-free `HEAD /healthz` on the next
scheduled retry. This includes a root URL with or without the trailing
slash, such as `wss://example.com` and `wss://example.com/`. Any HTTP
response, even a 404, is enough to open the socket. A refused request
follows the usual retry schedule and counts
against `maxReconnectAttempts`. The first stalled request gives way to the
socket after one second. A connection refusal on Windows can take longer
than that. If probes keep timing out, the client counts that second toward
the next retry delay and avoids queuing a handshake on every timeout.
If Firefox reports that the page's Content Security Policy blocks the
check, subsequent retries use the socket directly. The client also skips
the check when `fetch` or `AbortController` is unavailable. For other HTTP
failures, it tries the socket directly on the first retry at least 30 seconds
after a failed handshake or on its last allowed retry, whichever comes first.

The client checks the browser once when creating the connection. The first
connection, other origins, other browsers, custom URL resolvers, auth
preflight and alternate transports keep their usual connection path.

`sendQueued(data)` holds up to 1,000 pending messages in memory and drops
the oldest on overflow. If a disconnect interrupts a flush, the first refused
message stays ahead of later sends. The client skips oversized stream records
and never replays accepted frames from this queue. A request can reply only
on the socket where it arrived.

Each store subscription releases its own reader once. Repeating an
unsubscribe call leaves the other readers subscribed.
