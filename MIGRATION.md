# Upgrading svelte-adapter-ws

## Replace adapter-node

You can serve a SvelteKit app over HTTP with `svelte-adapter-ws` and add
WebSockets later. Run `npm install svelte-adapter-ws@next` in the app, on SvelteKit 2
or 3, and keep the adapter in production dependencies.

### Serve HTTP only

Keep your routes, load functions, form actions and endpoints. In an app
that uses `adapter()`, change the import and keep the rest of the app
configuration.

```diff
-import adapter from '@sveltejs/adapter-node';
+import adapter from 'svelte-adapter-ws';
```

This swap assumes the standard Node server. If you embed the old handler
in a custom server, review that integration separately. Check options from
the previous adapter against [the configuration guide](./docs/configuration.md).

For **SvelteKit 2** with separate configuration files, leave the
`sveltekit()` call in Vite unchanged and edit `svelte.config.js`.

```js
// svelte.config.js
import adapter from 'svelte-adapter-ws';

export default { kit: { adapter: adapter() } };
```

For **SvelteKit 3** or **SvelteKit 2** with consolidated configuration,
set the adapter in `vite.config.js`. SvelteKit 3 rejects a separate
`svelte.config.js`.

```js
// vite.config.js
import { sveltekit } from '@sveltejs/kit/vite';
import adapter from 'svelte-adapter-ws';

export default { plugins: [sveltekit({ adapter: adapter() })] };
```

Run `npm run build` and start the server with `node build`. Open
`http://localhost:3000` to check your app. Once the new build works,
remove the old package with `npm uninstall @sveltejs/adapter-node`.

### Add WebSockets when needed

Set the adapter's `websocket` option, add `uws()` from
`svelte-adapter-ws/vite` alongside `sveltekit(...)`, and create
`src/hooks.ws.js`. The [WebSocket example](./README.md#configure-vite)
shows both configurations and a browser round trip.

## From 0.0.1

### Import the adapter from the package root

Keep `import adapter from 'svelte-adapter-ws'`. The package root no longer
exports build helpers such as `serializeWsOptions` at runtime. Pass the
options to the factory, for example `adapter({ websocket: options })`.
If you called a helper outside the build, move that logic into your own
code. The adapter has no public replacement for direct serialization.

### Check WebSocket trace context

The server used to copy an incoming `traceparent` into WebSocket hooks even
when tracing was disabled. Without a provider, `upgrade` now receives
`traceContext: null` and the initial `platform.traceContext` in `open` and
`message` is null. To keep automatic extraction, configure
[tracing](./docs/configuration.md#tracing) and choose a `trustTraceparent`
policy. For manual propagation, validate the sender before using
`platform.trace.extract(headers)` and `platform.trace.withContext(context, fn)`.

If you supply a provider, start a new root when `parent` is null. For each
WebSocket message, use `options.links` to associate that root with the
upgrade span when available.

### Configure one TLS certificate and key

Before restarting the server, replace comma-separated `SSL_CERT` and
`SSL_KEY` lists. Each variable now names **one file**. A value such as
`a.pem,b.pem` makes the server try to open a file literally named
`a.pem,b.pem`. If you serve several names, use a certificate whose subject
alternative names cover all of them, or terminate TLS at a reverse proxy.

For example, with a single certificate for two names, use these environment
variables and remove any semicolon-separated groups from `SSL_SNI_HOSTS`.

```sh
SSL_CERT=/etc/tls/fullchain.pem
SSL_KEY=/etc/tls/privkey.pem
SSL_SNI_HOSTS=example.com,www.example.com
```

Omit `SSL_SNI_HOSTS` to derive renewal names from the certificate. If you set
it, list names separated by commas. The order in which you replace the
certificate and the key does not matter, also in two folders. Restart to
replace the default certificate used by clients without matching SNI.

TLS 1.2 now requires ECDHE and AEAD by default. Older clients that rely on
CBC or static RSA suites may fail to connect. Upgrade those clients or
terminate TLS at a proxy. If you need Node's previous cipher selection,
set `SSL_CIPHER_POLICY=compatibility` after checking the
[TLS policy](./docs/native-security.md).

### Check the replay publish result

In 0.0.1, `replay.publish()` returned a boolean. It now returns an object
even if nobody received the event. Replace truthiness checks with an
explicit outcome check. Inspect `broadcasted` for the platform's answer.
A false answer can mean there were no subscribers.

```js
const result = await replay.publish(platform, topic, event, data);
if (result.outcome === 'committed') {
  console.log(result.seq, result.broadcasted);
}
```

A transport error, including a serialization failure during fan-out, now
appears in the result. Inspect `result.error` for that failure even if you
previously caught exceptions. Invalid arguments and failures while copying
data still throw. Do not retry an uncertain delivery blindly.

If you used the prerelease `replay.publishOutcome()`, replace that call with
`replay.publish()` and remove the `features.publishOutcome` check. For caller
numbering, read `replay.features?.callerSeq` on the installed buffer.

### Revalidate static files by content

Static and prerendered files now use content-based ETags. If a client
relies on `Last-Modified`, set [`staticLastModified: true`](./docs/configuration.md#static-file-revalidation)
in the adapter options.

Use real directory names in asset URLs. For example, link to `/a/b.txt`
instead of `/a%2fb.txt`. The latter goes to the application. If `latest`
is a directory symlink to `v3`, serve assets under `/v3/` or copy them
into a real `latest` directory at build time. Keep assets inside the
output directory.

Keep each build intact until its last worker exits. Files over 4 MiB and
files that exceed the worker's 64 MiB cache budget stream from disk.
Replacing or removing them in place can cause HTTP 500 responses.

The adapter skips dynamic compression above 1 MiB and sends deferred
streams uncompressed. For fixed content, use static files with
`precompress: true`.

### Deploy matching clients and servers together

Keep each browser bundle and its workers connected to servers from the
same release. A new client disconnects when a 0.0.1 server sends a welcome
without `wireRevision`. An older client advertising presence, Smooth or
CellSnap alongside leases can also be refused by a new server. Changing
the presence encoding alone cannot resolve a revision mismatch.

For a staged rollout, keep separate endpoints for the two releases and
route each bundle to its matching endpoint. Otherwise, pause connections
during the switch. Reload open tabs and replace cached workers before
retiring the old endpoint.

A replay cursor from a previous server generation now receives a
`rehydrate` reply. An older client can keep waiting for `end` and miss live
messages.

Numbered topic messages now carry a generation on every connection.
JSON messages include `epoch` alongside `seq`. Numbered binary messages use
`0x04`. Update custom decoders before enabling these messages on the server.
The client only saves recovery offsets that arrive with their generation.
If a saved offset lacks a generation, load a fresh application snapshot
after reconnecting.

Keep one `createReplay()` buffer for the lifetime of each topic. When tests
replace a server and discard its history, call `replay.clear()` after the
last publisher stops and before a new client subscribes. A new buffer on the
same runtime can change the generation between subscription and the first
publish. A reconnecting client can then miss the first gap. Run independent
servers that reuse topic names in separate workers or processes.

Binary presence now carries field changes with joins and leaves. An older
client can advertise `presence.protocol:1` and still ignore the entire update.

After calling `connection.close()`, call `connect(options)` explicitly
to start a new connection. Subscribing to another store leaves an
intentionally closed connection closed.

Cursor broadcasts send up to 64 movers per topic per tick by default.
Later ticks send the latest deferred positions. If you require all movers
in one tick, set `createCursor({ maxMovers: Infinity })`.

Refresh cursor and presence clients too. A custom `subscribe` hook alone
no longer grants a viewer access to snapshots. Subscribe to the base
topic and wait for confirmation before requesting the snapshot, including
after reconnecting. The bundled stores do this automatically. For public
viewer-only pages, see the [observer checks](./docs/plugins.md#authorization-model)
and the hook requirements for `observerCheck: true`.

Decide who sees a room's cursors on the topic itself. Refusing `__cursor:{topic}`
in the `subscribe` hook keeps nobody out: the client sends `cursor-snapshot`, the
server asks your hook about the topic itself, and it installs `__cursor:{topic}`
without a question of its own. A hook that refuses only that name lets every
connection that holds `room` read the positions and the selected user data of the
room and place a cursor of its own. Refuse the topic itself:

```js
export function subscribe(ws, topic) {
  if (!isMember(ws, topic)) return false;
}
```

If visitors may read a topic but not its cursors, give the cursors a topic that
only members may hold, such as `cursor('room-42:members')`, and let the page hold
that topic too, with `on('room-42:members')`; without it the list stays empty. Your
hook sees a `__cursor:` name only with `allowSystemTopicSubscribe`, for a client
that subscribes it by wire. Refuse the name there as well then. Presence follows
the same rule for `__presence:{topic}`.

### Update Smooth clients and servers together

The binary layouts of Smooth acknowledgements, entity updates and CellSnap
frames changed in place. The capability names still end in `:1`. Mixing
versions can drop updates or decode a position incorrectly. Replace every
worker and browser bundle together, and reload open tabs before resuming
binary traffic. See the [payload examples](./test-vectors/smooth-state.json).

If you supply a custom Smooth transport, have `sync()` resolve to the
current catalog object on success. A `null` or `undefined` result leaves
commands queued while the client retries. Only the latest 256 unsent
commands are retained.

### Check environment values

Check what each flag did in 0.0.1 before setting it to `1` or `0`.
Only `1` enabled `WS_DEBUG` and `RESTART_ON_STATE_DIVERGENCE`. Only `0`
disabled `SSL_WATCH`. For example, `WS_DEBUG=true` left logging off and
`SSL_WATCH=false` left certificate watching on. Set `PROXY_PROTOCOL=1`
only when your proxy sends that protocol. It now enables support where
0.0.1 refused to start.

For these four flags, every value other than `0` and `1` keeps the default.
The server logs a warning for one that reads like the opposite. Replace it
with `0` or `1`. Check values set by `primaryInit` too.

An empty `RECONNECT_DISPERSAL_MS` keeps the 5000 ms default. A decimal
prefix still counts, so `12ms` selects 12 ms. A value without a decimal
prefix and a negative one keep the default, with a warning. Use a whole number of milliseconds such as `5000`.

If you set `TRUSTED_PROXIES`, list the IP addresses or CIDR ranges of your
proxies. A value containing only commas or spaces stops startup.
A hexadecimal IPv4-mapped CIDR with a prefix below `/96` now fails.
Check the intended network and write its IPv4 range directly. For example,
`10.0.0.0/8` and `::ffff:a00:0/104` both work. Leaving the setting unset trusts
every direct peer for configured forwarding headers. Set the adapter's
`envPrefix` to a string or omit it to use the empty prefix. Passing `null`
fails the build.

### Check client subscriptions behind a WebSocket upgrade hook

If your handler exports `upgrade` without an application `subscribe` or
`subscribeBatch` hook, a client that requests a topic now needs a grant.
Call `platform.subscribe(ws, topic)` for that connection or export a hook that
checks each topic. A plugin hook marked as a side effect does not count.
Replace direct `ws.subscribe(topic)` calls with `platform.subscribe(ws, topic)`
when the client also subscribes. Native membership alone grants no permission
for a later client request. In `open`, call it before anything you `await`: a
client that asks while the call waits for a plugin's subscribe hook gets the
outcome of the call, but one that asks before the call is refused for good.

If every non-system topic is public to all connected clients, set
`websocket.authorizeWireSubscribe: false` on the adapter. The Vite dev server
reads it from there. Pass the same flat option to `createTestServer`. Without `upgrade`, the [default policy](./docs/configuration.md) is unchanged.

### End topics that server code joined

A client's `unsubscribe` no longer ends a topic that your server code joined with
`ws.subscribe(topic)`, for example in `open`, `message` or a whole-session
`resume`. If your client asks for a topic with a message of its own and leaves it
with `unsubscribe`, it would go on receiving events. Join with
`platform.subscribe(ws, topic)`, which the client can leave, or end the join with
`ws.unsubscribe(topic)` or `platform.unsubscribe(ws, topic)`.

A `ws.subscribe(topic)` made while your `subscribe` or `subscribeBatch` hook is
deciding that topic still ends with the client's subscription, also when
`platform.checkSubscribe` asked the hook. So a hook that joins the topics it
allows needs no change. Code that calls `platform.checkSubscribe` and then
`ws.subscribe(topic)` itself should call `platform.subscribe(ws, topic)` instead.

### Check what your subscribe hooks return

`subscribe` allows a topic when it returns `undefined`, `null` or `true`, and
refuses it when it returns `false` or a reason string. Earlier versions let the client in on
every other answer too, so `return 403`, `return { allowed: false }` or a
returned `Response` granted the topic. These are refused with `INTERNAL_ERROR` now.

`subscribeBatch` returns a plain object with a verdict for each topic, or
nothing to allow them all. `return false`, a string, an array or a `Map` used to
grant the whole batch and refuses it now.

Change hooks that allow with another value, such as `return user` or
`(ws, topic) => seen.add(topic)`, to return `true` or nothing. The server logs
the type of an answer it cannot read.

### Check what your upgrade hook returns

`upgrade` accepts a connection when it returns an object and refuses it with
`401` when it returns `false`. 0.0.1 also accepted `null`, `undefined`, `0`,
`NaN` and `''`, which is what a session lookup answers when it finds nobody:
`sessions.get(id)`, `rows[0]`, `session?.user`, or `lookup(id) || false` with
an async `lookup`. These are now refused with `401`, also as the user data of
`upgradeResponse()`.

Two kinds of hook need an edit:

```js
// Guests are welcome: say so.
export async function upgrade({ cookies }) {
  return (await getUser(cookies.session_id)) ?? {};
}

// The hook only turns visitors away: end with an object.
export function upgrade({ headers }) {
  if (maintenance) return false;
  return {};
}
```

The server logs [`ADAPTER-ERR-UPGRADE-HOOK`](./docs/errors.md#adapter-err-upgrade-hook)
with the type of such an answer, at most once a minute for each hook.
`subscribe` keeps its rule, because it answers a question about one topic:
there `null` and `undefined` allow.

### Keep sessions in one place

`createSession` from `svelte-adapter-ws/plugins/session` throws when
`CLUSTER_WORKERS` has several workers serve requests. Each of them kept its own
sessions, so a sign-in was unknown to the others, and a sign-out left the old
token working on every other worker that had seen it. Use
`createDistributedSession` from `svelte-adapter-uws-extensions`, or run a single
worker. If the plugin is only a cache in front of a store that all workers
share, pass `createSession({ ttl, perWorker: true })`; a deleted session then
stays in the other workers' caches until its `ttl` runs out unused, so check the
shared store where a sign-out has to hold at once.

It throws when the module with your store is loaded, and SvelteKit loads the files
of a route with the first request to it. If only a route imports the store, the server
starts, passes its health check and answers every sign-in with `500`. Import the store
in `src/hooks.server.js` or `src/hooks.ws.js` too. Then no worker starts, and the log
says why:

```js
// src/hooks.server.js
import '#lib/server/sessions.js';
```

### Check WebSocket options and hooks

Use booleans for `sendPingsAutomatically` and `closeOnBackpressureLimit`.
Replace `'false'` with `false` in adapter options. Use a boolean or an
integer from 0 to 2147483647 for `compression`. For `maxBackpressure`,
use a positive integer up to 2147483647.

Return application data from `upgrade` as ordinary enumerable properties.
Non-enumerable fields can disappear when the adapter copies the data,
including a field named `__adapter_uws_connection_permit__`. Store custom
metadata under your own key.

An accepted WebSocket can reach `open` during shutdown and then close with
code 1001. Remove a draining instance from rotation when readiness fails.
Pair resources allocated in `open` with cleanup in `close`.

If you enable compression, measure traffic with your actual messages.
Text can now be compressed from 256 UTF-8 bytes and binary payloads from
512 bytes. Smaller messages stay plain. The `compress: false` option still
disables compression for a publication.

If you imported option interfaces from 0.0.1, derive them from
`WebSocketOptions` instead. This also works with the native adapter.

```ts
import type { WebSocketOptions } from 'svelte-adapter-ws';

type PressureThresholds = NonNullable<WebSocketOptions['pressure']>;
type UpgradeAdmissionOptions = NonNullable<WebSocketOptions['upgradeAdmission']>;
type WaitingRoomOptions = Exclude<UpgradeAdmissionOptions['waitingRoom'], false | undefined>;
```

Presence, cursor, groups and replay plugin methods now take the adapter's
`WebSocket` type. Pass the socket from the hook. If you keep it in a
wrapper or collection typed as `object`, use
`import type { WebSocket } from 'svelte-adapter-ws'` and retain the same
user data type as the hook, for example `WebSocket<UserData>`.

In `unsubscribe`, return nothing or a promise that resolves to nothing.
For example, write `unsubscribe(ws, topic) { memberships.delete(topic); }`
so the return value of `Set.delete` stays inside the hook.

The socket method `ws.unsubscribe(topic)` now returns `false` if the
socket had no such subscription. If you only need the socket to leave the
topic, call the method and ignore the result. Use `true` to count removals.

If a null registry or snapshot kept a metrics route disabled, check your
application settings before reading `platform.metrics` or calling
`platform.metricsSnapshot()`. Either access creates the built-in registry
when none is configured. Use an application prefix such as `app_` for
custom metrics. The built-in registry reserves [adapter signal names](./docs/metrics.md#signals).

Production `platform.request` deadlines of 500 ms or more round up to a
250 ms timer tick. Allow up to one extra tick in an outer timeout. Vite
and `createTestServer` still use individual timers for these requests.

For handlers shared with `createTestServer`, use
`satisfies TestWebSocketHandler` from `svelte-adapter-ws/testing` on the
handler object. A value annotated as `WebSocketHandler` can require
production capabilities the test server lacks. Read
`platform.requestId` in the hook. Test `onPressure` and `onPublishRate` on a built server.

Use `handler: enabled ? hooks : {}` to avoid the handler warning.
Passing `false`, `0`, `''` or an array warns. A `null` handler is invalid.
You can still disable an individual hook with `false` or `null`.
Omit `host` to use the default address. An empty host string is invalid.
`createTestServer` refuses a `port` that is a non-empty string or `null`.
Convert a port from the environment with `Number(process.env.TEST_PORT)`, or
omit `port`.

If you enable or tighten wire subscription authorization after clients
connect, the adapter rechecks their existing subscriptions. Grant any
required topics before changing the policy. A `resume` hook runs only
when there are eligible topics. Move work that must happen on every
connection to `open`.

### Update TypeScript code that wraps connection options

`ConnectOptions` from `svelte-adapter-ws/client` is now a union. One branch
takes a static `url` or `path`, the other the new `resolveUrl` provider.
Passing `url` and `resolveUrl` together, or `refreshOnUnauthorized: true`
without a provider, fails to compile and throws a `TypeError` at runtime.
Plain `connect({ ... })` calls from 0.0.1 need no change. Code that names
the type can need an edit:

- Replace `interface AppOptions extends ConnectOptions { label: string }`
  with `type AppOptions = ConnectOptions & { label: string }`.
- Let a class implement one branch, for example
  `class Settings implements StaticOptions` with
  `type StaticOptions = Extract<ConnectOptions, { resolveUrl?: undefined }>`.
- Apply `Omit` or `Pick` to each branch:
  `type WithoutAuth<T> = T extends unknown ? Omit<T, 'auth'> : never`.
- If you add the provider later, build the object in one step. Write
  `resolveUrl ? { resolveUrl } : { url }` in place of assigning
  `options.resolveUrl` to an object created without it.
- For options kept in a variable, use `satisfies ConnectOptions` so that
  `refreshOnUnauthorized: false` stays a literal.

`WebTransportConnectOptions` from `svelte-adapter-ws/client/webtransport`
follows the same two branches without `path`. See the
[full examples](./docs/connection-url-provider.md#migrating-typescript-wrappers).

### Check publish calls and game messages

- Give `platform.publish` string topic and event names. For a numeric event
  code, use `String(code)` and update listeners to match. Pass data with a
  JSON representation. A function or symbol as the data argument throws
  a `TypeError`. Call the function first or send a string identifier.
- When you have no publish callback, omit `onCommit` or set it to
  `undefined`. A value of `null` or `false` now throws a `TypeError`.
- In a custom wire codec, return a `Uint8Array` from `encode`. Convert byte
  arrays with `Uint8Array.from(bytes)` or return `null` for JSON fallback.
  A shared `publishWire` on a topic without subscribers can now return
  `false`.
- If your codec used a `schemaVersion` from 128 to 255 in 0.0.1, choose an
  unused version from 0 to 127 and update both ends together. The high bit
  now signals a frame without a sequence number. A missing or null server
  version selects zero. An out-of-range version makes the server send JSON,
  which bypasses a binary-only decoder. On client ingress, `send` returns
  `false` so the caller can fall back.
- Read the boolean from a publish call as "the topic had a subscriber or a
  relay took the message". It is now `true` when every subscriber was past
  its backpressure limit, where 0.0.1 answered `false`. `publishWire` with
  a per-connection codec and `publishWireBatch` with a stateful codec
  return `true` once they commit, even if nobody was there. A return value
  alone cannot confirm delivery. If you need the committed sequence and
  relay status, use `options.onCommit`.
- On client game messages, omit `id` or send a string or finite number.
  An explicit `null`, boolean, object or array gets a `game-denied` reply
  with reason `INVALID`.

### Binary game messages

For `game:1` and `game.fanout:1`, set the low seven bits of the schema byte
to `1`. Encode exactly one tuple, either `[event, data]` or `[event, data, id]`.
Use a string or finite number for the optional ID. Remove padding and extra
tuple elements before sending.

- Send `game:1` inputs with tag `0x03` and sequence zero. After negotiating
  `wire.noseq:1` and receiving `noSeq: true` in `hello-ok`, you can omit the
  zero and write `0x81` as the schema byte.
- Use tag `0x04` with a positive sequence and an epoch for sequenced
  `game.fanout:1` deliveries. The bundled client also accepts unsequenced
  `0x03` deliveries. Send the zero sequence explicitly unless the client
  advertised `wire.noseq:1`.

The server drops unsupported versions, truncated payloads and payloads
with trailing bytes without replying. A decoded tuple of the wrong length
gets `game-denied` with reason `INVALID` for a sender with a publish grant
or `FORBIDDEN` without one. The bundled client ignores malformed deliveries.

A `game:1` frame of 8,192 bytes or more, or one whose shapes repeat more than
262,144 letters of property names, gets the same answer and is not relayed. The
JSON form always ended at that size. Split larger data into several frames, or
send it as a message of your own to the `message` hook and publish it from there
with `platform.publishGame`, which has no such limit.

### Check CRDT limits before loading stored documents

`createCrdtAuthority` defaults to 1 MiB per document and the smaller of
256 KiB and the document limit per client update. Check your largest
persisted document before deploying. An oversized document makes
`acquire()` reject with `DOCUMENT_TOO_LARGE`. Set `maxDocumentBytes` to
cover your documents and pending updates. For larger client edits, set
`maxUpdateBytes` as well. Check `admitUpdate()` for `UPDATE_TOO_LARGE`
and `DOCUMENT_TOO_LARGE`.

Check how many top-level shared types your documents use. The default
`maxRootTypes` is 1024 per document, including pending updates. A document
with 1025 named maps can fail to load with `ROOT_TYPES_LIMIT_EXCEEDED`
even if it fits the byte budget. For example, set `maxRootTypes: 2048`
on `createCrdtAuthority` before loading a document with 1500 roots.

An applied update can carry other bytes than the sender's. Send the `bytes`
of the result to everybody, and to the sender as well when they differ.
`admitUpdate()` can also return `UPDATE_TOO_COMPLEX`, for example for more
than 1024 new subdocuments, and `acquire()` can reject with it for a document
that takes too long to build. The
[byte budgets](./docs/plugins.md#byte-budgets-and-atomic-admission) name each
limit and its option.

For a client channel, set `reconcileIntervalMs` to a finite number from
0 to 2147483647. Zero disables the periodic check. Omit the option for
the 30000 ms default. Negative values, strings, `NaN` and `Infinity` now
throw instead of falling back to the default.

Keep `debounceWait` and `debounceMaxWait` between 0 and 2147483647 ms.
The same range applies to `flushTimeout` and the `timeout` option of
`persistNow()`. Larger finite values throw. Both flush settings also
accept `Infinity` if the caller can wait indefinitely.

### Preserve the source of archived logs

When importing old logs, use the service or deployment name to identify
the adapter. The shared `parseDiagnostic` reader attributes bare `[ws]`,
`[tls]`, `[primary]`, `[pressure]`, `[worker 3]` and `[group lobby]`
prefixes to `svelte-adapter-uws`. It returns `null` for the older
`[adapter-ws/assert]`, `[adapter-ws/fatal]`, `[adapter-ws/devAssert]`,
`[adapter-ws/testing]` and `[adapter-ws/relay-gap]` forms. Keep those
lines when parsing fails. Use the structured `source` field for new logs.

### Check rate limiter administration

Use a positive finite duration in milliseconds for `ban(key, duration)`.
The expiry timestamp must fit in `Number.MAX_SAFE_INTEGER`.
`Infinity` and `null` now throw. Keep permanent bans in application policy.
Use `ban(key, undefined, tenantId)` for the default duration in a tenant.
Pass the key to `ban`, `unban` and `reset` explicitly. A `null` key names
the shared bucket for callers without a key. Call `clear(tenantId)` with a
nonempty tenant ID to clear one tenant, or `clear()` to clear all tenants.
Remove extra arguments from these calls.

### Check requests and stored addresses

Configure load balancers and probes to send HTTP/1.1 with a Host header.
The server returns 400 for HTTP/1.0, including WebSocket handshakes.
Set `proxy_http_version 1.1;` in each nginx location that forwards to the
adapter. In HAProxy, use HTTP/1.1 on the backend, including health checks.
For example, use `http-check send meth GET uri /readyz ver HTTP/1.1 hdr Host example.com`
with your own hostname and readiness path. `/healthz` answers 200 until the
process ends, so a proxy that asks it sends visitors to a server that is stopping.

Check the status of `/healthz` and `/readyz` without requiring
`Content-Type: text/plain`. Both probes omit that header. HEAD returns the
GET status and content length with no body. Use GET if your monitor
inspects the response text.

Static text files can now include a UTF-8 charset, for example
`text/plain; charset=utf-8`. If you only need to check the media type,
compare the portion of `Content-Type` before the first semicolon.

Use the URL spelling a browser sends for mounted paths. For example, use
`/pr%C3%BCfung` for a probe path containing a u with an umlaut. Keep
mounts distinct and outside the admin and dashboard prefixes. Use plain
ASCII for those prefixes. Replace route parameters and wildcards with
fixed paths. A segment starting with `:` or `*` fails validation.

If you store client addresses as keys, migrate IPv4-mapped IPv6 addresses
such as `::ffff:127.0.0.1` to `127.0.0.1` and use the RFC 5952 short form
for IPv6. Check rate limits and allowlists that compare address strings.

If you set `TRUSTED_PROXIES` and use `X-Forwarded-For`, check chains
shorter than `XFF_DEPTH`. The adapter now stops at the first unlisted
address when walking from the trusted end, even on a short chain. If
every address in a short chain is trusted, it uses the transport address.

### Check the production origin

Set `ORIGIN` to your public origin, including the scheme and any non-default
port, when terminating TLS at a proxy. Restrict trusted proxy addresses
before using forwarded headers. If you use `PROTOCOL_HEADER`, send literal
`http` or `https` in any letter case. A percent-encoded scheme now
returns HTTP 400.

HTTP and HTTPS entries in `allowedOrigins` are normalized, but the incoming
`Origin` must match the browser form.
For example, send `https://example.com` in place of `https://EXAMPLE.com:443/`.

Use a same-origin URL for the authentication POST. With the default
origin check, `Sec-Fetch-Site: cross-site` is refused even for an
allowlisted origin. A supplied `Origin` must pass the configured policy.
`X-Requested-With: XMLHttpRequest` cannot override a mismatch. The adapter
uses that fallback only when both `Origin` and `Sec-Fetch-Site` are absent.
If custom middleware checks `X-Requested-With` on the authentication
request, allow the value `XMLHttpRequest`.

Test startup, a page load, authentication and a WebSocket connection with
your production hostname. See the [quick start](./README.md#quick-start)
and [release history](./CHANGELOG.md) for other changes.
