# Configuration

[Overview](../README.md) | [Reference](../README.md#documentation)

[Environment variables](#environment-variables) | [Admin route](#admin-route) | [Metrics](./metrics.md)

Pass these options to `adapter({ ... })`. See [the types](../src/index.d.ts) for details.

| Adapter setting | Options |
| --- | --- |
| Build and startup | `out`, `precompress`, `envPrefix`, `warmup`, `tracing`, `trustTraceparent` |
| HTTP | `healthCheckPath`, `readinessCheckPath`, [`bodyLimits`](#request-body-limits) |
| Static files | [`staticHeaders`](#static-response-headers), `staticCacheControl`, `staticDotfiles`, `staticLastModified` |
| WebSockets | `websocket` accepts the options below. |

Set `websocket` or `precompress` to `false`, `null`, `''` or `0` to turn it off.
Omitting `precompress` keeps static asset compression on. The strings `"true"`,
`"1"`, `"yes"` and `"on"` also turn either one on, in any case. Other text, such
as `"false"`, is refused. For an environment switch, use an explicit comparison
such as `websocket: process.env.WEBSOCKET === 'true'`.

Choose a dedicated output directory for `out`, such as `build` (the default) or
`dist/server`. The adapter removes its previous contents before writing the
build. A relative path resolves from the working directory where you run the
build, even with a separate Vite root. Absolute paths and shared output folders
such as `../../dist/web` work too. You can build through a linked parent
directory. If the output itself is a link, the build replaces it with a
directory. Empty paths, the project and working directories, and their parents
are refused, also when written as another path to the same directory, such as
`\\localhost\C$\app`.

| In `websocket` | Options |
| --- | --- |
| Routes | `handler`, `path`, `authPath`, `adminPath`, `adminAuthAcknowledged` |
| Connection | `earlyConnection`, `idleTimeout`, `sendPingsAutomatically`, `maxPayloadLength`, `maxBackpressure`, `closeOnBackpressureLimit`, `closeDrainTimeoutMs`, `compression` |
| Admission | `allowedOrigins`, `upgradeTimeout`, `upgradeRateLimit`, `upgradeRateLimitWindow`, `authPathRateLimit`, `authPathRateLimitWindow`, `upgradeAdmission`, `messageAdmission` |
| Policy | `allowSystemTopicSubscribe`, `authorizeWireSubscribe`, `allowNonAsciiTopics`, `authPathRequireOrigin`, `compressCredentialedResponses`, `unsafeSameOriginWithoutHostPin` |
| Resources | `maxTopicSeqEntries`, `pressure`, `egress`, `protection`, `postureExport`, `consistencyAuditIntervalMs`, `resourceGrowthAuditIntervalMs` |
| Monitoring and workers | `metrics`, `primaryInit`, `workers`, `stateHashIntervalMs` |

A `subscribe` or `subscribeBatch` hook of your own decides which topics a client
may join. With an `upgrade` hook and none of these, a client can join only a topic
the server granted to its connection with `platform.subscribe(ws, topic)`. A
refused one is [named in the log](./errors.md#adapter-err-subscribe-ungranted).
Without any of these hooks every valid topic outside the `__` system namespace is
open, and the server [says so once at start](./errors.md#adapter-err-subscribe-open).

`websocket.authorizeWireSubscribe` states the rule: `true` requires a server grant
when no hook decides, `'strict'` requires the grant and the hook, and `false`
declares that every topic is public. The Vite dev plugin reads it from the adapter.
Pass it to `createTestServer` yourself.

Clients can already subscribe while `init` is awaiting other work. When `init` then
calls `platform.authorizeWireSubscribe()`, the server checks those subscriptions
again and removes the ones the rule refuses. Such a client gets
`subscribe-denied` after `subscribed`, and keeps what it has received until then.

Decide in the hook itself. `platform.subscribe` and `platform.checkSubscribe` ask
the hook, so calling one for the topic the hook is deciding, or for the parent of a
topic that has none, runs the hook again, thousands of times for one request, also
when the hook does not wait for the answer. Once 4096 of these calls wait on one
connection, or 16384 started without a pause, its further ones answer `RATE_LIMITED`
until none waits, and the server [says so
once](./errors.md#adapter-err-subscribe-hook-loop). Await every such call: one that
a function of its own makes without being awaited can still hold the worker for
good, because each check has ended before the next one starts. Calling them for
another topic is fine unless the rule for that topic asks back.

`allowSystemTopicSubscribe`, `allowNonAsciiTopics`, `authPathRequireOrigin`,
`compressCredentialedResponses`, `earlyConnection`,
`unsafeSameOriginWithoutHostPin` and `adminAuthAcknowledged` accept only `true`
or `false` (or `undefined` for the default). Convert environment variable
strings to booleans before passing them. The same holds for `devSkipOriginCheck`
on the `uws()` Vite plugin. In development it skips Vite's host policy for
WebSocket upgrades and authentication requests, and the origin check on
WebSocket upgrades. The authentication route keeps its origin check unless
`authPathRequireOrigin` is `false` as well.

`authPathRequireOrigin: false` lets native (non-browser) clients use the
authentication route, which send neither an `Origin` nor `Sec-Fetch-Site`. A
request that names an `Origin` still has to pass `allowedOrigins`, so list the
origin of a webview or of a page on another site that uses the endpoint.
`Sec-Fetch-Site: cross-site` without an `Origin` stays refused.

To compare worker state in a [Linux cluster](./deployment.md), set
`websocket.stateHashIntervalMs` to a positive interval in milliseconds,
such as `30000`. Workers report a hash of their topic sequence numbers.
The primary logs disagreements. By default (`0`), or with a single
process, no reports are sent. See the [environment variables](#environment-variables)
to change the comparison window or enable restarts.

`websocket.closeDrainTimeoutMs` gives a closing socket up to 5000 milliseconds
by default to flush queued writes and complete the close handshake. The adapter
terminates the transport if the deadline expires. `createTestServer` accepts
the same option. Vite dev validates the value but uses the `ws` transport's
30-second close timeout. Use booleans for `sendPingsAutomatically` and
`closeOnBackpressureLimit`. Numeric `compression` and `maxBackpressure`
values must be integers no larger than 2147483647. Only compression accepts zero.
A slow reader can keep almost the entire `maxBackpressure` allowance
(default 1 MiB) queued while continuing to send frames. Account for that
memory on every socket, even with `closeOnBackpressureLimit` enabled.

Set `websocket.idleTimeout` to a whole number of seconds from 8 through
960, or to 0 to disable the idle timeout. The default is 120 seconds.
The build, Vite plugin and test server all validate this range.

Plugin factories warn about unknown option names and suggest the closest
recognized key in development and production SSR. Production browser
bundles keep the warning and omit the spelling suggestions.

The `uws()` Vite plugin warns once per process for each set of unknown keys,
even when SvelteKit loads the configuration again in a worker. It describes
the keys by length and suggests recognized names without printing the
supplied names or values.

The two probes, like every path the adapter answers ahead of your routes -
the auth path, the waiting-room pages, the WebSocket path while an admission
ceiling answers its GETs - are matched on the target **as sent**. A target
that resolves or decodes onto one of them without being spelled as it, such
as `/x/../healthz` or `/%68ealthz`, or that SvelteKit answers as a data or
route-resolution request for one of them, such as `/healthz/__data.json`, is
refused with `400` rather than handed to your router. So is any request
target carrying a byte outside visible ASCII or a `#`, which RFC 9112 does not
allow in a request line: send such characters percent-encoded, as browsers
and HTTP libraries do.

Because a mount is matched as sent, every mounted path (`healthCheckPath`,
`readinessCheckPath`, `websocket.path`, `websocket.authPath`,
`websocket.adminPath`, `waitingRoom.path` and `waitingRoom.admitCheckPath`)
must be spelled the way a client sends it: the WHATWG URL spelling browsers,
fetch and the `ws` client produce, with uppercase escapes. Write
`/gesundheit-pr%C3%BCfung` rather than `/gesundheit-prüfung`, `/a%20b` rather
than `/a b`, and a literal `%` as `%25`; a raw character clients encode, an
escape in lowercase hex, an escape of a character clients send as it is
(`%70`, `%2F`), a `%` that starts no escape, a tab, line feed or carriage
return (which the URL parser drops, so no spelling can carry one), a `.` or
`..` segment or a `\` fails the build. The error names the option and explains
the rule without printing the supplied or corrected path. A segment may
not start with `:` or `*`, which the router reads as a parameter and a
wildcard. Inside a segment both are plain
characters (`/v1/items:get`). `websocket.adminPath` takes no escapes at all,
because the guard that keeps encoded spellings out of the admin prefix reads
ASCII escapes only: spell it with letters, digits and
`- . _ ~ ! $ & ' ( ) * + , ; = : @ | [ ]`. Two exact mounts may not share a
spelling and no mount may sit at or under `websocket.adminPath`, which answers
every path beneath it; exact mounts may nest, and `/healthz` and `/healthz/`
are two routes. A mount that is not in use - the WebSocket paths with
`websocket: false`, the admin prefix when disabled, the waiting-room pages
without an admission ceiling, a `healthCheckPath` of `false`, `null` or `''` -
is not checked for overlaps. `createTestServer` applies the same rule to its
own path options. The `uws()` dev plugin applies it to its `path` and
`authPath`, and to `dashboard.path`, which like `websocket.adminPath` takes no
escapes; since the dashboard answers every path beneath it, neither endpoint
may sit at or under it.

The dev dashboard is loopback-only. When a browser sends `Sec-Fetch-Site`,
the dashboard accepts `same-origin` and `none` (direct navigation). Each Vite
server allows 32 open dashboard event streams. Further requests to
`<dashboard.path>/events` receive HTTP 503 until a stream closes. The page,
snapshot and report remain available. A slow stream skips updates while its
output drains and resumes with a fresh snapshot.

Vite reads `websocket.path` and `websocket.authPath` from the adapter,
including through a wrapper adapter. If the `uws()` plugin also names either
path, the values must agree. An unreadable fallback SvelteKit configuration
stops startup instead of dropping its paths or environment prefix.

`websocket.maxTopicSeqEntries` (default `1000000`) caps the per-topic sequence
registry. Past the cap the least recently published unprotected topic is
evicted and its high-water number carried forward, so a re-published topic
always resumes above what any forgotten topic reached - a counter may skip
numbers, it never repeats one. `0` disables the bound.

Each worker applies `websocket.upgradeAdmission` independently.
`maxConnections` counts pending upgrades and open sockets until close.
Allow at least `maxConnections * maxBackpressure` for queued writes
(about 10 GiB for 10,000 sockets at the default), plus application state
and socket buffers. An unset or zero ceiling emits one startup warning.

`maxConnectionsPerIp` counts the same reservations by the address used
for `upgradeRateLimit`. Further requests for that address receive HTTP 429.
Configure trusted proxies before depending on forwarded addresses.
Leave room for clients behind one NAT, several tabs per user and separate
cursor sockets. IPv6 clients in one /64 share a limit.
`firstMessageTimeoutMs` closes a silent connection with code 1008 unless
a text or binary message arrives in time. Pings and pongs leave the timer
running. Leave it disabled for receive-only clients. Both settings default
to zero (disabled) and accept non-negative safe integers. The timeout is
limited to 2147483647 ms.

`maxConcurrent` caps upgrades in flight. `perTickBudget`
paces how many handshakes complete per event-loop tick behind a finite
`maxDeferred` queue, and `cursorLane.fraction` reserves part of the concurrent
ceiling for the cursor-only lane so a flood of cursor reconnects cannot starve
the main lane. A refused handshake returns its reservations immediately. A
successful one transfers them to the connection, even if an asynchronous
`upgrade` hook deferred the handshake. The adapter passes the request ID
and reservations separately from the object the hook returns. The test server
and its in-memory simulator hold the same reservations until close.

If setup throws after the handshake, the server closes that socket with
code `1011` and returns its reservations. An attribution refusal uses code
`1008`. Neither case calls the application open or close hook. The server
keeps session state on the connection's user data, so freezing that object
in the resolver closes the socket the same way.

At worker capacity the response depends on the request: a
browser navigation to the WebSocket path (or to `waitingRoom.path`, default
`/__waiting-room`) gets a self-polling holding page that reloads when a slot
frees, polling `waitingRoom.admitCheckPath` (default `/__admit-check`), while
WebSocket clients and non-HTML requests keep `503` with a jittered
`Retry-After`. `waitingRoom: false` drops the polling page and answers an HTML
navigation with a minimal accessible `503` instead. Every `503` of these limits is in the
log with its reason, see
[`ADAPTER-ERR-UPGRADE-CAPACITY`](./errors.md#adapter-err-upgrade-capacity). `waitingRoom.template`
takes a full HTML document with `{{token}}` substitution, and
`waitingRoom.renderer` takes a module path that renders per request for
locale-aware pages; the two are mutually exclusive and both are validated when
the adapter is configured.

`websocket.egress` caps publish egress per accounting window: `topic` and
`tenant` ceilings over `messages`, `bytes` and `deliveries`, with `windowMs`,
`maxKeys` and `evictionSample` sizing the ledger. A refused publish returns
`false` (batches refuse atomically), stamps no sequence, and is counted in
`platform.pressure.egress`. Tenants resolve through the WebSocket handler's
`egressTenantOf(topic)` export. Excluding a socket reduces the delivery count
only while it is a live subscriber. A close hook can still read the departing
socket's subscriptions, but the socket no longer counts as a recipient.

Protocol control frames - `welcome`, subscribe acks and denials, `lease-ok`,
the flow-control window grants, protocol errors - are charged against no
egress budget: those budgets meter application-data fan-out, and charging
control frames to them would let an exhausted tenant budget refuse the
grant frames that slow a client down. They carry their own ceiling instead,
because the channel amplifies: a client names a topic in a few bytes and is
answered with a whole frame. The worst legal shape, an 8 KB
`subscribe-batch` that fills the 256-topic cap and pads the rest with empty
entries, each answered with its own denial, comes back as roughly 175 KB
across 2,466 frames, about 21 times the request size, and an amplifier
reaches the ceiling from about 20 KB/s of sustained inbound. Each connection
may be sent 4 MiB of control frames per 10-second window, after which it is
closed with `4429`, the throttle code the bundled client already reconnects
on. The ceiling is
fixed: a client restoring 256 topics is answered with about 15 KB and a
5,000-topic restore costs about 300 KB, so a healthy burst sits far under it.
Application `send` and `publish` traffic is never charged here. See
[`ADAPTER-ERR-CONTROL-EGRESS-EXHAUSTED`](./errors.md#adapter-err-control-egress-exhausted).

<a id="connections-that-hold-the-event-loop"></a>
One guard is always on and has no option, for frames of every kind, pings and
refused ones included. Node reads up to 2 MiB from one connection before the next
has its turn, so several connections that send without a pause add up. When turns
that last more than 250 ms follow each other and more than 8 MiB went by in them, the
connections that sent more than 1 MiB in a turn are closed with `4429`, and
[`ADAPTER-ERR-LOOP-HELD`](./errors.md#adapter-err-loop-held) names them in the log. A
ping counts as 64 bytes (current versions of `ws` end a flood of pings before that),
a message with its size after decompression and 8 bytes more. An import that sends
more than 8 MiB at once to a `message` hook with slow synchronous work can reach
this: send it in parts of less than 1 MB and wait for an answer to each. The guard is
in the built server and `createTestServer`.

The guard does not stop a flood at once. Many connections together can still hold a
worker for some seconds before enough of them are closed, and they may connect
again. Set `upgradeAdmission.maxConnectionsPerIp`, or
[limit an address in the firewall](./deployment.md#connections-and-file-descriptors).
Several clients that send without a pause can also stay connected, when together they
do not fill the server. `messageAdmission` limits what each of them may send.

`websocket.protection` (default `'normal'`) is the graduated protection
posture over the 1 Hz pressure signal, and it governs only the admission of
new upgrades - an open connection is never touched at any level. `'auto'`
escalates fast and relaxes slow: `normal -> elevated` after sustained
`pressure.active`, `elevated -> siege` once over-capacity upgrade rejects run
at twice the gate's admit rate. `siege` steps down to `elevated` after ten
samples (about ten seconds) with the rolling reject rate below that, whatever
`platform.pressure` reports, and `elevated` returns to `normal` after ten
samples without pressure or rejects. What `siege` itself refuses does not count,
so under a flood that goes on the two levels alternate while the ceilings hold.
A refused cursor-lane upgrade does not count either: the lane can be full while
there is room for every other connection.
`'elevated'` and `'siege'` pin a level for incident response. At `elevated`
every capacity refusal widens its `Retry-After` jitter; at `siege` new
upgrades are refused at static-serve cost, `/__admit-check` always answers
`202` with a doubled `pollAfterMs`, and a browser navigation to the WebSocket
path gets the capacity page rather than `426`. A per-IP `429` never feeds the
escalation - that is an attack signal, not capacity. The live level reads back
as `platform.protection` and layers `'CAPACITY'` onto `platform.pressure`
(`MEMORY` still outranks it). Only the `siege` step needs a ceiling:
escalation to `siege` compares the over-capacity reject rate against the
gate's admit rate, so without `upgradeAdmission.maxConcurrent` or
`maxConnections` there is no rate to compare and `'auto'` stops at
`elevated` - which it still reaches on sustained pressure alone.

`websocket.postureExport` opens a local stream socket - a unix domain socket
path, or a `\\.\pipe\...` named pipe on Windows - and pushes the live posture
to every connected consumer as newline-delimited JSON
(`{"v":1,"posture":"elevated","reason":"PSI","value":0.83,"psi":{...},"cpuThrottle":{...}}`):
once on connect, once per transition, and once per 1 Hz sample, so a consumer
that stops receiving lines knows the adapter is gone. Local-only and
payload-free. Nothing at the path is deleted except a socket that no process
serves any more. While another process listens there, a new one waits and takes
the path over when it stops.

`websocket.consistencyAuditIntervalMs` (default `5000`) runs the shared
invariant predicates against a bounded, structure-only snapshot of live
connections on a slow, jittered, unref'd timer, off the hot path. A violation
logs and increments `platform.assertions`; only a subscription slot that is no
longer a `Set`, persisting across two consecutive audits, escalates to a
deferred worker restart. `0` disables it and schedules no timer.
`websocket.resourceGrowthAuditIntervalMs` (default `0`, off) is the
observe-only counterpart: it trends the SIZE of the live bookkeeping
collections and logs one throttled warning when a series climbs monotonically,
the signature of a close, unsubscribe or eviction path that stopped shedding.

## WebSocket methods

The socket passed to a handler accepts strings, array buffers and views.
`ws.cork(fn)` returns the socket. `ws.ping(data)` sends up to 125 bytes and
`ws.getRemotePort()` reads the TCP peer port. The simulator accepts pings
without network traffic and reports port zero.

`ws.isSubscribed(topic)` and `ws.unsubscribe(topic)` accept a string or its
UTF-8 bytes. For a typed array or DataView, only the visible range is used.

With WebSocket `compression` enabled, eligible text messages need at least
256 UTF-8 bytes and binary messages need at least 512 bytes. The size
includes the event envelope or binary protocol header. An explicit
`compress: false` always sends the original bytes. Plain messages sent
together can share a socket write even when the client negotiated compression.

Use `sendFirstFragment`, `sendFragment` and `sendLastFragment` for one
message. The adapter buffers the parts up to the backpressure limit and
sends them together on the final call. Binary and compression flags come
from the first part. Starting another message discards any unfinished one.
A return value of `2` means the message was dropped.

## WebSocket cookies

The cookies of `upgrade` and `authenticate` take the first value of a repeated
name. Only ASCII spaces (`0x20`) and horizontal tabs (`0x09`) are trimmed from
names and values, regardless of which SvelteKit or `cookie` version the
application resolves. Other whitespace such as U+00A0 stays part of the name,
so a padded name never stands in for an unpadded one such as a `__Host-`
session cookie. SvelteKit 2 resolves `cookie` `^0.6.0` by default, which trims
with `String.prototype.trim()`: on its HTTP routes a name padded with U+00A0 is
trimmed. To apply the strict trimming there too, override `cookie` to `^0.7.2`
in your app's `package.json` or upgrade to SvelteKit 3.

When `authenticate` returns `false`, the 401 also carries the cookies it set or
deleted with `cookies.set()` and `cookies.delete()`, for example to remove an
expired session. The client then opens no WebSocket.

Do not store a `Partitioned` and an unpartitioned cookie under the same name.
The browser sends both, and their order decides which one is read.

SvelteKit 3 routes using `cookie` 2.x preserve surrounding double quotes in a
cookie value. The WebSocket hooks remove those quotes.

## Request body limits

Use `bodyLimits` to lower [`BODY_SIZE_LIMIT`](#environment-variables) for
specific routes. For example, cap form submissions at 16 KiB on
`/app/forms` and its descendants.

```js
import adapter from 'svelte-adapter-ws';

adapter({
  bodyLimits: [
    { path: '/app/forms', prefix: true, methods: ['POST', 'PUT'], bytes: 16384 }
  ]
})
```

- Give `path` as a decoded absolute pathname including your SvelteKit base.
  Leave out the query, fragment and dot segments.
- By default the path must match exactly. With `prefix: true`, the rule
  also matches `/app/forms/signup` but skips `/app/forms-old`.
- Omit `methods` for all methods that can carry a body. Otherwise supply
  a nonempty array of uppercase methods. The server never reads a body
  for `GET` or `HEAD`, so neither is allowed in the list.
- Set `bytes` to a nonnegative safe integer. It counts the whole body,
  including multipart framing. The smallest matching limit wins. A rule
  cannot raise the server limit.

An upload has no time limit of its own. While your app reads the body, 160 KiB
have to arrive in every ten seconds, or the connection closes. The same pace
holds for a body that nobody reads, such as one behind a redirect or a refusal.
The server throws away up to 8 MiB of it after the answer.

### Request head size

A request head, which is the request line and all headers together, may have
16 KB, of pages and WebSocket handshakes alike. A larger one is answered `431`.
Raise the limit when a login splits a large session over several cookies. It is
the limit of Node, so Node's own flag sets it:

```sh
node --max-http-header-size=32768 build
```

`NODE_OPTIONS=--max-http-header-size=32768` does the same, and so does
`UWS_HTTP_MAX_HEADERS_SIZE=32768`, the variable of svelte-adapter-uws. It wins over
the flag. `envPrefix` does not apply to its name, and a value that is not a positive
whole number stops the start.

## HTTP response streams

Response streams normalize strings to UTF-8 and preserve the exact bytes of
ArrayBuffers and typed-array/DataView slices. Invalid chunks fail the response
and cancel the producer. A finite single-string body has the same dynamic
compression eligibility as its byte equivalent. Requests with credentials
skip compression unless explicitly enabled. A response with `Set-Cookie`
can still be compressed, but only the original caller receives it.
Use `Cache-Control: no-transform` to keep the original bytes.

Eligible dynamic bodies from 1 KiB up are compressed with Brotli, zstd or
gzip, as the client prefers. zstd needs Node 22.15 or 24. Bodies over 64 KiB,
for gzip over 8 KiB, and up to 1 MiB use the worker pool. Concurrent
readers of the same public render share the result for each encoding. The
adapter adds `Accept-Encoding` to `Vary` on compressed responses unless
`Vary` already contains that token or `*`.

Deferred response streams flush their first ready bytes without waiting for
later producer work. Ready finite bodies retain length framing and compression.
Streams waiting for later data preserve a valid declared length or use
chunked framing. They bypass shared rendering and compression. Socket disconnects
cancel and release response readers even after a POST body has finished.

When [proxying a decoded fetch response](proxy-responses.md), drop stale
`Content-Length` and `Content-Encoding` headers. A length mismatch closes
the connection and reports [`ADAPTER-ERR-SSR-LENGTH`](errors.md#adapter-err-ssr-length).

A download may take as long as it needs while the client keeps taking data. A
client that takes nothing for 60 seconds loses its connection within the next
ten. When the server stops, it waits for open responses up to `SHUTDOWN_TIMEOUT`.

### Sharing one render

Concurrent `GET` requests without credentials for the same page can share
one render if the response declares itself public. A response is public when
`Cache-Control` includes `public` or a positive `s-maxage` without `private`,
`no-store` or `no-cache`. Without an explicit caching policy each request
renders for itself, because even a request without cookies may depend on
credentials, client address or server state.

Every `s-maxage` must be a positive whole number, unquoted and with no
whitespace around `=`. One that is zero, missing, quoted or otherwise invalid
prevents sharing, even alongside `public` or a valid `s-maxage` in the same or
another `Cache-Control` header. A quoting mistake anywhere in the header
prevents it as well.

For a page that is identical for all visitors, call
`setHeaders({ 'cache-control': 'public, max-age=0' })` in its `load`.
Concurrent requests can then share the render, while browsers and CDNs must
revalidate before reuse. Set `s-maxage=0` to turn off both reuse in shared
caches and render sharing.

Builds made before `0.6.0` ignore the value and share a
response with `s-maxage=0`. To tell the two apart, import
`handler/ssr-dedup.js` from the build: current builds export
`SSR_SHARING_CONTRACT` (`{ version: 2, sMaxAgeZeroDeclines: true }`), older
ones do not.

## Admin route

When your WebSocket handler exports an `admin(request)` function -
`svelte-realtime`'s auth-gated observability handler is the canonical one - the
adapter mounts it at the reserved `/__realtime/*` path, matched **before** the
static and SSR lanes. The adapter bridges the `node:http` request to the
framework-agnostic Web `Request` -> `Response` contract the handler speaks and
writes the response back; it is pure transport plumbing, so **all**
authorization lives in your handler (the adapter never inspects or
short-circuits the decision). A handler that throws, rejects, or returns a
non-`Response` yields a generic `500` with no detail leaked. The route is a
no-op unless the handler exports `admin`, so existing apps are unaffected.

The prefix is matched on the target **as sent**, while the lanes behind it read
the target differently - building the `Request` resolves dot segments, and both
the prerendered lookup and SvelteKit's router percent-decode before matching.
Where those readings disagree the request is refused with `400` rather than
rerouted:

```
GET /__realtime/../reflect          inside the prefix, resolves out of it
GET /foo/../__realtime/introspect   outside the prefix, resolves into it
GET /%5f%5frealtime/introspect      outside the prefix, decodes into it
```

Each is routed as one path and read as another, and rerouting would pick one of
those readings on the caller's behalf. So while the route is mounted, an app
route inside the prefix is unreachable by the encoded spellings as well as the
resolved ones. That is worth knowing if the reservation is part of a security
boundary: a fronting proxy's ACL written against the literal `/__realtime` sees
none of these spellings, so the adapter refuses them and the proxy does
not. Without an `admin` export there is no mount and no
reservation, and the prefix is an ordinary path your own routes can serve. One
spelling stays inside the prefix on every reading and is passed through: an
encoded separator, as in `/__realtime/..%2freflect`, reaches your `admin()`
handler with the `%2F` intact. Split the pathname on `/` before decoding any
segment - as `svelte-realtime`'s `admin()` does - so a decoded `..` can never walk
your own routing.

Configure the prefix with `websocket.adminPath`:

```js
import adapter from 'svelte-adapter-ws';

// vite.config.ts - inside sveltekit({ adapter: ... })
adapter({
  websocket: {
    adminPath: "/__ops", // relocate it (default '/__realtime')
    // adminPath: false    // OR disable the auto-mount entirely
  },
});
```

Set a **string** to relocate the route (defense-in-depth, or to avoid colliding
with an app route), or **`false`** to disable the auto-mount entirely - for apps
that mount the `admin` handler themselves through a SvelteKit `+server.js` route
(with their own middleware), so there is no second adapter-owned mount point. It
must be an absolute path differing from `websocket.path` and
`websocket.authPath`, spelled as [every mounted path](#configuration) is but
without escapes, with no other adapter mount at or beneath it; an invalid value
fails the build. The `svelte-realtime`
admin handler is mount-prefix agnostic, so the path is configured here in one
place.

Because the adapter cannot see whether your handler gates its own requests, it
warns once at boot that the mounted route carries no adapter-level
authentication. Set `websocket.adminAuthAcknowledged: true` once the handler
validates a session cookie, bearer token or equivalent and that line stops
appearing; it changes nothing about routing or authorization.

## Building server modules

Add `uws()` after `sveltekit(...)` in your Vite config. Keep your existing
adapter options. A minimal SvelteKit 3 setup looks like this.

```ts
// vite.config.ts
import adapter from 'svelte-adapter-ws';
import { sveltekit } from '@sveltejs/kit/vite';
import uws from 'svelte-adapter-ws/vite';

export default { plugins: [sveltekit({ adapter: adapter({ websocket: true }) }), uws()] };
```

If your SvelteKit 2 project configures the adapter in `svelte.config.js`,
keep `sveltekit()` without arguments.

The plugin builds handlers, metrics, tracing, the waiting-room renderer
and `primaryInit` with the app. Each gets a separate entry so starting the
cluster primary does not load the WebSocket handler. Without the plugin,
building those modules requires esbuild in the app. SvelteKit 3 virtual
imports such as `$app/env/private` still require the plugin. If the build
names one of these imports, add `uws()` and rebuild.

The Vite plugin resolves SvelteKit aliases in `websocket.handler` and
`websocket.metrics` during development and builds. The esbuild fallback
resolves them too. In SvelteKit 2, for example, use
`handler: '$lib/server/socket.js'` or define a plain or wildcard alias in
`kit.alias`. Use a file path for directories with package entry points,
since Vite and esbuild may choose different files. The plugin shares the
metrics registry with routes that import it. The standalone esbuild
bundle has its own copy, available through `platform.metrics`.

During prerendering and preview, hooks can read optional fields with
`event.platform?.requestId`. In `vite dev`, if WebSockets are configured
without the plugin, accessing a platform property shows the setup above.
For live WebSocket connections, run `vite dev` with the plugin or start
the built server with `node build`.

## Tracing

Set `tracing` to a server module whose default export or named `tracing` or
`provider` export implements `startSpan(name, options)`. The built server opens
spans for HTTP requests, WebSocket upgrades and messages. Read the active
context with `platform.trace.current()` or `platform.traceContext`.

Without a provider the server leaves incoming headers alone. The WebSocket
`upgrade` hook receives `traceContext: null`, and `platform.traceContext` in
`open` and `message` starts out null. To use a header explicitly, apply your
own trust checks before calling `platform.trace.extract(headers)`. Activate
the result for one operation with `platform.trace.withContext(context, fn)`.

The top-level `trustTraceparent` option controls automatic use of W3C
`traceparent` and `tracestate` headers on HTTP requests and WebSocket upgrades.

- `'always'` (default) accepts valid context from any client. This keeps browser
  traces connected. Any client can choose the trace ID and set the sampled flag,
  which can force a parent-based sampler to record the request.
- `'proxy'` accepts context only when `TRUSTED_PROXIES` is configured and the
  connection passes the same peer checks as forwarded headers. On a public
  endpoint, list only your proxy addresses and configure the proxy to strip or
  replace untrusted trace headers. A proxy that simply forwards client headers
  still lets the client choose the trace ID and sampling flag.
- `'never'` starts independent traces. Applications can still read the headers
  and use `platform.trace.extract()` explicitly.

Each WebSocket message starts a new root span. Its provider options contain
`parent: null` and, when available, the upgrade context in `links` as a
one-element array. Map that context to a span link in your tracer. Child
operations inherit the message span. Cluster relays carry each publish's
context to the receiving worker, even when several publishes share a flush.
An explicit context travels without a provider too.

Each SSR request, authentication hook call and WebSocket connection gets its
own platform object and request ID. Getters such as `platform.connections` stay
live. A socket keeps its upgrade trace on its own platform, leaving the shared
platform and other requests untouched.

Use `platform.trace.withContext(null, fn)` for carrier-less background work.
It clears inherited context, including the connection fallback, for the callback
and its async descendants. A valid context activates that parent instead.
The caller's context is restored after return, throw, or rejection. This boundary
also works without a provider and in development and testing. Inside it,
`current()` and `platform.traceContext` return null until a new context or span is
activated, and `run()` starts a root operation. Providers must treat a null parent
as a root, so an OpenTelemetry adapter extracts a carried parent into
`ROOT_CONTEXT` and starts from `ROOT_CONTEXT` when there is none, rather than
from `context.active()`.

## Canonical host aliases

Set `CANONICAL_HOST_ALIASES` to comma-separated, case-insensitive exact authorities
(such as `www.example.com,preview.example.com:8443`) to return a 308 redirect to
`ORIGIN` before static delivery or SSR. Ports match exactly. `ORIGIN` must be an
HTTP(S) origin without credentials, path, query or fragment, and its authority
cannot be an alias. Raw paths and queries and the request method are preserved.
Mounted health and readiness probes remain available. Unlisted hosts serve
normally; configured proxy host, port and protocol headers keep their existing
trust behavior. This feature is disabled by default.

## Static response headers

SvelteKit's `handle` hook does not run for static and prerendered files.
Set their extra response headers with `staticHeaders`:

```js
import adapter from 'svelte-adapter-ws';

adapter({
  staticHeaders: {
    'x-frame-options': 'DENY',
    'referrer-policy': 'strict-origin-when-cross-origin'
  }
});
```

Pass a plain object with case-insensitive keys and string values. A `Map`,
`Headers`, `Set`, array or class instance fails the build.
`Object.fromEntries()` converts a `Map` or `Headers`. An invalid header name
and a value with a control character fail the build as well.

The static handler manages `content-type`, `content-encoding`,
`content-range`, `content-length`, `transfer-encoding`, `date`, `etag`,
`last-modified`, `cache-control`, `vary` and `accept-ranges` itself.
Setting one of these logs a build warning and has no effect. Use
`staticCacheControl` for cache policies per path. A configured `trailer` is
left out of the answers.

## Static file revalidation

Each worker caches up to 64 MiB of static and prerendered bytes. Files over
4 MiB and representations that exceed the remaining budget stream from disk.
Keep the deployed files in place for the lifetime of the worker. Restart
the worker to index a new build.

The adapter hashes mutable static and prerendered files once when it indexes
them. A timestamp change alone keeps the ETag stable. Editing the bytes
changes the tag even if the size and file time stay the same. Identity,
Brotli, gzip and zstd have distinct tags. Identity uses a strong digest that
allows a matching `If-Range` to resume. Compressed tags stay weak. Send the tag for the selected encoding
in `If-None-Match` to revalidate it. A weak tag in `If-Range` results in the
full response. A single unconditional byte range also works on immutable
files. These have no ETag, so they return the entire file for `If-Range`.
The `bytes` unit is case insensitive. An end beyond the file selects through
the final byte. A suffix longer than the file selects the entire file as a
partial response. This also applies to very long decimal values. A start past
the last byte or a zero-length suffix returns 416 on files with a validator
and the full response on immutable files. Unknown units, malformed ranges
and requests for multiple ranges also return the full response.

By default, `staticLastModified` is `false`. GET and HEAD omit `Last-Modified`
and ignore `If-Modified-Since` and `If-Unmodified-Since`. Set
`adapter({ staticLastModified: true })` to enable file dates for clients
that use them. Future dates and dates before 1900 are omitted. Immutable
assets keep their long-lived cache policy without validators.

## Environment variables

Set `envPrefix` to a string to prefix runtime variables. It defaults to an
empty string.

Use `0` or `1` for `PROXY_PROTOCOL`, `WS_DEBUG`, `RESTART_ON_STATE_DIVERGENCE`
and `SSL_WATCH`. The first three also accept `false` and the last accepts
`true` to keep their defaults. Any other value also keeps the default, and the
server logs a warning that names the variable.

Set `RECONNECT_DISPERSAL_MS` to a whole number of milliseconds. The server
reads the leading decimal integer, so `12ms` means 12. A missing number or a
negative one keeps the default of 5000 and logs a warning. Unset or empty
values for any of these five settings select their defaults. The cluster
primary reads the settings again after `primaryInit`.

The Vite plugin reads the same prefix from the adapter configuration. For
`envPrefix: 'MY_APP_'`, set `MY_APP_ORIGIN` to pin the dev authentication
request URL and same-origin checks; bare `ORIGIN` is ignored. An empty prefix
keeps using `ORIGIN`.

| Variable | Default | Meaning |
|---|---|---|
| `HOST` / `PORT` | `0.0.0.0` / `3000` | Listen address. |
| `ORIGIN` | - | The public origin, including scheme and port. Set this behind a TLS proxy to pin same-origin WebSocket upgrades. |
| `CANONICAL_HOST_ALIASES` | _(disabled)_ | Comma-separated host authorities redirected to `ORIGIN` with 308 before static, prerendered and SSR handling. Example: `www.example.com,preview.example.com:8443`. Matching ignores case and preserves explicit ports; no wildcards. `ORIGIN` must be an HTTP(S) origin without credentials, path, query or fragment and cannot be listed as an alias. |
| `PROTOCOL_HEADER` / `HOST_HEADER` / `PORT_HEADER` | - | Proxy identity headers from peers in `TRUSTED_PROXIES` when `ORIGIN` is not pinned. Without `ORIGIN`, the URL your app, your `admin()` handler and your `authenticate` hook see is built from these or from the `Host` header, and each must be what it names: a host name, IPv4 address or bracketed IPv6 address with an optional port, a decimal port from 0 to 65535, and `http` or `https` in any letter case without URL encoding. Anything else is answered `400` before your code runs, and a refused configured header prints one warning naming it. |
| `ADDRESS_HEADER` / `XFF_DEPTH` | - / `1` | Client IP resolution behind proxies. |
| `TRUSTED_PROXIES` | - | CIDR allowlist for the socket peer, PROXY v2 source, and intermediate X-Forwarded-For hops. A nonempty list naming no proxies stops startup. CIDR prefixes require decimal digits. Hexadecimal IPv4-mapped addresses require a prefix of 96 to 128. Dotted mapped addresses also accept the equivalent IPv4 prefix of 0 to 32. |
| `BODY_SIZE_LIMIT` | `512K` | Request body cap (413 above it). Adapter [`bodyLimits` rules](#request-body-limits) can lower the cap by path and method. |
| `SHUTDOWN_TIMEOUT` | `30` | Seconds for the whole teardown sequence - app shutdown hooks, the WebSocket drain, then the HTTP in-flight drain share this one budget; `0` removes it (live WebSockets still drain within 30s - a socket never ends on its own), so a hook that never settles holds the process until a second stop signal or the supervisor forces it to exit. A request still open when it runs out has its `request.signal` aborted before it is dropped. |
| `SHUTDOWN_DELAY_MS` | `0` | Readiness-flip lead time for balancers that poll. |
| `RECONNECT_DISPERSAL_MS` | `5000` | Reconnect-advisory window at drain; `0` disables the advisory. |
| `PROXY_PROTOCOL` | off | `1` accepts a single PROXY v2 preamble at connection start. Unlisted peers keep their socket address. When disabled, send ordinary HTTP without a preamble. |
| `SSL_CERT` / `SSL_KEY` | - | Paths to a PEM certificate and matching unencrypted private key. Startup checks both files before listening. [ADAPTER-ERR-TLS-FILES](errors.md#adapter-err-tls-files) identifies an unreadable, malformed or mismatched file by path. |
| `SSL_CIPHER_POLICY` | `aead` | TLS 1.2 requires ECDHE and AEAD. `compatibility` restores Node's default cipher selection. Empty or unknown values stop startup. See [native TLS cipher policy](./native-security.md). |
| `SSL_SNI_HOSTS` | - | Flat comma-separated SNI host override for the certificate's hot-reload; defaults to SAN DNS names, then subject CN. |
| `SSL_WATCH` / `SSL_RELOAD_DEBOUNCE_MS` | `1` / `500` | Certificate hot-reload watch. |
| `CLUSTER_WORKERS` | - | In-process cluster: worker-thread count or `auto` (Linux, see [deployment](./deployment.md)). |
| `CLUSTER_MODE` | `reuseport` | The only supported mode; `acceptor` is refused with the reason. |
| `CLUSTER_RELAY_RING_KB` | `256` | Shared-memory relay ring per direction per worker; `0` = postMessage only. |
| `CLUSTER_RELAY_MAX_PENDING_KB` / `_MAX_PENDING_MS` | `4096` / `5000` | Per-peer relay spill ceilings; a worker past them is quarantined and replaced. |
| `CLUSTER_RELAY_MAX_FRAME_KB` | pending KB | Sender-side ceiling on one relayed envelope; `0` disables. |
| `WORKER_BOOT_TIMEOUT_MS` | `60000` | Boot deadline for a worker that stops acking liveness mid-init; `0` disables. |
| `STATE_HASH_EPOCH_MS` | `0` | Time window in milliseconds for grouping worker hashes. With `0`, the primary uses twice `websocket.stateHashIntervalMs`. Set that option above zero to enable reports. |
| `RESTART_ON_STATE_DIVERGENCE` | off | Set to `1` to restart minority workers after state divergence. Detection requires `websocket.stateHashIntervalMs` above zero. The same switch also restarts workers that report a relay gap, independently of hash reporting. |
| `WS_DEBUG` | off | Set to `1` to enable structured WebSocket debug logging: one line for each upgrade (admitted, refused with the status and the reason, or aborted), plus open, close, subscribe and publish. Sessions are named by a keyed reference and addresses by their class |

A second `SIGTERM` or `SIGINT` forces shutdown, including during
initialization or the load-balancer delay. It aborts outstanding request
signals, bypasses unfinished hooks and cleanup, and exits with status 1. In a
cluster, workers first abort their own requests; a worker that cannot respond
is killed with `SIGKILL` after five seconds. The first signal retains
the normal graceful shutdown behavior. Invalid cluster configurations refuse
the boot (see [deployment](./deployment.md)).
