# Architecture

[Overview](../README.md) | [Reference](../README.md#documentation)

## API probe

`probe/ws-api-facts.mjs` empirically verifies every
`node:http` and `ws` behavior the adapter design relies on - send results and
backpressure signals, closed-socket behavior, the upgrade flow, payload
limits, compression, shutdown drain and listen options. Run `npm run probe`
before and after upgrading Node or `ws`. Save a copy of the local report at
`probe/ws-api-facts.report.md` before the second run overwrites it.

What the probe establishes, and what each fact means for the adapter:

- `send()` returns nothing and never throws, on an open or a closed socket.
  The uWS-shaped tri-state return has to be synthesized by the facade from
  `bufferedAmount` plus the send callback, which does report
  `WebSocket is not open: readyState 3 (CLOSED)` for a dead socket.
- Nothing on a `ws` socket throws when it is closed - not `send`, not `ping`,
  not `close`. The throw-on-closed contract that drives dead-connection
  cleanup in the extensions package is entirely facade work here.
- There is no native pub/sub: none of `subscribe`, `unsubscribe`, `publish`,
  `isSubscribed`, `getTopics`, `cork` or `getBufferedAmount` exists on a
  socket, and `WebSocketServer` has no `publish`. Topic fan-out is a JS
  registry walk.
- `bufferedAmount` is in bytes and grows under a slow consumer; the send
  callback fires once the peer drains, which is the drain signal the
  backpressure pump needs.
- The handshake survives an `await` before `handleUpgrade`, so async
  admission before completing the upgrade works; destroying the socket
  mid-upgrade refuses the client cleanly.
- `http.close()` does not call back while a WebSocket is open, and live
  sockets keep working after it. The adapter drains them itself.
- `server.listen({ reusePort: true })` is `ENOTSUP` on Windows, which is
  why the in-process cluster requires Linux and refuses everywhere else
  instead of booting workers whose binds fail.
- The public `@sveltejs/kit/node` primitives (`getRequest`, `setResponse`,
  `createReadableStream`) are all present, which is what the HTTP half is
  built on - never adapter-node's private handler.

## HTTP and TLS

A built SvelteKit app serves over `node:http` - or
`node:https` with first-class in-process TLS: a PEM pair (`SSL_CERT`/
`SSL_KEY`) and certificate
hot-reload (`SSL_WATCH`, default on; `SSL_RELOAD_DEBOUNCE_MS`) that
registers a renewed certificate under its SAN DNS names (or the flat
`SSL_SNI_HOSTS` override) in place, so a certbot
renewal is served on new SNI-matched handshakes without re-binding the
listen socket or dropping a live connection. Where a folder cannot be
watched, a look at the files every minute finds the renewal. A file that something other
than a regular file replaced, such as a named pipe, is left unread: the old certificate
stays in use and the log says so once. A non-SNI / unmatched-SNI
client keeps the boot-time certificate until a restart: the default
context is static. The probe TLS section runs unattended against committed
fixtures. HTTP serving goes through the public
`@sveltejs/kit/node` primitives - `getRequest`, `setResponse`,
`createReadableStream` - bundled into the build output so a production
install needs no devDependencies.

At startup the static index resolves the client and prerendered roots
separately. Symbolic links and junctions must stay inside their own resolved
root and respect the dotfile policy, including links for precompressed
files. The index visits each directory once under its real path. A link
from `latest` to `v3` leaves `v3` as the public directory.

The static index negotiates precompressed representations by
the weights in `Accept-Encoding` (RFC 9110 12.5.3). Mutable files use a strong ETag for
identity bytes and distinct weak tags for Brotli and gzip. Single byte ranges
use the selected representation's coordinates, including on immutable assets.
An unsatisfiable range, including the zero-length suffix `bytes=-0`, returns
416 with that representation's length for a mutable file. Immutable files
have no validator and return the full representation in this case.

The cache checks `If-Match`, `If-None-Match` and `If-Range`. With
`staticLastModified: true`, files with a usable modification time also
honor `If-Unmodified-Since` and `If-Modified-Since`.
`If-None-Match` uses weak comparison, so the selected tag matches with
or without its `W/` prefix, including in a list. `If-Match` accepts a
complete tag issued for any coding and the older weak identity tag. `If-Range` needs
a strong match, so sending a weak tag returns the whole representation.

A 304 repeats the representation's 200 headers, including configured
`staticHeaders`, except for `Content-Type`, `Content-Length`,
`Content-Encoding` and `Content-Disposition`. The cache enforces the
dotfile policy with its `.well-known` exception and the prerendered
trailing-slash alias and 308 rules. Redirect locations are percent-encoded
so a route with a non-ASCII name redirects to the bytes a browser sends
for it. Static text responses
declare `charset=utf-8` for plain text, CSV, Markdown, HTML, CSS,
JavaScript, calendar, WebVTT, and YAML; XML and RTF retain their in-band
encoding declarations. Bodies and ranges are written as views of the
cached buffer, so a slow reader does not retain a separate copy of the
unsent body; under native TLS, which encrypts what it is handed at once,
a body over 1 MiB is handed to the socket one 1 MiB slice at a time as
the socket writes them. Browser-encoded names match indexed filenames, including
Unicode names with a tilde on Windows. Prerendered clean URLs also
accept a composed Unicode alias when it remains non-ASCII and does not
conflict with a real name; directory-style aliases keep their trailing
slash. A request line carrying raw
non-ASCII bytes is refused 400 by node's own parser before any lane reads
it: a request target is ASCII (RFC 9112 3.2) and no `node:http` option,
the insecure parser included, admits one, where the native tier hands the
decoded characters to the lookup. The first anonymous SSR GETs render
independently. Concurrent requests can share a render only if the server
sent a [public response](configuration.md#sharing-one-render) for the same
URL and Accept header in the preceding 30 seconds. The new response must
also be public and fit the sharing cap.
SSR compresses eligible bodies read whole from 1 KiB to 1 MiB, weakens strong
ETags on the coded representation, and skips credentialed responses by default
for BREACH protection. It applies a
default `x-content-type-options: nosniff` fill, and the ecosystem
duplicate-header policy (repeated singleton headers are refused, proxy
identity headers keep their last line). SSR preserves a valid application-declared Content-Length on an
uncompressed body. It verifies the final byte against the end of the stream
and closes the connection if the body and declared length disagree. Without
a declared length, a body read whole carries its measured length and a
deferred stream uses chunked framing. For any request, the writer can read
up to 1 MiB of immediately available chunks as one body. It skips this
step for event streams. The separate sharing limit stays at 512 KiB. HEAD, 204 and 304 responses follow
the bodyless rules in RFC 9110 section 8.6. The server also answers
health and readiness probes over GET and HEAD, gates SSR warmup on readiness,
resolves the client IP through `ADDRESS_HEADER`/`TRUSTED_PROXIES` and drains
in-flight requests on shutdown. The drain waits for SSR handlers even after a
client disconnects, up to the configured shutdown deadline. Admin requests
do not prolong the drain. The server closes their connections once other
work has finished. Each SSR and admin request's `request.signal` aborts when its client disconnects
before the request body has arrived in full - always, for a request
without one - as under SvelteKit's Node adapter, and, with a reason
naming the shutdown, when the shutdown budget runs out and the request is
about to be dropped, so a handler that passes the signal to a `fetch` or a
query can stop.
With `PROXY_PROTOCOL=1`, the server accepts one optional PROXY v2 preamble
at the start of a TCP or decrypted TLS stream. A TCP/IPv4 or TCP/IPv6 source
address from a trusted peer applies to every request on that connection.
A LOCAL health check
uses the socket peer. The maximum preamble payload is 2048 bytes, including
optional TLVs. When `TRUSTED_PROXIES` is set, a peer outside the
allowlist keeps its socket address even if it sends a PROXY preamble.
Forwarded addresses also require a trusted PROXY source. Resolution walks
X-Forwarded-For from the right and stops at the first unlisted hop.

## JSON realtime

The upgrade path with async admission, origin
policy, per-IP rate limiting, upgrade timeout and validated custom 101
headers; the socket facade that synthesizes the ecosystem tri-state send
result (0 enqueued / 1 sent / 2 dropped) from `bufferedAmount` plus the
backpressure ceiling and throws on closed sockets exactly where the
sibling packages' liveness sweeps expect it; the JS topic registry with a
per-topic reverse index so a publish walks subscribers, not connections;
and the full `platform` surface - publish (seq-stamped per topic),
publishBatched with a shared frame when every topic has the same open
subscribers and each can decode it, send, sendTo, sendCoalesced with the drain pump,
request/requestTopic over reply frames,
subscribe/checkSubscribe/unsubscribe with the shared authorization-policy
predicates and pending-subscribe revocation machinery, the game lane
(grantPublish/publishGame), adviseReconnect, hlc, and the extensions-facing
symbol slots under the ecosystem's shared `Symbol.for` keys.

The origin and receiving workers check batch membership through the topic
index. A change during serialization triggers another check before delivery.
With no delivery policy, identical frames can share bytes. Compression without
context takeover shares a result per negotiated window. Queued frames still
use each socket's own send queue and backpressure limit.

Control frames:
welcome, hello/caps with the lease grant, subscribe and subscribe-batch
with resume-on-subscribe gap-fill barriers (closing mid-await settles pending
subscribe tokens without granting and discards active capture buffers across
production, dev and the test server), unsubscribe, resume, reply,
request-n, game, and the oversized-control-frame refusal. The
`authenticate` preflight endpoint has CSRF defense and rate limiting.
`connect({ auth: true })` sends `x-requested-with: XMLHttpRequest` before
opening the socket. Custom middleware that checks this header must accept
`XMLHttpRequest`. With `allowedOrigins: '*'`, native clients can call
the endpoint without an `Origin` header. The endpoint rejects requests
marked `Sec-Fetch-Site: cross-site` under every origin policy.
App hooks fire through the same lifecycle as svelte-adapter-uws (init
before readiness, shutdown inside the drain budget). With svelte-realtime,
export the `init` and `shutdown` hooks returned by `realtime()` from
`src/hooks.ws.js`. If your app also needs its own startup or cleanup, call
and await the matching hook with the same context from your own hook.

Every `websocket.*` option svelte-adapter-uws declares is supported here, with the same
per-connection caps: 1,000,000 for the large retained-state maps, 65,536 for
subscriptions per connection (a landed subscription is a topic-registry
entry as well as a Set entry, so one connection must not be able to hold
hundreds of megabytes the connection ceiling cannot see), and the small
fixed ones for pending subscribes and ingress bindings; the 65,537th
subscribe is answered `subscribe-denied` with `RATE_LIMITED` and
everything held stays.
Graceful shutdown drains live sockets itself (`http.close()` never
completes while one is open). Readiness becomes unavailable when drain
begins; upgrades on accepted connections still follow ordinary admission.
A handshake refused for its origin, a limit or by the application closes its
connection. One that is malformed keeps it for later requests. Every live client gets the reconnect advisory with the
`RECONNECT_DISPERSAL_MS` window (default 5000, 0 disables the advisory)
and a 1001 close, and whatever ignores the close frame past the budget is
terminated.

## Binary wire

The `0x03` frame fan-out for capability-advertising
subscribers with the `wire-id` announce ordered on the same socket before
the first frame, per-connection topic ids (monotonic from 1, never
reclaimed), per-connection codec state attached once per capability and
detached on close, the stateful-drop poison rule (a frame shed past
`maxBackpressure` degrades that capability to JSON until reconnect - a
stateful decoder cannot resync in-band), the shared batch encode with
per-entry JSON fallback, the client-to-server ingress lane
(`wire.ingress:1`, `ingress-bind`/`ingress-bound`, the `game:1` twin
routed through the publish grant) and the compact `game.fanout:1` egress.
The frame layout is pinned against the ecosystem conformance vector
(`test-vectors/binary.json`), varints decoded with division so shared ids
above 2^32 survive. Seq values ride both representations from one stamp.

Within one publish, sockets with matching wire ids and sequence layouts
can reuse the complete WebSocket frame for a shared payload. This includes
compact game events and codecs whose connection state is absent. JSON
readers and filtered `sendTo` recipients share their own frame. For batch
fallbacks the cache follows the original entry, so excluding one reader
from an entry cannot shift later messages. Each socket still checks its
own pressure and flushes its queued writes in order. Connection-specific
encodings, delivery policies and custom send methods keep their own paths.

## Pressure

The 1 Hz sampler behind `platform.pressure` mutates
one stable snapshot in place - publish rate, subscriber ratio, the
memory-wall ratio (distance to the nearest of the V8 heap limit and the
cgroup limit, never arena fullness), the bounded `bufferedAmount` walk
(1024-connection cap, 64 KiB threshold), the exact shed window, kernel PSI
and CFS-throttle signals where Linux provides them, and the top publishers
by rate. `platform.onPressure` fires on reason transitions,
`platform.onPublishRate` once per window; lease grants are sized from the
live heap ratio and subscriber ratio, and the client-reported send-gate
backlog folds into the headline `value`. `websocket.pressure` thresholds
are honored. `npm run bench:slow-consumer` proves engagement end to end: a
TCP-paused consumer must appear in the sampler, shed at the
`maxBackpressure` ceiling, and recover to a clean snapshot - a zero stub
fails the bench.

Read `platform.pressure.baseReason` for the underlying sampled signal when
`reason` reports `CAPACITY`. The live `protection` level can change after
that sample. The live `inflightRequests` count includes HTTP requests
and streamed responses until completion or disconnect. It excludes
WebSocket upgrades and is available before the first sample. All three
fields also appear in `platform.introspect().pressure`.

## In-process cluster

`CLUSTER_WORKERS=<n|auto>` turns the process
entry into a primary that runs the app's `websocket.primaryInit` once
(its return value - SharedArrayBuffers included - replays as
`workerData.app` to every worker and respawn) and spawns one worker
thread per slot. Each io worker binds the shared port itself with
SO_REUSEPORT and the kernel distributes accepts; `websocket.workers`
`{ compute }` slots boot the full app without a listen socket for
app-driven shared-memory work. Cross-worker publish fan-out rides two
SharedArrayBuffer rings per worker (encode once, primary forwards bytes
verbatim, only receivers decode) with postMessage as the fallback and
control lane; per-peer spill ceilings quarantine a worker that stops
draining, and a sender-side frame ceiling refuses the pathological
publish at its source. The primary heartbeats the fleet, escalates a
wedged worker through the clean-exit protocol (a worker that stays blocked
past the grace ends the whole process, with all connections, for the
supervisor to restart), respawns crashed slots under per-slot
exponential backoff with a stable-uptime budget reset, owns the TLS
cert-directory watch (workers swap their own contexts on its
broadcast), and drains readiness fleet-wide before the shutdown delay.
Every invalid configuration refuses before a worker spawns, through
the error catalog. In a multi-worker topology sequenced publishes
require an explicit external authority (`{ seq: <n>, relay: false }`)
or `{ seq: false }` - per-worker counters cannot preserve one
monotonic topic sequence, and the refusal says so at the publish site.

## Runtime parity

The export check compares the socket declaration in both directions,
including payloads and overloads. The reference adapter re-exports the
native socket. When its native dependency changes, check the declarations
in `test/export-parity.test.js` against that version before updating the
pin. The comparison works without installing the native package.

The platform-surface parity site reads both
adapters' platform object literals by AST and fails when a key svelte-adapter-uws
carries is missing here - and it fails instead of skipping when svelte-adapter-uws
checkout is absent (`UWS_SRC` names the checkout). The wire revision is pinned byte-identical against svelte-adapter-uws's
`protocol.schema.json`, and the frame layout against the ecosystem
conformance vector. The deterministic golden trace runs the built
runtime platform under a seeded seam and a virtual clock over scripted
connections and pins every emitted frame - JSON envelopes, batch frames,
wire-id announces, 0x03 bytes, seq continuity across lanes - against a
committed corpus, byte-for-byte (`test/dst-goldens/`; regenerate
deliberately with `UPDATE_GOLDENS=1` and review the diff).
