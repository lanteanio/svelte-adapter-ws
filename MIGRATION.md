# Upgrading svelte-adapter-ws

## From 0.0.1 to 0.0.2-next.0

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
it, list names separated by commas. Only the certificate directory triggers
reloads. When the key lives elsewhere, install the matching key before
replacing the certificate. Restart to replace the default certificate used
by clients without matching SNI.

TLS 1.2 now requires ECDHE and AEAD by default. Check client compatibility
and the [TLS policy](./docs/native-security.md) before deployment.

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

### Update the browser bundle before switching servers

Roll out the updated browser client first if an earlier prerelease is still in
use. A replay cursor from a previous server generation now receives a
`rehydrate` reply. An older client can keep waiting for `end` and miss live
messages. Reload open tabs to pick up the new client.

Numbered topic messages now carry a generation on every connection.
JSON messages include `epoch` alongside `seq`. Numbered binary messages use
`0x04`. Update custom decoders before enabling these messages on the server.
The client only saves recovery offsets that arrive with their generation.
While an older server still sends unpaired offsets, reload the application
snapshot after reconnecting.

Binary presence now carries field changes with joins and leaves. An older
client can advertise `presence.protocol:1` and still ignore the entire update.
Keep `createPresence({ binary: false })` on the server until those clients have
reloaded, then enable binary delivery again.

### Update Smooth clients and servers together

The binary layouts of Smooth acknowledgements, entity updates and CellSnap
frames changed in place. The capability names still end in `:1`. Mixing
versions can drop updates or decode a position incorrectly. Replace every
worker and browser bundle together, and reload open tabs before resuming
binary traffic. See the [payload examples](./test-vectors/smooth-state.json).

### Check environment values

Replace `true` and `false` with `1` and `0` for `PROXY_PROTOCOL`, `WS_DEBUG`,
`SSL_WATCH` and `RESTART_ON_STATE_DIVERGENCE`. Remove empty assignments to
use the defaults. Write `RECONNECT_DISPERSAL_MS` as a nonnegative integer
in milliseconds, for example `5000`. Invalid settings now stop startup.
Check the environment supplied by `primaryInit` as well.

### Check WebSocket options and hooks

Use booleans for `sendPingsAutomatically` and `closeOnBackpressureLimit`.
Keep numeric `compression` and `maxBackpressure` values at or below
`2147483647`. Custom authentication middleware that checks
`x-requested-with` must accept `XMLHttpRequest` on the preflight request.

If you imported option interfaces from 0.0.1, derive them from
`WebSocketOptions` instead. This also works with the native adapter.

```ts
import type { WebSocketOptions } from 'svelte-adapter-ws';

type PressureThresholds = NonNullable<WebSocketOptions['pressure']>;
type UpgradeAdmissionOptions = NonNullable<WebSocketOptions['upgradeAdmission']>;
type WaitingRoomOptions = Exclude<UpgradeAdmissionOptions['waitingRoom'], false | undefined>;
```

In `unsubscribe`, return nothing or a promise that resolves to nothing.
For example, write `unsubscribe(ws, topic) { memberships.delete(topic); }`
so the return value of `Set.delete` stays inside the hook.

For handlers shared with `createTestServer`, use
`satisfies TestWebSocketHandler` from `svelte-adapter-ws/testing` on the
handler object. A value annotated as `WebSocketHandler` can require
production capabilities the test server lacks. Read `requestId` from the
connection context. Test `onPressure` and `onPublishRate` on a built server.

### Check requests and stored addresses

Configure load balancers and probes to send HTTP/1.1 with a Host header.
The server returns 400 for HTTP/1.0, including WebSocket handshakes.
Set `proxy_http_version 1.1;` in each nginx location that forwards to the
adapter. In HAProxy, use HTTP/1.1 on the backend, including health checks.
For example, use `http-check send meth GET uri /healthz ver HTTP/1.1 hdr Host example.com`
with your own hostname and health path.

Use the URL spelling a browser sends for mounted paths. For example, use
`/pr%C3%BCfung` for a probe path containing a u with an umlaut. Keep
mounts distinct and outside the admin and dashboard prefixes.

If you store client addresses as keys, migrate IPv4-mapped IPv6 addresses
such as `::ffff:127.0.0.1` to `127.0.0.1` and use the RFC 5952 short form
for IPv6. Check rate limits and allowlists that compare address strings.

### Check the production origin

Set `ORIGIN` to your public origin, including the scheme and any non-default
port, when terminating TLS at a proxy. Restrict trusted proxy addresses
before using forwarded headers. Test startup, a page load and a WebSocket
connection with your production hostname. See the [quick start](./README.md#quick-start)
and [release history](./CHANGELOG.md) for other changes.
