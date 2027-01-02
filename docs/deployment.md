# Deployment

[Overview](../README.md) | [Reference](../README.md#documentation)

One process serves one core well. On a multi-core Linux host, set
`CLUSTER_WORKERS=<n|auto>` and the built server runs the ecosystem's in-process
cluster: a primary thread supervises one worker thread per slot, every io
worker binds the shared port itself with SO_REUSEPORT so the kernel
distributes accepts (no acceptor bottleneck, no single point of failure), and
publishes fan out across workers over shared-memory relay rings. It reads the
same environment and options and behaves as the native-tier adapter does: `websocket.primaryInit`
seeds shared memory once in the primary, `websocket.workers.compute` carves
out compute workers that boot the app without a socket, crashed workers
respawn into their slot under a backoff budget, and one SIGTERM drains the
whole fleet through the ordinary readiness-flip/hook/drain sequence.

The relay keeps its pending `setImmediate` referenced. An otherwise idle
worker can flush events published by a timer or an immediate callback
without waiting for more traffic.

The shared-memory relay sends each wire publish value once in its JSON
envelope. Each receiving worker reads the value from that envelope for
its own codecs. The primary forwards complete frames in order to each
peer and wakes a waiting peer once per group. Active readers keep draining.

A frame can span several ring refills. The reader checks the declared length
before allocating one buffer for the frame. Size the ring for bursts with
`CLUSTER_RELAY_RING_KB` and set the largest relayed envelope separately
with `CLUSTER_RELAY_MAX_FRAME_KB`. Setting the ring size to zero selects
`postMessage`. The envelope limit applies on both paths.

When drain starts, readiness returns 503 and liveness stays available.
HTTP/1.1 responses that send their headers during drain include
`Connection: close`. This lets clients finish reading the response and
send their next request to a different worker.

The cluster is Linux-only because it relies on SO_REUSEPORT accept
distribution, which is a Linux kernel behavior; anywhere else the boot
refuses loudly. The dev loop does not need it - a single process is the
default and serves development fine - and scaling out across hosts is unaffected:
one instance per host (or per core, where the cluster is not in play) under
the platform process manager behind a load balancer, with
[svelte-adapter-uws-extensions](https://github.com/lanteanio/svelte-adapter-uws-extensions)
providing the cross-instance relay, presence and clustering primitives over
Redis. Container fleets that scale by replicas need neither `reusePort` nor
`CLUSTER_WORKERS` - the balancer already spreads connections across replicas.

**What each worker has for itself:**

- `platform.connections`, `platform.subscribers(topic)`, `platform.closedWsAborts`
  and `platform.assertions` count for one worker, and `platform.sendTo()` reaches the
  connections of one worker.
- `upgradeRateLimit`, `authPathRateLimit` and the `upgradeAdmission` limits count for
  one worker, so four workers together let through up to four times as much.
- The [plugins](./plugins.md) that keep their state in memory have one per worker:
  session, lock, dedup, queue, rate limiting, throttle and debounce, groups, presence,
  revocation and CRDT documents. A login is unknown when another worker gets the next
  request, and `revoke()` closes only the connections of the worker that calls it.
  [svelte-adapter-uws-extensions](https://github.com/lanteanio/svelte-adapter-uws-extensions)
  has versions of most of them that share their state through Redis. The in-memory
  replay refuses to start with several workers, and so does the session store unless
  it is created with `perWorker: true`.
- The `publish()` of `throttle()` and `debounce()` needs `{ seq: false }` as its last
  argument with several workers, because each worker has a timer of its own.

**Speak HTTP/1.1 to it, in origin form.** The server answers an HTTP/1.1
request whose target is a path: a request in any other version, `OPTIONS *`,
a target in absolute form or a tab or another byte below SP in the method or
the target gets `400` and a closed connection (a DEL there gets a `400` and
the connection stays open), as on the native tier, so nginx before 1.29.7,
which proxies with HTTP/1.0 by default, needs `proxy_http_version 1.1;` on
every location that proxies to it (the [proxy guide](./proxies.md) has complete
configurations and the start command), and a load balancer's health check has to
probe a path in HTTP/1.1. Pipelined
requests are answered while each response is written before the next request
on the connection is parsed, which the native tier does once the request
ahead has been handed to the application and the ticks and microtasks it
queued have run. If its answer is still waiting then - on I/O or a timer,
as an endpoint doing I/O does - the connection closes and neither request
gets a byte it did not already have, the native tier's rule. A client that sends the `close` connection token receives its answer
before the socket closes, including when a fixed-length or chunked body ends
in a later read. Later requests on that connection are discarded. RFC 9112 9.3.2 has a client
retry requests a closed connection left unanswered, and browsers do not
pipeline. `vite dev` runs on Vite's own
server, which serves HTTP/1.0 and queues pipelined requests instead.
`test/http-pipelining-real.test.js` and `test/http-request-close.test.js` pin
these boundaries on the built runtime.
An incomplete following request head does not interrupt an active answer,
including an SSE stream. Its 10-second idle deadline starts after that answer
finishes. Completed static, SSR and realtime HTTP answers that fill the
16 KiB response buffer for a read are released before a later pipelined refusal; smaller
answers still held in that read are discarded.

<a id="connections-and-file-descriptors"></a>
**Connections and file descriptors.** Each HTTP connection and each WebSocket holds
one file descriptor. The server never takes the last ones for connections. It keeps an
eighth of the limit, at least 32 and at most 1,024, for files, databases and itself. A
connection past that is closed at once and the others go on. At a limit of 1,024 that
leaves room for about 870 connections.

Once three quarters of that room are taken, a public address that holds more than a
quarter by itself gets no further connection. An IPv6 address counts as its /64
network. The share does not apply to loopback and private addresses, or when
`ADDRESS_HEADER`, `TRUSTED_PROXIES` or `PROXY_PROTOCOL` is set, because a proxy brings
all visitors from one address. If your proxy connects from a public address, set one of
them. [`ADAPTER-ERR-DESCRIPTORS-LOW`](./errors.md#adapter-err-descriptors-low) says in the
log when connections are closed for this reason. The server reads the limit on Linux and
macOS. On Windows there is none.

The server cannot hold off a visitor who comes from many addresses. If the app is
reachable without a proxy, let the firewall limit each address as well. With nftables,
for an app on port 3000:

```text
table inet app_guard {
  set held4 { type ipv4_addr; flags dynamic; size 65535; }
  set held6 { type ipv6_addr; flags dynamic; size 65535; }
  chain input {
    type filter hook input priority 0; policy accept;
    tcp dport 3000 ct state new add @held4 { ip saddr ct count over 600 } reject with tcp reset
    tcp dport 3000 ct state new add @held6 { ip6 saddr and ffff:ffff:ffff:ffff:: ct count over 600 } reject with tcp reset
  }
}
```

**systemd integration** is automatic under a `Type=notify` unit and a no-op
everywhere else: the runtime detects `NOTIFY_SOCKET` and sends `READY` once
the service accepts traffic (after the app's `init` hook resolves in
single-process mode; on first listen in clustered mode), `STOPPING` when a
graceful shutdown begins, and, when `WatchdogSec=` is set, a `WATCHDOG` ping
at half the timeout from a main-loop timer. `Type=notify` is the readiness
gate: systemd does not consider the unit started before `READY=1`, and a
frozen event loop stops the watchdog pings. The messages go through the
`systemd-notify` helper, which on systemd 246 and later waits until the
manager has processed each one before it exits; an older manager may fail to
attribute a datagram whose sender has already exited and silently drop it,
so below systemd 246 run the unit as `Type=simple` without `WatchdogSec=`.

Deployment examples include a [systemd unit](../examples/deployment/svelte-adapter-ws.service)
and [container configuration](../examples/deployment/compose.yaml) with readiness,
restart policy and shutdown grace. The unit runs the app as a user of its own.
Create it, copy the unit, then set `ORIGIN` in the copy to the address in the
visitor's browser:

```bash
useradd --system --shell /usr/sbin/nologin my-app
cp node_modules/svelte-adapter-ws/examples/deployment/svelte-adapter-ws.service /etc/systemd/system/my-app.service
systemctl daemon-reload
systemctl enable --now my-app
```

The container configuration opens one port for each copy, on the machine itself
only, for a proxy in front of it.

<a id="process-1-of-a-container"></a>
With `CLUSTER_WORKERS`, a worker that hangs ends the whole process, so that Docker or an
orchestrator restarts it. As process 1 of a container, for example with
`CMD ["node", "build"]`, Linux ignores the signal for that. The server then aborts, which
prints a stack trace from Node and gives exit code 139 on x86-64 instead of 137. `init: true`
in Compose or `docker run --init` puts a small init process in front, and it ends as usual.

On Linux, run `npm run drill:respawner` to
verify recovery after a worker wedges and after the primary process is killed.
The drill uses its own token-protected fixture and checks that each replacement
process becomes ready before continuing.

## Garbage collection

When the server is ready, the build's entry sets V8's option
`--no-allocation-site-pretenuring` for the process. Without it V8 places objects of
single requests into the old generation on Node 22.24 and 24, and every young
collection then copies requests that ended long ago. The price is for objects that
do live long: filling a cache with a million object literals takes up to half a
second more CPU time. Start the server with
`node --allocation-site-pretenuring build` to keep V8's own behavior.

## Health probes

Use HTTP/1.1 GET or HEAD. The default liveness route `/healthz` returns
200 with `OK` even during a drain. The readiness route `/readyz` returns
200 with `ready` once the server accepts traffic and 503 with the current
state otherwise. HEAD carries the same length as GET and no body. Use
readiness to decide when to route traffic and liveness to decide whether to
restart the process.

## Graceful shutdown

Export `shutdown` from `hooks.ws` to stop timers and flush state while clients are
still connected. New WebSocket upgrades get `503` from then on. Export `dispose` as
well for what the `close` hooks and the last requests still use, such as a message
bus or a session store:

```js fragment
// src/hooks.ws.js
export function shutdown() {
	clearInterval(timer);
}
export async function dispose({ signal }) {
	await bus.close({ signal });
}
```

`dispose` runs once every `close` hook has finished, the promises they returned
included, and the requests in flight are done. Both hooks receive `platform`,
`reason`, `signal` and `deadline` and share the budget of `SHUTDOWN_TIMEOUT` with
the drains. With a `dispose` export the context of `shutdown` carries
`deferDispose: true`, so a library that supports both leaves that part to it.

Import `onShutdown` from `svelte-adapter-ws/shutdown` to register cleanup after the built server drains requests. Return a promise to let the server wait for cleanup alongside other `sveltekit:shutdown` listeners. The disposer returned by `onShutdown` removes just that registration.

The listener receives the shutdown reason and a context with the same `reason`, an abort `signal` and a `deadline` in Unix milliseconds. The signal aborts when the shared budget expires. With `SHUTDOWN_TIMEOUT=0`, both the signal and the deadline are `null`.

<a id="a-stop-while-init-runs"></a>
**A stop while `init` runs.** This is about the `init` hook of `hooks.ws`, not the one of `hooks.server.js`. The shutdown starts at
once, but before the `shutdown` hook it waits up to 5 seconds for `init`, so that one that is nearly through can
finish. The wait counts against `SHUTDOWN_TIMEOUT` and takes at most half of it. With
`SHUTDOWN_TIMEOUT=0` there is no limit. A server that is stopping does not report ready when `init`
finishes.

If `init` is not done by then, or has thrown, the server goes on without it: the
`shutdown` and `dispose` hooks do **not** run, because what they undo is not complete. Everything else
happens as usual, and the exit code is 0. An error of `init` is logged as
[`ws.init-hook.threw`](./errors.md#adapter-err-ws-init-hook-threw). In a cluster each worker does this for itself. A stop while
`primaryInit` runs ends the process at once.

Code in `init` can register its own cleanup for each thing it has opened, before it
waits for the next one. These listeners run after the requests are done, in every mode, also when `init` never finishes.
`init` itself goes on meanwhile, so a listener waits for work that still needs what it closes:

```js fragment
// src/hooks.ws.js
import { onShutdown } from "svelte-adapter-ws/shutdown";

export async function init() {
  const lock = await takeLock();
  const work = migrate();
  onShutdown(async () => {
    await work.catch(() => {});
    await lock.release();
  });
  await work;
}
```

This way a long migration gets the whole `SHUTDOWN_TIMEOUT` instead of 5 seconds. Set that to what it
may take, and let the supervisor wait longer than that before it kills. A migration that never ends
holds the server until `SHUTDOWN_TIMEOUT`, and the lock is then not released.

To end a wait at once, listen for the signal itself with `process.once("SIGTERM", ...)` and
`"SIGINT"`, and throw, or return if `shutdown` can undo what is there. That works in a single
process only: Node delivers no signals to worker threads, so there the 5 seconds apply. An `init`
that blocks the event loop, for example in a long synchronous loop, cannot be stopped this way.

Whatever starts the server has to do two things for this:

- **Send the signal to the server itself.** Start it with `node build`, not with
  `npm start`. npm gives the signal to the shell that runs the script. In many
  images that shell ends without telling the server. All connections are then cut
  and the hooks do not finish.
- **Wait long enough.** The server may take `SHUTDOWN_DELAY_MS` plus
  `SHUTDOWN_TIMEOUT`, by default 0 and 30 seconds. After its own time a supervisor
  kills the server. systemd waits 90 seconds unless told otherwise, `docker stop`
  10 and PM2 1.6. For PM2 add `--kill-timeout 35000`.

`"start": "exec node build"` in `package.json` is no general way out. The server then
gets the signal, but Ctrl+C in a terminal ends it without the shutdown, and Windows has
no `exec`.

**PM2.** Do not add `-i`. It starts separate servers on one port, which pass no messages
to each other without a bus such as Redis, so each page misses the messages of the
others. Set `CLUSTER_WORKERS` instead, on Linux.

**A hosting platform.** Give it `node build` as its start command, or `web: node build` in
a `Procfile`.

- Leave `HOST` at its default. The router of the platform comes from outside the
  container and does not reach a server on `127.0.0.1`.
- Set `ORIGIN` to the public address and `ADDRESS_HEADER=x-forwarded-for`.
- Set `TRUSTED_PROXIES` to the addresses of that router, if the platform names them.
  With `127.0.0.1` every visitor gets the address of the router. Without the setting
  the server believes the header from everybody, which is safe only if nobody can reach
  the app past the router.
- Ask how long the platform waits after the stop signal, and keep `SHUTDOWN_DELAY_MS`
  plus `SHUTDOWN_TIMEOUT` below it.
