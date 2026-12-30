# Testing and simulation

[Overview](../README.md) | [Reference](../README.md#documentation)

`createTestServer` from `svelte-adapter-ws/testing` answers unmatched HTTP routes
with `404 File Not Found`. A GET includes an HTML body. Without an
admission limit, a plain GET to the WebSocket path uses the same answer.

For idle connection tests, set `idleTimeout` to 8 through 960 whole seconds
or 0 to disable it. The default is 120 seconds.

For a loopback listener, use `createTestServer({ host: '127.0.0.1' })`.
Omit `host` for the default listener. An empty string would leave the
advertised HTTP and WebSocket URLs without a host, so the server rejects it.

Omit `handler` or pass `{}` when you have no hooks. In JavaScript,
`handler: enabled && hooks` starts with a warning when disabled. Passing
`0`, `''` or an array also warns. Passing `null` rejects startup. The same
rules apply to the options themselves, as in `createTestServer(enabled && options)`.

When a WebSocket starts closing, `publishWire` and `publishWireBatch`
skip it during delivery even if its subscriptions are still visible.
A closing socket cannot receive a topic ID or start a new encoder. Keep
values JSON-compatible when a reader, relay or resume buffer may need
the [JSON form](./plugins.md#binary-delivery-and-egress).

If a cursor test calls `connect()`, close the connection during teardown.
Unmounting a cursor stops its view, but the shared connection can still
check for activity and reconnect during the next test. Close it before
restoring the browser globals or the clock.

Use an integer `port` from 0 to 65535. The default `0` lets the system choose
a free port. Other numbers are wrapped into that range with a warning. A
non-empty string or `null` rejects startup, so convert a port read from the
environment first, for example `Number(process.env.TEST_PORT)`.

If a [mounted path](./configuration.md#configuration) is invalid,
`createTestServer` reports the option, the reason and the type or length
of the value. Conflicts name both options. Check those options in your
configuration because the message omits the paths. The test server
listens on `wsPath` and only warns about invalid forwarded `path` or
`authPath` settings.

A bind failure names the requested endpoint and preserves the Node error in
`error.cause`. For an occupied port, check `error.cause.code === 'EADDRINUSE'`.

The server warns about unknown options and handler names, suggesting
corrections such as `upgradeAdmission.maxConcurrent` for
`upgradeAdmission.maxConcurent`. Set a hook to `null` or `false` to turn it
off. Any other value that is not a function starts the server with a warning,
except for `egressTenantOf`, where it rejects startup. When a getter or proxy
supplies `message`, the server reads it only when dispatching a client message.

You can forward production WebSocket settings for validation. The harness
checks `workers.compute` and runs in the current process. It also checks
`path` against the production routes. Both checks warn about a bad value
without stopping the server, because the harness does not use either setting.
Use `wsPath` to set the test endpoint.

Use `createTestServer<{ userId: string }>()` to type the data returned by
`upgrade` and read by `ws.getUserData()`. Connection hooks have a request ID.
The test server has no pressure sampler. Use `TEST_PLATFORM_CONTRACT`
when [validating its platform](./platform-contract.md).

The test server uses the same topic memberships and negotiated formats as
the production server when delivering `publishBatched()` events. This applies
to both local messages and messages forwarded by the simulator.

## Simulation fingerprints

Run `npm run sim:golden` from the repository to replay the committed
single-worker and three-worker seeds. The command also runs the cluster
seeds with duplicate and out-of-order deliveries on client and relay links.
Each run must converge and reproduce on replay. A separate recovery test
covers lost messages during a partition. For an intentional change, run
`npm run sim:golden -- --update` and review the two JSON files
under `test/dst-goldens`. The update replays every seed before writing either
file.

## Delivery queue simulation

`svelte-adapter-ws/sim` exposes the deterministic delivery queue model
through `createDeliveryQueueModel`. Use `runDeliveryConformanceTrace` to
replay portable traces and `exploreDeliveryConformance` to check seeded
histories against the model. A failed history can be reduced to a smaller
reproducible trace. `DELIVERY_CONFORMANCE_SCHEMA_VERSION`
identifies the trace format, and `sutFactory` lets a caller supply the
delivery implementation it wants to exercise. See the [delivery queue
conformance guide](./protocol-conformance.md) for the guarantees and test commands.

For resource growth checks, `LEAK_LANE_THRESHOLDS` defines the measurement
windows and limits. `judgeLeakLane` reports growth failures and measurement
health. `judgeLeakLaneSelfCheck` verifies that the detector flags a planted
leak.
