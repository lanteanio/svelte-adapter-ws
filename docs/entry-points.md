# Public entry points

[Overview](../README.md) | [Reference](../README.md#documentation)

Each package name links to the declarations in this release. The last column opens the shared guide in svelte-adapter-uws. Replace the package prefix in those examples with `svelte-adapter-ws` and check the local declaration before using features from a newer release. Use the [local configuration](./configuration.md) for transport options.

The default root export is the adapter. Build helpers marked `@internal` are outside the application API. The simulator is experimental.

| Import and declarations | Purpose | Environment | Runtime names | Shared guide |
|---|---|---|---|---|
| [`svelte-adapter-ws`](../src/index.d.ts) | SvelteKit adapter and build output | Node build | `default` | [Quick start](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#quick-start-http) |
| [`svelte-adapter-ws/upgrade-response`](../src/upgrade-response.d.ts) | WebSocket 101 response headers | Node runtime | `upgradeResponse` | [Custom 101 headers](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#custom-101-response-headers-svelte-adapter-uwsupgrade-response) |
| [`svelte-adapter-ws/connection`](../src/connection.d.ts) | Connection identity and the close contract | Node runtime | `LEAVE_CLOSE_CODE`, `REVOCATION_CLOSE_CODE`, `REVOCATION_REASONS`, `attribution`, `connectionSessionId`, `mayHoldAfterClose` | [Session resume](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#session-resume) |
| [`svelte-adapter-ws/subscriptions`](../src/subscriptions.d.ts) | Accounted topic membership for plugins | Node runtime | `getPrefixSubscribeGates`, `hasPrefixSubscribeGate`, `isSubscriptionSettled`, `markSideEffectHooks`, `observeSubscriptionRemovals`, `pendingSubscribe`, `registerPluginOwnedPrefix`, `registerPrefixSubscribeGate`, `releaseSubscription`, `trackedSubscribe`, `trackedUnsubscribe` | [Plugins](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#plugins) |
| [`svelte-adapter-ws/egress`](../src/egress.d.ts) | Publish-egress ledger and option validation for external buses | Node runtime | `EGRESS_DEFAULT_WINDOW_MS`, `assertEgressOptions`, `assertEgressTenantResolver`, `binaryFrameChargeBytes`, `createEgressAccount`, `envelopeWireBytes`, `normalizeEgressOptions` | [External bus egress](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/tenancy.md#external-bus-egress-configuration) |
| [`svelte-adapter-ws/platform-contract`](../src/platform-contract.d.ts) | [Validate production and test platforms](./platform-contract.md) | Universal | `PLATFORM_MEMBERS`, `PLATFORM_CONTRACT`, `TEST_PLATFORM_CONTRACT`, `definePlatformContract`, `assertPlatformContract`, `INVALID_PLATFORM_CONTRACT`, `PLATFORM_ACTIVATION_FAILED` | [Platform contract](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/platform-contract.md) |
| [`svelte-adapter-ws/client`](../src/client.d.ts) | Reactive connection and topic stores | Browser | `bindIngress`, `classifyCloseCode`, `connect`, `connectCore`, `count`, `crud`, `denials`, `failure`, `features`, `latest`, `lookup`, `nextReconnectDelay`, `on`, `onDerived`, `onRequest`, `once`, `overloads`, `ready`, `registerWireCodec`, `revoked`, `setTopicManaged`, `status` | [Client store API](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#client-store-api) |
| [`svelte-adapter-ws/client/core`](../src/client-core.d.ts) | Connection for sends and server requests | Browser | `connectCore` | [Smaller browser imports](#smaller-browser-imports) |
| [`svelte-adapter-ws/client/webtransport`](../src/client-webtransport.d.ts) | Reliable stream to a compatible endpoint (experimental) | Browser | `connectWebTransport` | [WebTransport](./client-webtransport.md) |
| [`svelte-adapter-ws/package.json`](../package.json) | Package metadata | Universal | `default` | [Public entry points](#public-entry-points) |
| [`svelte-adapter-ws/vite`](../src/vite.d.ts) | Development WebSocket and handler build plugin | Node build/dev | `default`, `uwsDev` | [Development parity](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#development-preview--production) |
| [`svelte-adapter-ws/testing`](../src/testing.d.ts) | In-process handler integration harness | Node test | `WS_ATTRIBUTION`, `WS_CAPS`, `WS_COALESCED`, `WS_PENDING_REQUESTS`, `WS_PLATFORM`, `WS_REQUEST_ID_KEY`, `WS_SESSION_ID`, `WS_STATS`, `WS_SUBSCRIPTIONS`, `collapseByCoalesceKey`, `completeEnvelope`, `createChaosState`, `createScopedTopic`, `createTestServer`, `esc`, `isValidWireTopic`, `resolveRequestId`, `wrapBatchEnvelope` | [Test harness](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#test-harness-for-websocket-handlers) |
| [`svelte-adapter-ws/sim`](../src/sim.d.ts) | Deterministic network and cluster simulator | Node test | `DEFAULT_SEED`, `DELIVERY_CONFORMANCE_SCHEMA_VERSION`, `FIXED_EPOCH`, `LEAK_LANE_THRESHOLDS`, `LeakError`, `assertNoResourceGrowth`, `buildSimGoldens`, `checkSimGoldens`, `churnScenario`, `createDeliveryQueueModel`, `createFaultEngine`, `createInMemoryApp`, `createInMemoryUwsHelpers`, `createResourceGrowthAuditor`, `createResourceTracker`, `createScheduler`, `createSeededRng`, `detectGrowth`, `exploreDeliveryConformance`, `judgeLeakLane`, `judgeLeakLaneSelfCheck`, `processResourceProbes`, `replaySim`, `resetProcessEpoch`, `resetRuntimeEnv`, `runDeliveryConformanceTrace`, `runSim`, `runSimMany`, `runSimSwarm`, `setRuntimeEnv`, `structuralResourceProbes` | [Simulation](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#deterministic-simulation) |
| [`svelte-adapter-ws/safe-url`](../src/safe-url.d.ts) | Outbound SSRF policy and address classification | Node runtime | `checkUrl`, `checkUrlResolved`, `classifyAddress`, `isAddressSafe`, `isSafeUrl` | [Outbound SSRF gate](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#outbound-ssrf-gate-svelte-adapter-uwssafe-url) |
| [`svelte-adapter-ws/observability`](../src/observability.d.ts) | Signal manifest, diagnostic formatter/parser, and schema validator | Universal | `DATA_CLASSES`, `DIAGNOSTIC_PREFIX`, `DIAGNOSTIC_SCHEMA_VERSION`, `NO_DATA_POLICIES`, `OBSERVABILITY_SCHEMA_VERSION`, `PRESSURE_REASON_CODES`, `SIGNALS`, `SIGNALS_BY_NAME`, `TELEMETRY_CONTRACT`, `TELEMETRY_LEVELS`, `aggregationFor`, `createMetricProfile`, `METRIC_SOURCE_GROUPS`, `NATIVE_METRIC_PROFILE`, `createDiagnostic`, `emitOperationalEvent`, `extractTraceContext`, `formatDiagnostic`, `injectTraceContext`, `normalizeTraceContext`, `parseDiagnostic`, `setOperationalEventSink`, `validateObservabilityContract` | [Package-attributed diagnostics](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#package-attributed-diagnostics) |
| [`svelte-adapter-ws/plugins/replay`](../src/plugins/replay/server.d.ts) | Server replay buffer | Node runtime | `authorizeReplay`, `createReplay`, `features` | [Replay](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#replay-ssr-gap) |
| [`svelte-adapter-ws/plugins/replay/client`](../src/plugins/replay/client.d.ts) | Browser replay client | Browser | `onReplay` | [Replay](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#replay-ssr-gap) |
| [`svelte-adapter-ws/plugins/presence`](../src/plugins/presence/server.d.ts) | Server presence registry | Node runtime | `PRESENCE_CAPABILITY`, `PRESENCE_SCHEMA_VERSION`, `createPresence`, `createPresenceWireCodec` | [Presence](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#presence) |
| [`svelte-adapter-ws/plugins/presence/client`](../src/plugins/presence/client.d.ts) | Reactive presence client | Browser | `presence`, `presenceUpdate` | [Presence](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#presence) |
| [`svelte-adapter-ws/plugins/channels`](../src/plugins/channels/server.d.ts) | Typed server topics | Node runtime | `createChannel` | [Typed channels](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#typed-channels) |
| [`svelte-adapter-ws/plugins/channels/client`](../src/plugins/channels/client.d.ts) | Typed client topics | Browser | `channel` | [Typed channels](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#typed-channels) |
| [`svelte-adapter-ws/plugins/throttle`](../src/plugins/throttle/server.d.ts) | Topic throttle and debounce | Node runtime | `debounce`, `throttle` | [Throttle and debounce](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#throttledebounce) |
| [`svelte-adapter-ws/plugins/ratelimit`](../src/plugins/ratelimit/server.d.ts) | Message rate limiting | Node runtime | `createRateLimit` | [Rate limiting](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#rate-limiting) |
| [`svelte-adapter-ws/plugins/cursor`](../src/plugins/cursor/server.d.ts) | Server cursor fan-out | Node runtime | `SubscribeDeniedError`, `WsClosedError`, `createCursor`, `createCursorWireCodec` | [Cursor](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#cursor-ephemeral-state) |
| [`svelte-adapter-ws/plugins/cursor/client`](../src/plugins/cursor/client.d.ts) | Reactive cursor client | Browser/worker | `cursor`, `move`, `reportViewport` | [Cursor](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#cursor-ephemeral-state) |
| [`svelte-adapter-ws/plugins/cursor/store`](../src/plugins/cursor/store.d.ts) | Cursor store and moves for DOM rendering | Browser | `cursor`, `move`, `reportViewport` | [Smaller browser imports](#smaller-browser-imports) |
| [`svelte-adapter-ws/plugins/middleware`](../src/plugins/middleware/server.d.ts) | Message middleware pipeline | Node runtime | `createMiddleware` | [Middleware](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#middleware) |
| [`svelte-adapter-ws/plugins/queue`](../src/plugins/queue/server.d.ts) | Per-key ordered work queue | Node runtime | `createQueue` | [Queue](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#queue-ordered-delivery) |
| [`svelte-adapter-ws/plugins/groups`](../src/plugins/groups/server.d.ts) | Server broadcast groups | Node runtime | `createGroup` | [Broadcast groups](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#broadcast-groups) |
| [`svelte-adapter-ws/plugins/groups/client`](../src/plugins/groups/client.d.ts) | Reactive group client | Browser | `group` | [Broadcast groups](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#broadcast-groups) |
| [`svelte-adapter-ws/plugins/lock`](../src/plugins/lock/server.d.ts) | Per-key critical sections | Node runtime | `createLock` | [Lock](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#lock-per-key-serialization) |
| [`svelte-adapter-ws/plugins/session`](../src/plugins/session/server.d.ts) | In-process session store | Node runtime | `createSession` | [Session](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#session-in-process-store-with-sliding-ttl) |
| [`svelte-adapter-ws/plugins/revocation`](../src/plugins/revocation/server.d.ts) | Local identity revocation | Node runtime | `createRevocation`, `features`, `RevocationError` | [Worker-local revocation](#worker-local-revocation) |
| [`svelte-adapter-ws/plugins/dedup`](../src/plugins/dedup/server.d.ts) | Idempotency window | Node runtime | `createDedup` | [Dedup](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#dedup-idempotency-window) |
| [`svelte-adapter-ws/plugins/crdt`](../src/plugins/crdt/server.d.ts) | CRDT wire codec and authority | Node runtime | `CRDT_CAPABILITY`, `CRDT_INGRESS_KIND`, `CRDT_INGRESS_SCHEMA_VERSION`, `CRDT_SCHEMA_VERSION`, `CRDT_TOPIC_PREFIX`, `connectionAcceptsCrdtBinary`, `createCrdtWireCodec`, `decodeCrdt`, `decodeCrdtIngressUpdate`, `encodeCrdt`, `encodeCrdtIngressUpdate`, `features`, `registerIngress` | [CRDT documents](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#crdt-documents-replicas-sync-persistence) |
| [`svelte-adapter-ws/plugins/crdt/client`](../src/plugins/crdt/client.d.ts) | Binary CRDT client sink | Browser | `CRDT_TOPIC_PREFIX`, `onCrdtFrame` | [CRDT client sink](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#crdt-binary-client-sink) |
| [`svelte-adapter-ws/plugins/crdt/replica`](../src/plugins/crdt/replica.d.ts) | Local CRDT replica primitives | Browser/Node | `CrdtAuthorityError`, `createCrdtAuthority`, `features`, `normalizeCrdtAccess` | [CRDT documents](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#crdt-documents-replicas-sync-persistence) |
| [`svelte-adapter-ws/plugins/crdt/channel`](../src/plugins/crdt/channel.d.ts) | Reactive CRDT channel | Browser | `createCrdtChannel` | [CRDT documents](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#crdt-documents-replicas-sync-persistence) |
| [`svelte-adapter-ws/plugins/smooth`](../src/plugins/smooth/server.d.ts) | Server prediction authority and codec | Node runtime | **Helpers** `SmoothDrainError`, `canEncodeSmooth`, `createCellWireCodec`, `createEntityIdRegistry`, `createSharedRandom`, `createSmoothAuthority`, `createSmoothWireCodec`, `decodeCell`, `decodeSmoothCommandBatch`, `encodeCell`, `features`, `registerIngress`, `smoothWireCodec`, `unwrapT16`<br>**Wire format** `CELL_CAPABILITY`, `CELL_SCHEMA_VERSION`, `CELL_TOPIC_PREFIX`, `MAX_BINARY_STATE_BYTES`, `SMOOTH_CAPABILITY`, `SMOOTH_COMMAND_CAPABILITY`, `SMOOTH_COMMAND_SCHEMA_VERSION`, `SMOOTH_SCHEMA_VERSION`, `SMOOTH_TOPIC_PREFIX`<br>**Acknowledgements** `ACK_FLAG_ID_DELTA`, `ACK_FLAG_T_DELTA`, `ACK_SUB_BINARY`, `ACK_SUB_DELTA`, `ACK_SUB_JSON`, `ACK_SUB_VALUE`, `ACK_SUB_XY`<br>**Updates** `BATCH_SUB_BINARY`, `BATCH_SUB_DELTA`, `BATCH_SUB_DELTA_SAME`, `BATCH_SUB_REMOVE`, `BATCH_SUB_STATE`, `BATCH_SUB_XY`<br>**Cells** `CELL_BATCH_MAX`, `CELL_ENTRY_BINARY`, `CELL_ENTRY_JSON`, `CELL_ENTRY_NUMERIC_ID`, `CELL_ENTRY_REMOVE`, `CELL_ENTRY_VALUE`, `CELL_ENTRY_XY`, `CELL_FLAG_FULL_T`, `CELL_FLAG_NUMERIC_ID`, `CELL_MAX_BINARY_BYTES`<br>**Opcodes** `OP_ACK`, `OP_CELL_BATCH`, `OP_CELL_BINARY`, `OP_CELL_REMOVE`, `OP_CELL_STATE`, `OP_CELL_VALUE`, `OP_CELL_XY`, `OP_REMOVE`, `OP_STATE`, `OP_STATE_BINARY`, `OP_STATE_DELTA`, `OP_STATE_DELTA_SAME`, `OP_UPDATE_BATCH`, `OP_XY` | [Smooth](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#smooth-prediction-and-reconciliation) |
| [`svelte-adapter-ws/plugins/smooth/client`](../src/plugins/smooth/client.d.ts) | Prediction and interpolation client | Browser | `SMOOTH_FRESHNESS`, `createSharedRandom`, `createSmoothChannel`, `unwrapT16` | [Smooth](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#smooth-prediction-and-reconciliation) |
| [`svelte-adapter-ws/plugins/smooth/random`](../src/plugins/smooth/random.d.ts) | Shared deterministic random stream | Browser/Node | `createSharedRandom` | [Shared random](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#deterministic-shared-random) |
| [`svelte-adapter-ws/plugins/webhooks`](../src/plugins/webhooks/server.d.ts) | SSRF-gated webhook delivery | Node runtime | `WebhookAdmissionDeniedError`, `WebhookCircuitOpenError`, `createRetryBudget`, `createWebhookAdmission`, `createWebhookBreaker`, `deliverWebhook`, `redactUrl`, `verifyWebhookSignature` | [Webhooks](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#verifying-a-received-webhook-svelte-adapter-uwspluginswebhooks) |

## Diagnostics

`parseDiagnostic` from `svelte-adapter-ws/observability` recognizes the shared
legacy prefix inventory in [docs/legacy-diagnostic-prefixes.v1.json](./legacy-diagnostic-prefixes.v1.json).
Named `[svelte-adapter-ws]`, `[adapter-ws]`, and
`[svelte-adapter-ws/<component>]` lines identify this adapter. Bare `[ws]`,
`[tls]`, `[primary]`, `[pressure]`, `[worker N]`, and `[group <name>]` lines
identify `svelte-adapter-uws` under that shared compatibility grammar,
regardless of which adapter parses them. Canonical diagnostic records carry
an explicit `source` and do not depend on legacy prefix attribution.

### Smaller browser imports

Use `connectCore` from `svelte-adapter-ws/client/core` for sends and server
requests. A later `connect()` from `svelte-adapter-ws/client` attaches topic
support to the same connection. For DOM rendering, import `cursor`, `move` and
`reportViewport` from `svelte-adapter-ws/plugins/cursor/store` to leave the canvas
and worker code out of the bundle.

### Worker-local revocation

Create one registry per worker with `createRevocation({ key: data => data.accountId })`
from `svelte-adapter-ws/plugins/revocation`. Select the key from authenticated
upgrade data. Call `registry.hooks.open(ws)` first and stop setup if it returns
false. Call `registry.hooks.close(ws, ctx)` after presence cleanup.
`registry.revoke(accountId)` closes matching local peers with code 4403 and
refuses late opens for 60 seconds by default. Broadcast the decision to every
worker for cluster-wide revocation.

### Metric profiles

`createMetricProfile` from `svelte-adapter-ws/observability` selects measured
sources from `METRIC_SOURCE_GROUPS`. Specify drop coverage when including
`drops`. `NATIVE_METRIC_PROFILE` describes the complete native inventory.
A profile describes the reporting contract and does not enable new samplers.
