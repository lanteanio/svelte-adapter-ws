import { responseConnectionHeaders, responseContentLength, isResponseHopHeader, responseHeaderBytes } from '../utils/response-headers.js';
import { isSet } from 'node:util/types';
// The realtime engine: WebSocket upgrade admission, connection lifecycle,
// the JSON control-frame demux, and the authenticate preflight endpoint.
// Semantics mirror the family's native tier; the transport is the `ws`
// library over the node HTTP server.

// Substituted by the adapter's build step; free identifiers until then.
/* global WS_OPTIONS */
/* global WS_PATH */
/* global WS_AUTH_PATH */
/* global ENV_PREFIX */
import { WebSocket, WebSocketServer } from './ws-transport.js';
import { normalizeDeflateOffer, releaseIdleCompression } from './ws-deflate.js';
import { closeDrainOptions, dropPeerCloseHold, endBehindCloseFrame, holdPeerClose, releasePeerClose, DEFAULT_CLOSE_DRAIN_TIMEOUT_MS, normalizePeerClose, onPeerClose } from './ws-close.js';
import { markShortHttpStatus, releaseHttpReadIfFull } from './read-turn.js';
import { prepareUpgradeRefusal, forgetUpgradeRefusal, finishUpgradeRefusal, watchPendingUpgrade } from './upgrade-refusal.js';
import {
	WS_CAPS, WS_LEASE, WS_PENDING_REQUESTS, WS_PENDING_RESUMES, WS_PLATFORM,
	WS_PUBLISH_GRANT, WS_SESSION_ID, WS_ANNOUNCED_SHARED_IDS, WS_TOPIC_IDS, WS_SHARED_COHORTS, WS_STATS, WS_SUBSCRIPTIONS,
	beginPendingSubscribe, pendingSubscribeTotal, settlePendingSubscribe,
	settleHeldSubscribe, membershipUnconfirmed, heldLandingWouldAck, heldSubscribeIsAuthorized, settleDeniedSubscribe, landPendingSubscribe, unwindRevokedMembership,
	tombstonePendingSubscribe, isPendingSubscribeCancelled,
	releaseDerivedSubscriptions, hasAnyPrefixSubscribeGate, runPrefixSubscribeGate, isSubscriptionSettled,
	declareConnectionSlots, copyUpgradeUserData, joinedByServer, leaveAsPage, runningServerGrants, WS_UPGRADE_GRANTS, WS_UPGRADE_STARTED
} from '../utils/ws-symbols.js';
import { MAX_PENDING_RESUMES_PER_CONNECTION, MAX_PENDING_SUBSCRIBES_PER_CONNECTION, MAX_SUBSCRIPTIONS_PER_CONNECTION } from '../utils/caps.js';
import { LEAVE_CLOSE_CODE } from '../utils/close-contract.js';
import { LIVENESS_CAP, LIVENESS_FRAME, isLivenessProbe, livenessReply, clockReply } from './liveness.js';
import { deliveryAuthorization, skippedEvents } from './delivery-authorization.js';
import { markSocketClosed, markSocketOpen, openUserData } from '../utils/socket-receiver.js';
import { runSubscribeBatchHook } from '../utils/subscribe-hook-runner.js';
import { flushWireRetirements, sendWireRetirement } from '../utils/wire-retirement.js';
import {
	carriesPreParsedEnvelope, deniesWireSystemTopicSubscribe, deniesWireSubscribePreHook,
	deniesWireSubscribeLanding, readSubscribeHooks, wantsRecover, recoverIsRevoked,
	deniesRefLessRecover, deniesRefLessRecoverBatch, recoverRequiresRefFrame,
	exceedsSubscriptionCap, exceedsPendingSubscribeCap, exceedsPendingResumeCap, wireSubscribeArmed
} from '../utils/subscribe-policy.js';
import { isValidWireTopic } from '../utils/topic.js';
import { assert, fatal, wireAssertionMetrics } from '../utils/assertions.js';
import { beginMetricRegistration, containMetricInstrument, createPreAttachCounter, mirrorRegistry, registerAdmissionMetrics, isBuiltInMetricsRegistry, replayBuiltInAdapterMetrics, withAdapterMetricsRegistration } from '../utils/metrics.js';
import { metricsRegistry } from '../metrics-bridge.js';
import {
	createTransportMetricHooks, HTTP_DURATION_BUCKETS, UPGRADE_DURATION_BUCKETS,
	WS_CONNECTION_DURATION_BUCKETS, WS_MESSAGE_DURATION_BUCKETS
} from '../transport-metrics.js';
import { emitPressureMetricTelemetry, probeOsPressureSources } from '../utils/os-pressure.js';
import { countOpenFds, readFdLimits } from '../utils/fd-limit.js';
import { PRESSURE_REASON_CODES } from '../observability-manifest.js';
import { parentPort, threadId, workerData } from 'node:worker_threads';
import { isOriginAllowed, isAuthOriginAccepted, canonicalizeAllowedOrigins, describeUnsafeSameOriginConfig } from '../utils/origin.js';
import { createAttributionFailureReporter, installAttribution } from '../utils/attribution.js';
import { reportEmptyUpgradeAnswer, reportResumeHookError, reportSubscribeHookError } from '../utils/hook-failure-diagnostic.js';
import { reportRecoverHookError } from '../utils/recover-hook-diagnostic.js';
import { isUpgradeResponse, snapshotUpgradeHeaders, warnSetCookieOnUpgradeOnce } from '../utils/upgrade-headers.js';
import { upgradeRefusalResponse, readUpgradeRefusal, writeUpgradeRefusal, discardUpgradeRefusal } from './upgrade-refusal.js';
import { collectRequestHeaders, createRequest, isFramingHeader } from '../utils/request-headers.js';
import { createSlidingWindowLimiter, MAX_RATE_KEY_LEN } from '../utils/rate-limiter.js';
import { addressScope } from '../utils/address.js';
import { activeTraceContext, recordTraceException, traceHttp, traceOperation, tracingEnabled } from '../tracing.js';
import { incomingTraceContext } from './trace-parent.js';
import { resolveRequestId } from '../utils/request-id.js';
import {
	containMessageWorkFailure, createMessageAdmission, runAdmittedMessageHook, runAdmittedMessageWork
} from '../utils/message-admission.js';
import { createLoopHold, LOOP_HOLD_CLOSE_REASON, LOOP_HOLD_MS, PING_BYTES } from '../utils/loop-hold.js';
import { CONTROL_FLOOD_CLOSE_CODE } from '../utils/byte-budget.js';
import {
	createUpgradeAdmission, negotiateRejection, isCursorLaneUpgrade, hasWaitingRoom, resolveWaitingRoom,
	createWaitingRoomRequest, sendWaitingRoomPage, buildAccessibleCapacityRefusalPage,
	jitterRetryAfter, REFUSAL_RETRY_AFTER_SECONDS, SHUTDOWN_REFUSAL, createPollCounter
} from '../utils/upgrade-admission.js';
import { createPosture, recordAdmissionRefusal } from '../utils/pressure.js';
import { startPostureExport } from '../utils/posture-export.js';
import { hasMultipleWorkers } from './cluster-sequence-policy.js';
import { createConsistencyAuditor } from '../auditor.js';
import { buildConnectionAuditSnapshot } from '../audit-snapshot.js';
import { createResourceGrowthAuditor, structuralResourceProbes } from '../leak-probes.js';
import { waitingRoomRenderer } from '../waiting-room-renderer-bridge.js';
import { loadHtmlParser } from '../utils/html-parser.js';
import { parseCookies, createCookies } from '../cookies.js';
import {
	leaseGrantFrame, leaseReportedSaturation,
	controlFrameTooLargeFrame, isControlFramePrefix, WIRE_CLOCK_SYNC_TAG
} from '../wire.js';
import { now, monotonicNow, processMonotonicNow, randomFloat, randomUuid, wallEpoch, setTimer, clearTimer, setIntervalTimer, setImmediateTimer } from '../runtime.js';
import { createDeadlineQueue, createFixedDelayQueue } from '../utils/timing-wheel.js';
import { emitOperationalEvent, diagnosticError, formatDiagnostic } from '../diagnostic.js';
import { createRefusedUpgradeReport } from '../utils/refused-upgrades.js';
import { privateValueMetadata } from '../utils/observability-privacy.js';
import { ADAPTER_ERROR_IDS, REQUEST_CLOSED_DETAIL, adapterConsoleLine, adapterErrorDefinition, adapterErrorMessage } from '../error-registry.js';
import { wsModule } from '../ws-handler-bridge.js';
import { noticeOpenSubscribe, noticeUngrantedSubscribe } from '../utils/open-subscribe-notice.js';
import {
	capCounts, counters, decodeCache, divergenceDiagnostics, GAP_CONFIRM_MS,
	lastPublishWarnAt, maxSeenSeq, originStreams, pressureSnapshot, sharedTopics, staticCache, streamTracking,
	subscribeAuth, takeConfirmedGaps, topicPublishStats, wsConnections, wsWrappers
} from './state.js';
import { isClosePending } from '../utils/close-frame.js';
import { joinSharedCohort, joinSharedCohortsBatch, leaveSharedCohort, pruneSharedTopic, releaseSharedJsonCohorts } from './cohort.js';
import { DECODE_CACHE_MAX } from './static-assets.js';
import { envelopePrefixCacheSize, trimEnvelopePrefixCache } from './envelope-cache.js';
import { releaseSharedWireId } from './shared-wire-id.js';
import { signalRelayGaps, signalRelayStreamReset } from './platform.js';
import { seqBound } from './seq-bound.js';
import { computeStateHash, partitionActiveTopics } from '../invariants.js';
import { DIVERGENCE_TOPIC_LIMIT, summarizeTopicSequences } from '../divergence-diagnostics.js';
import { detachWireStates } from './wire-state.js';
import { grantSizeFor, normalizePressureThresholds, setOsPressureSources, startPressureSampler } from './pressure.js';
import { configureEgress } from './egress-budget.js';
import { WIRE_ID_BATCH_CAP, evictUnsubscribedTopicWireIds, HELLO_OK_CAP, helloOkFrame, WIRE_NO_SEQ_CAP } from '../wire.js';
import { WIRE_REVISION, incompatibleHello } from '../utils/wire-revision.js';
import { filterHelloCaps, allowHelloFrame } from '../utils/hello-caps.js';
import { getWireCodec } from './codec-registry.js';
import { recordBackpressureDrop } from '../utils/backpressure.js';
import { accountClosedLogicalSubscriptions, addWireSubscription, isSettledSubscriptionRegistry, setSubscriptionAccountingHook } from '../utils/ws-symbols.js';
import { dispatchIngressFrame, bindIngress, ingressOkFrame, ingressBoundFrame, ingressRefusedFrame, WIRE_INGRESS_CAP } from './ingress.js';
import { registerGameIngress, gameLaneClusterSafe, relayClientGame } from './game-ingress.js';
import { WS_CURSOR_MOVE_DISPATCH, dispatchCursorMoveToMessageHook, registerCursorMoveIngress } from './cursor-ingress.js';
import { markSocketClosing, registerSocket, unregisterSocket } from './topic-registry.js';
import { wrapWebSocket, beginBurst, endBurst } from './ws-facade.js';
import { LogicalSubscriptionSet, guardSocketTopics, receivedTopics, subscribeRecorded } from '../utils/subscription-topics.js';
import { platform, resolveSharedTopicOnSubscribe, flushCoalescedFor, hasUserSubscribeHook, sendSubscribed, sendSubscribeDenied as sendDenied, runSubscribeHook, runUserSubscribeGate, ALLOW_NON_ASCII_TOPICS } from './platform.js';
import { beginResumeCapture, discardResumeCapture, flushResumeTopic, coveredSeqFor } from './resume-buffer.js';
import { bumpIn, createConnStats, setStatsEnabled } from './conn-stats.js';
import { sendControl, CONTROL_DELIVERED, CONTROL_GONE, CONTROL_REFUSED } from './control-egress.js';
import { resumedFrame, authorizeResumeTopics, replayDeniedFrame, replayTruncatedFrame, takeDeferredRecover, takeDeferredRecovers, returnDeferredRecover } from '../utils/resume-authorization.js';
import { wsDebug, origin as pinnedOrigin, get_origin, isTrustedProxyPeer, host_header, protocol_header, port_header, address_header, bodyLimitFor, is_tls, resolveClientIp, resolveTransportAddress, armCloseHookAccounting } from './config.js';
import { isPayloadTooLargeError, upgradeTurn, endOpenTurns, missesHost, send400, send413, send500, endText, bodylessLength, statusAllowsBody, stageHeaders, settleEscapedRequest, assertResponseStatus, takesWebSocketRoute, scanRawFraming } from './http-helpers.js';
import { webSocketHandshakeRefusal, isWebSocketUpgradeAttempt, readRawHandshake, WEBSOCKET_VERSION } from '../utils/ws-handshake.js';
import { invalidRequestTarget } from '../utils/request-target.js';
import { discardResponseBody, readResponseBytes } from './response-body.js';
import { openRequestSignal, closeRequestSignal, lifecycleState, refusesUpgrades, runInitHook } from './lifecycle.js';
import { discardRefusedBody, readBody } from './ssr.js';
import { runUnsubscribeHook } from '../utils/unsubscribe-hook.js';
import { knownWsExports, createOpenContext, getMountedMessageHook, runOpenHook, runDrainHook, runCloseHook } from '../utils/hook-boundary.js';

const OPEN = 1;
deliveryAuthorization.setIdleHandler((ws) => {
	const userData = openUserData(ws);
	if (userData) sendOwed(ws, userData);
});

// A bare alias, deliberately. This module is imported only from inside the
// `if (WS_ENABLED)` branch, and the build sets WS_ENABLED from the same
// truthiness that decides whether WS_OPTIONS is an object, so the `|| {}` that
// used to sit here could never fire. It was not harmless: the option-contract
// scan follows aliases of WS_OPTIONS through bare identifiers only, so a
// logical expression here made every option this module reads invisible to the
// check that exists to catch an option declared and never read.
const wsOptions = WS_OPTIONS;
const MAX_PAYLOAD_LENGTH = wsOptions.maxPayloadLength ?? 1024 * 1024;
const MAX_BACKPRESSURE = wsOptions.maxBackpressure ?? 1024 * 1024;
const CLOSE_ON_BACKPRESSURE_LIMIT = wsOptions.closeOnBackpressureLimit === true;
const CLOSE_DRAIN_TIMEOUT_MS = wsOptions.closeDrainTimeoutMs ?? DEFAULT_CLOSE_DRAIN_TIMEOUT_MS;
const IDLE_TIMEOUT_MS = (wsOptions.idleTimeout ?? 120) * 1000;
const IDLE_MIDPOINT_MS = IDLE_TIMEOUT_MS / 2;
// Most checks are half an idle interval apart. A pong can shift the next
// midpoint by just one round trip, so keep those shorter waits exact.
const idleChecks = createFixedDelayQueue(Math.ceil(IDLE_MIDPOINT_MS), (_socket, check) => check(), { unref: true });
const shiftedChecks = createDeadlineQueue((_socket, check) => check(), { unref: true });
const SEND_PINGS = wsOptions.sendPingsAutomatically !== false;
const COMPRESSION = wsOptions.compression ?? false;
const ALLOWED_ORIGINS = canonicalizeAllowedOrigins(wsOptions.allowedOrigins ?? 'same-origin');
const UPGRADE_TIMEOUT_S = wsOptions.upgradeTimeout ?? 10;
const AUTH_PATH_REQUIRE_ORIGIN = wsOptions.authPathRequireOrigin !== false;
const ALLOW_SYSTEM_TOPIC_SUBSCRIBE = wsOptions.allowSystemTopicSubscribe === true;

// Wire-subscribe authorization arming, seeded from the build. subscribeAuth
// lives in state.js so platform.authorizeWireSubscribe can arm it at runtime.
subscribeAuth.enabled = wsOptions.authorizeWireSubscribe === true || wsOptions.authorizeWireSubscribe === 'strict';
subscribeAuth.strict = wsOptions.authorizeWireSubscribe === 'strict';

// Refuse to start when the same-origin policy has no fronting trust to pin
// against: the check would compare two attacker-controlled headers and pass
// for any non-browser client.
const _unsafeOriginErr = describeUnsafeSameOriginConfig({
	allowedOrigins: ALLOWED_ORIGINS,
	hasOriginEnv: !!pinnedOrigin,
	hasHostHeader: !!host_header,
	isTls: is_tls,
	hasUpgradeHook: !!wsModule.upgrade,
	envPrefix: ENV_PREFIX,
	optOut: wsOptions.unsafeSameOriginWithoutHostPin === true
});
if (_unsafeOriginErr) throw new Error(_unsafeOriginErr);

// Warn about unrecognized handler exports - catches typos like "mesage".
for (const name of Object.keys(wsModule)) {
	if (!knownWsExports.has(name)) {
		console.warn(
			`[svelte-adapter-ws] Warning: WebSocket handler exports unknown "${name}". ` +
			`Did you mean one of: ${[...knownWsExports].join(', ')}?\n` +
			'  See: https://svti.me/ws-hooks'
		);
	}
}
armCloseHookAccounting(wsModule.close);
// The egress gate arms from the serialized option section; the tenant
// resolver comes from the handler module - the one carrier that reaches the
// runtime as a function. A defined non-function export refuses at startup
// rather than silently standing every tenant ceiling down.
configureEgress(wsOptions.egress, wsModule.egressTenantOf);

setStatsEnabled(!!wsModule.close);

// The client-relay binary twin: a `wire.ingress:1` connection can bind an id
// to kind `game:1` and publish game frames as `0x03`.
registerGameIngress();
// The cursor-move binary twin: a `wire.ingress:1` connection can bind an id
// to kind `cursor.move:1` and send plain `{ x, y }` moves as `0x03`, routed
// back through the application's `message` hook.
platform[WS_CURSOR_MOVE_DISPATCH] = (ws, msg, connPlatform) =>
	dispatchCursorMoveToMessageHook(getMountedMessageHook(ws), ws, msg, connPlatform);
registerCursorMoveIngress();

// The live logical-subscription counter the 1 Hz pressure sampler reads.
// The hook fires from the shared add/remove primitives, so every lane -
// platform, wire, plugin trackedSubscribe - lands on one counter.
// A second handler copy in one worker takes the shared sink from the first.
// Both keep their own counter and their own auditor, so the displaced one stops
// receiving deltas while the new one receives releases for memberships it never
// charged - the reported shapes being a total stuck under its summed
// bookkeeping, and a total driven negative by unmatched releases. Neither says
// why on its own, and the topology that causes it is invisible from either side.
//
// Reported, not asserted. A soft assertion throws under NODE_ENV=test, and
// loading two independently built runtimes into one test process is an ordinary
// thing for this suite to do - the condition is about a deployment carrying two
// copies, not about a harness that deliberately holds two.
// Every logical membership mutation (wire, platform, or tracked plugin lane)
// routes through add/removeLogicalSubscription. Keep the counter non-negative
// even if a pre-existing mismatch is encountered; the assertion makes that
// corruption visible while the clamp prevents it from poisoning pressure and
// every subsequent close.
function adjustTotalSubscriptions(delta, _topic, excessDelta = 0) {
	const next = counters.totalSubscriptions + delta;
	if (next < 0) {
		assert(false, 'subs.total-negative', { totalSubscriptions: next });
		counters.totalSubscriptions = 0;
	} else {
		counters.totalSubscriptions = next;
	}
	if (excessDelta !== 0) {
		const nextExcess = counters.excessSubscriptions + excessDelta;
		counters.excessSubscriptions = nextExcess < 0 ? 0 : nextExcess;
	}
}
if (setSubscriptionAccountingHook(adjustTotalSubscriptions)) {
	emitOperationalEvent({
		source: 'svelte-adapter-ws',
		component: 'runtime.subscription-accounting',
		event: 'runtime.subscription-accounting.sink-displaced',
		severity: 'warn',
		dataClass: 'operational',
		message: 'A second adapter runtime in this worker took over the subscription accounting sink. One subscription total is now frozen and the other is charged releases it never matched.',
		attributes: {}
	});
}

// - Per-worker consistency auditor -------------------------------------------
// A background check that runs the shared invariant predicates against a
// BOUNDED, structure-only snapshot of live connection state on a slow,
// seam-jittered, unref'd timer. It NEVER runs on the hot path: publish /
// send / subscribe / close pay nothing; the only cost is the bookkeeping they
// already do. Default on (5000ms); set `consistencyAuditIntervalMs: 0` to
// disable entirely (no timer scheduled, zero cost). A violation logs +
// increments the assertion counter (the soft tier); only a `subs.shape`
// corruption that PERSISTS across two consecutive audits of the same window
// escalates to the hard tier (a deferred worker restart), so a healthy or
// transient state is never killed.
const CONSISTENCY_AUDIT_INTERVAL_MS = wsOptions.consistencyAuditIntervalMs ?? 5000;
if (CONSISTENCY_AUDIT_INTERVAL_MS > 0) {
	// Build a bounded snapshot over the round-robin window the factory requests.
	// The builder iterates the connection Set ONCE with a skip-counter and only
	// allocates the window, so the cost is fixed per tick regardless of how many
	// connections the worker holds. `counters.totalSubscriptions` is read at call
	// time (not captured), so the cap accountant reflects the live value.
	const buildAuditSnapshot = ({ offset, limit }) => buildConnectionAuditSnapshot({
		connections: wsConnections,
		subscriptionsKey: WS_SUBSCRIPTIONS,
		sessionIdKey: WS_SESSION_ID,
		totalSubscriptions: counters.totalSubscriptions,
		offset,
		limit,
		isSettled: isSettledSubscriptionRegistry
	});
	// Soft by default; only `subs.shape` (a per-connection subscription slot
	// that is not a Set) escalates, and only when it persists across two audits.
	const auditor = createConsistencyAuditor({
		snapshot: buildAuditSnapshot,
		assert,
		fatal,
		hardCategories: ['subs.shape'],
		intervalMs: CONSISTENCY_AUDIT_INTERVAL_MS
	});
	counters.consistencyAuditor = auditor;
	auditor.start();
}

// - Cross-worker state-hash reporter (clustered mode only) ------------------
// On a slow, seam-jittered interval each worker folds its observed-seq map
// into one structure-only integer hash and reports it to the primary, which
// compares the live workers' hashes per primary-assigned epoch. Only the
// integer hashes and this thread id cross the boundary - no topic strings and
// no payloads. Gated on parentPort (there is nobody to disagree with in a
// single process) AND a positive interval (off by default), so an
// unconfigured deployment schedules no timer and pays nothing.
const STATE_HASH_INTERVAL_MS = wsOptions.stateHashIntervalMs ?? 0;
if (parentPort && STATE_HASH_INTERVAL_MS > 0) {
	// The same gate arms the relay-contiguity stamps, so the tracker only
	// runs where something will read what it tracks. Armed off, the relay
	// receive lanes pay one boolean test and allocate nothing.
	streamTracking.enabled = true;
	// Reporter-side activity tracking, diffed per tick against the previous
	// snapshot so the publish and relay hot paths pay nothing for the split.
	// The two mirrors hold the same topic strings by reference and are bounded
	// by maxSeenSeq's own cardinality: the partition prunes entries whose topic
	// has left the live map, so the registry cap is these mirrors' cap too.
	let reporterTick = 0;
	/** @type {Map<string, number>} */
	const reporterPrevSeqs = new Map();
	/** @type {Map<string, number>} */
	const reporterLastChanged = new Map();
	// The registry bound may forget a subscriber-free topic to stay inside its
	// ceiling, and a sibling that still holds it then reports a different hash.
	// That is only safe while the forgotten topic is QUIET - the quiet lane logs
	// a disagreement, the active lane can restart a worker over one - so the
	// reporter lends the bound its activity window and eviction never takes a
	// topic whose seq moved inside it. A single-process worker never installs
	// this: it has no sibling to disagree with.
	seqBound.useQuietProbe((topic) => {
		const changedAt = reporterLastChanged.get(topic);
		return changedAt !== undefined && reporterTick - changedAt > 1;
	});
	const reportStateHash = () => {
		reporterTick++;
		// The comparison is split: ACTIVE topics (seq moved within the last tick
		// window) carry the restart-authorized vote, because an active divergence
		// either self-heals on the next publish or is real; QUIET topics ride a
		// separate log-only hash, because a respawned worker legitimately holds
		// none of its siblings' quiet history and a maximum over a topic nobody
		// publishes can never re-converge.
		const { active, quiet } = partitionActiveTopics(maxSeenSeq, reporterPrevSeqs, reporterLastChanged, reporterTick);
		const hash = computeStateHash({ topicSeqs: active });
		const quietHash = computeStateHash({ topicSeqs: quiet });
		parentPort.postMessage({ type: 'state-hash', hash, quietHash, threadId, intervalMs: STATE_HASH_INTERVAL_MS });

		// A maximum only ever reveals a lost TAIL. A lost INTERIOR frame moves
		// no maximum - a worker that got [2,3] of a stream and one that got
		// [1,2,3] both report 3 - so it is caught by contiguity instead, and
		// REPORTED rather than voted on: this worker found the hole in a stream
		// that is dense by construction, so it already knows it lost the frames
		// and no comparison could tell it more. Each hole drains once, so this
		// is silent until something is actually lost.
		//
		// The event's identity comes from the registry entry rather than inline
		// literals, so the entry and the emission cannot drift apart.
		const RELAY_GAP = adapterErrorDefinition(ADAPTER_ERROR_IDS.RELAY_GAP);
		const confirmedGaps = takeConfirmedGaps(originStreams, processMonotonicNow(), GAP_CONFIRM_MS, signalRelayStreamReset);
		// The operator hears below; this is the affected CLIENTS hearing.
		const gapSignals = signalRelayGaps(confirmedGaps);
		for (const gap of confirmedGaps) {
			const signal = gapSignals.get(gap.topic);
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: RELAY_GAP.component,
				event: RELAY_GAP.event,
				severity: RELAY_GAP.severity,
				dataClass: 'pseudonymous',
				message: RELAY_GAP.problemPrefix,
				attributes: {
					count: gap.count,
					topic: privateValueMetadata(gap.topic, 'topic'),
					originWorker: gap.origin,
					fromOrdinal: gap.from,
					toOrdinal: gap.to,
					signalledClients: signal === undefined ? 0 : signal.signalled,
					closedClients: signal === undefined ? 0 : signal.closed
				}
			});
			mRelayGap?.inc({}, gap.count);
			parentPort.postMessage({ type: 'relay-gap', threadId, count: gap.count });
		}
	};
	// Spread the FIRST report by a per-worker jitter, drawn from the injectable
	// RNG so a seeded harness reproduces the phase, then report on a FIXED
	// period. A fixed period keeps every worker on one cadence, so the primary -
	// which sizes its epoch bucket to comfortably exceed the period - reliably
	// collects one report from each. Jittering the PERIOD would let workers
	// drift out of any shared bucket, and a real divergence could then go
	// undetected: a silent false negative in the one mechanism that exists to
	// catch silent divergence.
	const firstReportDelay = randomFloat() * STATE_HASH_INTERVAL_MS;
	const stateHashKickoff = setTimer(() => {
		reportStateHash();
		const stateHashTimer = setIntervalTimer(reportStateHash, STATE_HASH_INTERVAL_MS);
		if (stateHashTimer.unref) stateHashTimer.unref();
	}, firstReportDelay);
	if (stateHashKickoff.unref) stateHashKickoff.unref();

	// The primary cannot touch a registry counter across the thread boundary, so
	// on a detected divergence it posts a notice back and the worker raises its
	// own. A separate listener from the relay one above: they never overlap on a
	// message type, and Node allows many.
	parentPort.on('message', (msg) => {
		if (msg && msg.type === 'state-divergence') {
			mStateDivergence?.inc({ role: msg.role === 'minority' ? 'minority' : 'majority' });
			// The aggregate detector deliberately carries no topic names. Only
			// after it fires does the primary request this bounded, keyed
			// high-water snapshot. The shared random key lives in workerData and
			// never appears in a message, log, metric or admin response.
			if (
				typeof msg.diagnosticId === 'string' && msg.diagnosticId.length <= 128 &&
				workerData?.divergenceDiagnosticKey
			) {
				parentPort.postMessage({
					type: 'state-divergence-detail',
					diagnosticId: msg.diagnosticId,
					threadId,
					summary: summarizeTopicSequences(
						maxSeenSeq,
						workerData.divergenceDiagnosticKey,
						// Honor the primary's requested bound, capped by this worker's
						// own limit so a compromised primary message cannot inflate
						// the snapshot.
						Number.isInteger(msg.topicLimit) && msg.topicLimit > 0
							? Math.min(msg.topicLimit, DIVERGENCE_TOPIC_LIMIT)
							: DIVERGENCE_TOPIC_LIMIT
					)
				});
			}
		} else if (msg && msg.type === 'state-divergence-diagnostic') {
			divergenceDiagnostics.set(msg.diagnostic);
		}
	});
}

const messageAdmission = createMessageAdmission(wsOptions.messageAdmission);
const loopHold = createLoopHold();

/** @param {any} facade */
function refuseLoopHold(facade) {
	emitOperationalEvent({
		source: 'svelte-adapter-ws',
		component: 'runtime.websocket',
		event: 'ws.loop-held',
		severity: 'warn',
		dataClass: 'pseudonymous',
		message: 'A connection sent faster than its frames could be handled, kept everything else waiting and was closed.',
		attributes: { errorId: ADAPTER_ERROR_IDS.LOOP_HELD, requestId: facade.getUserData()[WS_PLATFORM]?.requestId ?? null, limitMs: LOOP_HOLD_MS }
	});
	facade.end(CONTROL_FLOOD_CLOSE_CODE, LOOP_HOLD_CLOSE_REASON);
}

/**
 * `ws` answers a ping by itself, but its cost counts like any frame's.
 * @this {import('ws').WebSocket}
 * @param {Buffer} payload
 */
function countTransportFrame(payload) {
	const facade = wsWrappers.get(this);
	if (facade !== undefined && loopHold.holds(facade, payload.length + PING_BYTES) && !isClosePending(facade)) refuseLoopHold(facade);
}

// Upgrade admission: the concurrent-handshake ceiling, the whole-lifetime
// connection bound, the reserved cursor sub-budget, and the bounded per-tick
// pacing queue. Every ceiling is off by default, so a zero-config build pays
// one comparison per upgrade and nothing else.
const admission = createUpgradeAdmission(wsOptions.upgradeAdmission);
const refusedUpgrades = createRefusedUpgradeReport(threadId);
const { tryAcquireAddress, firstMessage } = admission;
// An attribution resolver can freeze its input, even on a refusal. Keep
// ownership private so releasing capacity never needs to mutate user data.
const connectionPermits = admission.maxConnections > 0 || tryAcquireAddress !== null ? new WeakMap() : null;
const reportAttributionFailure = createAttributionFailureReporter();
const ADMISSION_PER_TICK_BUDGET = wsOptions.upgradeAdmission?.perTickBudget ?? 0;
// Whether any ceiling can reject. Read where the gate's bookkeeping would
// otherwise cost an unconfigured deployment something it can never use.
const ADMISSION_ARMED =
	admission.maxConcurrent > 0 || admission.maxConnections > 0 || ADMISSION_PER_TICK_BUDGET > 0;
// Address limits return 429 independently of the worker waiting room.
const WATCH_RESERVATIONS = ADMISSION_ARMED || tryAcquireAddress !== null;
// Content-negotiated rejection for over-capacity upgrades: resolved once (or
// null when off), and null keeps the bare 503. On by default whenever the gate
// can reject; the only escape is `waitingRoom: false`.
if (hasWaitingRoom(wsOptions.upgradeAdmission)) await loadHtmlParser();
const WAITING_ROOM = resolveWaitingRoom(wsOptions.upgradeAdmission, waitingRoomRenderer);
// The rolling poll counter behind the queue-depth estimate. Created only with
// a room to report to, so nothing is allocated for a server without one.
const pollCounter = WAITING_ROOM !== null ? createPollCounter(WAITING_ROOM.pollIntervalMs) : null;

// Bounded label vocabularies for the transport RED families. Frozen label
// objects are built once per cell so an emit on a hot path allocates nothing,
// and an unrecognized method folds into `other` rather than seating a series
// per verb a scanner invents.
const HTTP_METRIC_METHODS = ['get', 'post', 'put', 'patch', 'delete', 'options', 'head', 'other'];
/** @param {readonly string[]} left @param {string} leftKey @param {readonly string[]} outcomes */
function labelMatrix(left, leftKey, outcomes) {
	/** @type {Record<string, Record<string, Readonly<Record<string, string>>>>} */
	const matrix = {};
	for (const a of left) {
		/** @type {Record<string, Readonly<Record<string, string>>>} */
		const row = {};
		for (const b of outcomes) row[b] = Object.freeze({ [leftKey]: a, outcome: b });
		matrix[a] = Object.freeze(row);
	}
	return Object.freeze(matrix);
}
const HTTP_METRIC_LABELS = labelMatrix(HTTP_METRIC_METHODS, 'method',
	['ok', 'client_error', 'server_error', 'aborted']);
const WS_MESSAGE_METRIC_LABELS = labelMatrix(['text', 'binary'], 'kind', ['ok', 'error']);
const OUTCOME_ONLY_LABELS = Object.freeze(Object.fromEntries(
	['admitted', 'rejected', 'aborted', 'error', 'clean', 'abnormal']
		.map((outcome) => [outcome, Object.freeze({ outcome })])
));

/** @param {string} method @param {string} outcome */
function httpLabels(method, outcome) {
	const key = String(method || '').toLowerCase();
	return HTTP_METRIC_LABELS[HTTP_METRIC_METHODS.includes(key) ? key : 'other'][outcome];
}

/** @param {number} status */
function httpOutcome(status) {
	if (status >= 500) return 'server_error';
	if (status >= 400) return 'client_error';
	return 'ok';
}

// - Registry observability ---------------------------------------------------
// An application's registry can be bound at startup or through setMetrics().
// Without one the first access binds the built-in registry here too.
//
// Registrations go through a MIRRORING wrapper: every value the runtime writes
// is recorded under the adapter's own declared name, which is what
// `platform.metricsSnapshot()` merges across worker threads. `platform.metrics`
// still exposes the real registry, so an app's own scrape route is unaffected.
const RESOURCE_GROWTH_AUDIT_INTERVAL_MS = wsOptions.resourceGrowthAuditIntervalMs ?? 0;
// The waiting room's live depth, read by the sampling hook below. Null when no
// room is configured, which is also when the estimate has no meaning.
const queueDepthProbe = pollCounter === null ? null : () => pollCounter.depth(now());
let relaySpillPendingAgePeak = 0;
let fdSampleTick = 4;
let osPressureSources = null;

// Pre-attach buffers capture any boot-window upgrade decisions that land
// before `init({ platform })` calls `platform.setMetrics(registry)`, and
// replay them verbatim onto the real counters the moment it attaches.
const preAttachUpgradeAdmitted = createPreAttachCounter();
const preAttachUpgradeRejected = createPreAttachCounter();
const preAttachUpgradeDeferredRejected = createPreAttachCounter();
const preAttachUpgradeRateEvicted = createPreAttachCounter();

const initialMirroredMetrics = metricsRegistry != null ? mirrorRegistry(metricsRegistry) : null;
let mUpgradeAdmitted = initialMirroredMetrics == null ? preAttachUpgradeAdmitted : undefined;
let mUpgradeRejected = initialMirroredMetrics == null ? preAttachUpgradeRejected : undefined;
let mUpgradeDeferredRejected = initialMirroredMetrics == null ? preAttachUpgradeDeferredRejected : undefined;
let mUpgradeRateEvicted = initialMirroredMetrics == null ? preAttachUpgradeRateEvicted : undefined;
let mPostureTransitions;
let gConnectionHeadroom;
let hUpgradeDuration;
let mWsMessages;
let mMessageAdmissionRejected;
let hWsMessageDuration;
let hWsConnectionDuration;
let mStateDivergence;
let mRelayGap;
let mRelaySpillQuarantines;
let mRelaySpillDroppedBytes;
let gRelaySpillPendingAge;
let mRelayFrameOversized;
let mResourceGrowth;

/**
 * Atomically bind every adapter metric instrument onto `registry`. Every
 * factory call runs first; if any throws, all closure bindings and mirror
 * registrations roll back so pre-attach counts and runtime state remain
 * intact and retryable.
 * @param {any} registry
 * @param {any} [preMirrored]
 */
function bindMetricsRegistry(registry, preMirrored) {
	const prevActive = counters.activeMetricsRegistry;
	const replacingBuiltIn = prevActive != null && isBuiltInMetricsRegistry(prevActive) && prevActive !== registry;
	const prev = {
		mUpgradeAdmitted,
		mUpgradeRejected,
		mUpgradeDeferredRejected,
		mUpgradeRateEvicted,
		mPostureTransitions,
		gConnectionHeadroom,
		hUpgradeDuration,
		mWsMessages,
		mMessageAdmissionRejected,
		hWsMessageDuration,
		hWsConnectionDuration,
		mStateDivergence,
		mRelayGap,
		mRelaySpillQuarantines,
		mRelaySpillDroppedBytes,
		gRelaySpillPendingAge,
		mRelayFrameOversized,
		mResourceGrowth
	};
	const mirrorTx = preMirrored === undefined ? beginMetricRegistration(registry) : null;
	try {
		const METRICS = preMirrored !== undefined ? preMirrored : mirrorRegistry(registry, false);
		if (METRICS == null) {
			mirrorTx?.rollback();
			return;
		}
		mUpgradeAdmitted = containMetricInstrument(METRICS?.counter(
			'upgrade_admitted_total', 'WebSocket upgrades accepted'
		));
		mUpgradeRejected = containMetricInstrument(METRICS?.counter(
			'upgrade_rejected_total', 'WebSocket upgrades rejected before open', ['reason']
		));
		mUpgradeDeferredRejected = containMetricInstrument(METRICS?.counter(
			'upgrade_deferred_rejected_total',
			'Upgrade callbacks shed because the bounded deferral queue was full'
		));
		mUpgradeRateEvicted = containMetricInstrument(METRICS?.counter(
			'upgrade_rate_map_evicted_total', 'Rate-limit entries evicted at the map cap', ['door']
		));
		mPostureTransitions = containMetricInstrument(METRICS?.counter(
			'protection_posture_transitions_total', 'Protection posture level changes', ['from', 'to']
		));
		const gPostureState = containMetricInstrument(METRICS?.gauge(
			'protection_posture_state', 'Current protection posture (0 normal, 1 elevated, 2 siege)'
		));
		const attachAdmissionMetrics = registerAdmissionMetrics(METRICS, admission);
		const gUpgradeDeferredDepth = containMetricInstrument(METRICS?.gauge(
			'upgrade_deferred_depth', 'Upgrade callbacks waiting in the bounded pacing queue'
		));
		const gUpgradeDeferredOldestAge = containMetricInstrument(METRICS?.gauge(
			'upgrade_deferred_oldest_age_seconds',
			'Age of the oldest callback in the bounded upgrade pacing queue'
		));
		gConnectionHeadroom = admission.maxConnections > 0
			? containMetricInstrument(METRICS?.gauge(
				'ws_connection_headroom',
				'Remaining reserved-or-live WebSocket connection permits'
			))
			: undefined;
		const gQueueDepth = containMetricInstrument(METRICS?.gauge(
			'waiting_room_queue_depth', 'Recent waiting-room poll requests, including repeated polls'
		));
		// Outbound-backpressure telemetry, sampled from the 1 Hz pressure snapshot.
		const gBackpressureMaxBytes = containMetricInstrument(METRICS?.gauge(
			'ws_backpressure_max_bytes', 'Worst per-connection outbound buffered bytes over the sampled set'
		));
		const gBackpressureConnections = containMetricInstrument(METRICS?.gauge(
			'ws_backpressure_connections', 'Sampled connections holding a backpressured outbound queue'
		));
		const mDroppedFrames = containMetricInstrument(METRICS?.counter(
			'ws_dropped_frames_total', 'Outbound WebSocket frames dropped under backpressure', []
		));
		const mDroppedBytes = containMetricInstrument(METRICS?.counter(
			'ws_dropped_bytes_total', 'Outbound WebSocket payload bytes dropped under backpressure', []
		));
		const gConnections = containMetricInstrument(METRICS?.gauge(
			'ws_connections', 'Live WebSocket connections'
		));
		const gSubscriptions = containMetricInstrument(METRICS?.gauge(
			'ws_subscriptions', 'Live topic subscriptions; divide by ws_connections for the subscriber ratio'
		));
		const mPublishes = containMetricInstrument(METRICS?.counter(
			'ws_publishes_total', 'Publish calls made, never per-recipient deliveries', []
		));
		const mHttpRequests = containMetricInstrument(METRICS?.counter(
			'http_requests_total', 'Completed HTTP requests by bounded method and outcome', ['method', 'outcome']
		));
		const hHttpDuration = containMetricInstrument(METRICS?.histogram?.(
			'http_request_duration_seconds', 'HTTP request completion duration in seconds', {
				labelNames: ['method', 'outcome'],
				buckets: [...HTTP_DURATION_BUCKETS]
			}
		));
		hUpgradeDuration = containMetricInstrument(METRICS?.histogram?.(
			'upgrade_duration_seconds', 'WebSocket upgrade decision duration in seconds', {
				labelNames: ['outcome'],
				buckets: [...UPGRADE_DURATION_BUCKETS]
			}
		));
		mWsMessages = containMetricInstrument(METRICS?.counter(
			'ws_messages_total', 'Completed inbound WebSocket messages by kind and outcome', ['kind', 'outcome']
		));
		mMessageAdmissionRejected = containMetricInstrument(METRICS?.counter(
			'ws_message_admission_rejected_total', 'Application WebSocket messages shed by established-message admission', ['reason', 'scope']
		));
		hWsMessageDuration = containMetricInstrument(METRICS?.histogram?.(
			'ws_message_duration_seconds', 'Inbound WebSocket message handling duration in seconds', {
				labelNames: ['kind', 'outcome'],
				buckets: [...WS_MESSAGE_DURATION_BUCKETS]
			}
		));
		hWsConnectionDuration = containMetricInstrument(METRICS?.histogram?.(
			'ws_connection_duration_seconds', 'WebSocket connection lifetime in seconds', {
				labelNames: ['outcome'],
				buckets: [...WS_CONNECTION_DURATION_BUCKETS]
			}
		));
		const mPublishOutcomes = containMetricInstrument(METRICS?.counter(
			'ws_publish_outcomes_total', 'Publish calls by aggregate delivery outcome', ['outcome']
		));
		const gPressureSaturation = containMetricInstrument(METRICS?.gauge(
			'pressure_saturation', 'Worker saturation, 0 healthy to 1 at the configured thresholds'
		));
		const gPressureReason = containMetricInstrument(METRICS?.gauge(
			'pressure_reason', 'Pressure reason as a severity-ordered code (0 none to 6 memory)'
		));
		const mPressureReasonTransitions = containMetricInstrument(METRICS?.counter(
			'pressure_reason_transitions_total', 'Pressure reason changes, including incidents and recoveries', ['from', 'to']
		));
		const gResidentBytes = containMetricInstrument(METRICS?.gauge(
			'resident_memory_bytes', 'Resident set size of the process'
		));
		const gHeapUsedRatio = containMetricInstrument(METRICS?.gauge(
			'heap_used_ratio', 'Used fraction of the nearest memory wall (heap vs the V8 limit, resident set vs the cgroup memory limit, worst-of)'
		));
		const gSampleTimestamp = containMetricInstrument(METRICS?.gauge(
			'pressure_sample_timestamp_seconds', 'Unix time of the most recent pressure sample; alert on its age'
		));
		// Kernel pressure readings: probed once at registration time so absent
		// sources stay absent while transient probe errors keep the gauge armed.
		const nextOsPressureSources = probeOsPressureSources();
		const gPsiCpuSome = nextOsPressureSources?.psi !== false
			? containMetricInstrument(METRICS?.gauge(
				'psi_cpu_some_avg10', 'Kernel pressure-stall CPU some avg10'
			))
			: undefined;
		const gPsiMemoryFull = nextOsPressureSources?.psi !== false
			? containMetricInstrument(METRICS?.gauge(
				'psi_memory_full_avg10', 'Kernel pressure-stall memory full avg10'
			))
			: undefined;
		const gPsiIoFull = nextOsPressureSources?.psi !== false
			? containMetricInstrument(METRICS?.gauge(
				'psi_io_full_avg10', 'Kernel pressure-stall IO full avg10'
			))
			: undefined;
		const gCpuThrottled = nextOsPressureSources?.cpuThrottle !== false
			? containMetricInstrument(METRICS?.gauge(
				'cpu_throttled_ratio', 'Fraction of the window the cgroup CPU quota held the process suspended'
			))
			: undefined;
		const FD_SOFT_LIMIT = readFdLimits()?.soft ?? null;
		const gOpenFds = countOpenFds() !== null
			? containMetricInstrument(METRICS?.gauge(
				'open_fds', 'File descriptors currently open by the process'
			))
			: undefined;
		const gFdSoftLimit = FD_SOFT_LIMIT !== null && Number.isFinite(FD_SOFT_LIMIT)
			? containMetricInstrument(METRICS?.gauge(
				'fd_soft_limit', 'Soft file-descriptor limit; new sockets fail with EMFILE at this count'
			))
			: undefined;
		mStateDivergence = containMetricInstrument(METRICS?.counter(
			'state_divergence_total', 'Cross-worker state hash divergence detections', ['role']
		));
		mRelayGap = containMetricInstrument(METRICS?.counter(
			'relay_gap_frames_total', 'Relayed frames proven lost to this worker', []
		));
		mRelaySpillQuarantines = containMetricInstrument(METRICS?.counter(
			'relay_spill_quarantines_total', 'Workers quarantined after a relay spill ceiling', ['reason']
		));
		mRelaySpillDroppedBytes = containMetricInstrument(METRICS?.counter(
			'relay_spill_dropped_bytes_total', 'Pending relay bytes discarded when a lagging worker was quarantined', []
		));
		gRelaySpillPendingAge = containMetricInstrument(METRICS?.gauge(
			'relay_spill_pending_age_seconds', 'Worst oldest-pending age observed at relay spill quarantine', []
		));
		const mRelayFrameRefused = containMetricInstrument(METRICS?.counter(
			'relay_frame_refused_total', 'Publishes refused by the sender-side relay frame ceiling or the fixed 65535-byte UTF-8 name limit; publish/batched lanes retain local delivery, coalesced performs none and refused values reach no sibling workers', ['lane']
		));
		const mEgressRefused = containMetricInstrument(METRICS?.counter(
			'egress_refused_total', 'Publishes refused by a local egress ceiling. No local delivery or worker relay. A Redis bus can still relay them', ['scope']
		));
		const mEgressEvicted = containMetricInstrument(METRICS?.counter(
			'egress_window_evicted_total', 'Live usage windows evicted at the ledger cap; each one stops enforcing its ceiling for the rest of its window', ['scope']
		));
		mRelayFrameOversized = containMetricInstrument(METRICS?.counter(
			'relay_frame_oversized_total', 'Relay frames refused at the reassembly ceiling; the sending worker relay stream was stopped', []
		));
		if (RESOURCE_GROWTH_AUDIT_INTERVAL_MS > 0 && (mResourceGrowth === undefined || replacingBuiltIn)) {
			mResourceGrowth = containMetricInstrument(METRICS?.counter(
				'framework_resource_growth_suspected_total',
				'Sustained resource-growth suspicions raised by the optional auditor',
				['resource']
			));
		}
		// Route the framework's own invariant violations (assert/fatal) into the
		// same registry, labelled by category and severity. Executed last so a
		// throwing registration leaves `boundCounter` untouched and rolls back.
		wireAssertionMetrics(METRICS);

		// Commit phase: every instrument registered cleanly. Replay pre-attach
		// boot-window counts, wire live hooks, sync OS pressure probes, and bind
		// HTTP/publish/sampler hooks.
		preAttachUpgradeAdmitted.flush(mUpgradeAdmitted);
		preAttachUpgradeRejected.flush(mUpgradeRejected);
		preAttachUpgradeDeferredRejected.flush(mUpgradeDeferredRejected);
		preAttachUpgradeRateEvicted.flush(mUpgradeRateEvicted);
		if (replacingBuiltIn) replayBuiltInAdapterMetrics(prevActive, METRICS, registry);
		attachAdmissionMetrics(replacingBuiltIn);
		if (gUpgradeDeferredDepth !== undefined || gUpgradeDeferredOldestAge !== undefined) {
			admission.setDeferredObserver((depth, oldestAgeMs) => {
				gUpgradeDeferredDepth?.set(depth);
				gUpgradeDeferredOldestAge?.set(oldestAgeMs / 1000);
			});
		}
		gConnectionHeadroom?.set(admission.connectionHeadroom);
		const transportMetricHooks = createTransportMetricHooks({ publishOutcomes: mPublishOutcomes }, monotonicNow);
		counters.publishOutcomeHook = transportMetricHooks?.publishOutcome ?? null;
		osPressureSources = nextOsPressureSources;
		setOsPressureSources(nextOsPressureSources);
		gFdSoftLimit?.set(FD_SOFT_LIMIT);
		counters.relayFrameRefusedHook = mRelayFrameRefused === undefined
			? null
			: (lane) => mRelayFrameRefused?.inc({ lane: lane === 'batched' || lane === 'coalesced' ? lane : 'publish' });
		counters.egressRefusedHook = mEgressRefused === undefined
			? null
			: (scope) => mEgressRefused?.inc({ scope: scope === 'tenant' ? 'tenant' : 'topic' });
		counters.egressEvictedHook = mEgressEvicted === undefined
			? null
			: (scope) => mEgressEvicted?.inc({ scope: scope === 'tenant' ? 'tenant' : 'topic' });
		counters.httpRequestHook = mHttpRequests === undefined && hHttpDuration === undefined
			? null
			: (method, status, aborted, seconds) => {
				const labels = httpLabels(method, aborted ? 'aborted' : httpOutcome(status));
				mHttpRequests?.inc(labels);
				hHttpDuration?.observe(labels, seconds);
			};
		if (mResourceGrowth !== prev.mResourceGrowth) {
			counters.resourceGrowthAuditor?.setMetrics(mResourceGrowth);
		}
		// Gauge sampling rides the existing 1 Hz pressure timer - no new timer.
		counters.metricsSampleHook = (telemetry) => {
			const lvl = postureLevel();
			gPostureState?.set(lvl === 'siege' ? 2 : lvl === 'elevated' ? 1 : 0);
			gUpgradeDeferredDepth?.set(admission.deferredDepth);
			gUpgradeDeferredOldestAge?.set(admission.deferredOldestAgeMs / 1000);
			gQueueDepth?.set(queueDepthProbe !== null ? queueDepthProbe() : 0);
			gBackpressureMaxBytes?.set(pressureSnapshot.maxBufferedBytes);
			gBackpressureConnections?.set(pressureSnapshot.backpressuredConnections);
			gRelaySpillPendingAge?.set(relaySpillPendingAgePeak);
			if (counters.lastDroppedFrames > 0) mDroppedFrames?.inc({}, counters.lastDroppedFrames);
			if (counters.lastDroppedBytes > 0) mDroppedBytes?.inc({}, counters.lastDroppedBytes);
			gConnections?.set(counters.lastConnections);
			gSubscriptions?.set(counters.totalSubscriptions);
			gPressureSaturation?.set(pressureSnapshot.value);
			gPressureReason?.set(PRESSURE_REASON_CODES[pressureSnapshot.reason] ?? 0);
			gResidentBytes?.set(counters.lastResidentBytes);
			gHeapUsedRatio?.setOptional(counters.lastMeasuredHeapUsedRatio, counters.memoryWallPermanent);
			if (counters.lastSampleWallMs > 0) gSampleTimestamp?.set(counters.lastSampleWallMs / 1000);
			if (counters.lastPublishCount > 0) mPublishes?.inc({}, counters.lastPublishCount);
			emitPressureMetricTelemetry(telemetry, {
				reasonTransitions: mPressureReasonTransitions,
				psiCpuSome: gPsiCpuSome,
				psiMemoryFull: gPsiMemoryFull,
				psiIoFull: gPsiIoFull,
				cpuThrottled: gCpuThrottled
			});
			if (gOpenFds !== undefined && ++fdSampleTick >= 5) {
				fdSampleTick = 0;
				gOpenFds.set(countOpenFds() ?? NaN);
			}
		};
		counters.activeMetricsRegistry = registry;
	} catch (err) {
		mUpgradeAdmitted = prev.mUpgradeAdmitted;
		mUpgradeRejected = prev.mUpgradeRejected;
		mUpgradeDeferredRejected = prev.mUpgradeDeferredRejected;
		mUpgradeRateEvicted = prev.mUpgradeRateEvicted;
		mPostureTransitions = prev.mPostureTransitions;
		gConnectionHeadroom = prev.gConnectionHeadroom;
		hUpgradeDuration = prev.hUpgradeDuration;
		mWsMessages = prev.mWsMessages;
		mMessageAdmissionRejected = prev.mMessageAdmissionRejected;
		hWsMessageDuration = prev.hWsMessageDuration;
		hWsConnectionDuration = prev.hWsConnectionDuration;
		mStateDivergence = prev.mStateDivergence;
		mRelayGap = prev.mRelayGap;
		mRelaySpillQuarantines = prev.mRelaySpillQuarantines;
		mRelaySpillDroppedBytes = prev.mRelaySpillDroppedBytes;
		gRelaySpillPendingAge = prev.gRelaySpillPendingAge;
		mRelayFrameOversized = prev.mRelayFrameOversized;
		mResourceGrowth = prev.mResourceGrowth;
		mirrorTx?.rollback();
		throw err;
	}
	mirrorTx?.commit();
}

if (initialMirroredMetrics != null) {
	withAdapterMetricsRegistration(metricsRegistry, () => bindMetricsRegistry(metricsRegistry, initialMirroredMetrics));
}
counters.setMetricsHandler = (registry) => withAdapterMetricsRegistration(registry, () => bindMetricsRegistry(registry));

if (parentPort) {
	parentPort.on('message', (msg) => {
		if (!msg) return;
		if (msg.type === 'relay-frame-oversized') {
			mRelayFrameOversized?.inc();
			return;
		}
		if (msg.type !== 'relay-spill-overflow') return;
		const reason = msg.reason === 'age' ? 'age' : 'bytes';
		const droppedBytes = Number.isFinite(msg.droppedBytes) ? Math.max(0, msg.droppedBytes) : 0;
		const pendingAgeMs = Number.isFinite(msg.pendingAgeMs) ? Math.max(0, msg.pendingAgeMs) : 0;
		mRelaySpillQuarantines?.inc({ reason });
		mRelaySpillDroppedBytes?.inc({}, droppedBytes);
		relaySpillPendingAgePeak = Math.max(relaySpillPendingAgePeak, pendingAgeMs / 1000);
		gRelaySpillPendingAge?.set(relaySpillPendingAgePeak);
	});
}

// - Optional resource-growth trend auditor -----------------------------------
if (RESOURCE_GROWTH_AUDIT_INTERVAL_MS > 0) {
	let growthWarned = false;
	const growthAuditor = createResourceGrowthAuditor({
		probes: structuralResourceProbes({
			wsConnections,
			topicPublishStats,
			lastPublishWarnAt,
			decodeCache,
			envelopePrefixCache: envelopePrefixCacheSize,
			staticCache
		}),
		intervalMs: RESOURCE_GROWTH_AUDIT_INTERVAL_MS,
		metrics: mResourceGrowth,
		onGrowth(report) {
			if (growthWarned) return;
			growthWarned = true;
			console.warn(adapterConsoleLine(ADAPTER_ERROR_IDS.RESOURCE_GROWTH,
				`'${report.name}' size trending upward (delta ${report.delta} over ${report.n} samples); investigate a close/unsubscribe/eviction path that stopped shedding.`));
		}
	});
	counters.resourceGrowthAuditor = growthAuditor;
	growthAuditor.start();
}

startPressureSampler(wsOptions.pressure, osPressureSources ?? undefined);

// Graduated protection posture over the 1 Hz pressure signal. Opt-in via the
// `protection` option; absent or `'normal'` leaves `counters.activePosture`
// null, so the reject path, the pressure snapshot and the poll response stay
// byte-identical to a deployment that never sets it. `'auto'` resolves the
// level from pressure; `'elevated'`/`'siege'` pin it for incident response.
// The posture is ticked from the pressure sampler (no new timer) but built
// here because it reads the module's admission gate.
const PROTECTION_MODE = wsOptions.protection || 'normal';

/** @returns {'normal' | 'elevated' | 'siege'} */
function postureLevel() {
	return counters.activePosture !== null ? counters.activePosture.level : 'normal';
}

counters.activePosture = (PROTECTION_MODE === 'normal')
	? null
	: createPosture({
		admission,
		// The LIVE thresholds this transport's sampler reads. Resolving them
		// any other way would let the posture judge a different set of numbers
		// than the sampler that drives it.
		getThresholds: () => normalizePressureThresholds(wsOptions.pressure),
		pin: PROTECTION_MODE === 'auto' ? undefined : PROTECTION_MODE,
		// One log line per level change - the operator's incident timeline.
		// Dwell-gated by the machine, so it can never flood. No client identity
		// on the line: rate and reason only.
		onTransition: (from, to) => {
			mPostureTransitions?.inc({ from, to });
			console.warn(adapterConsoleLine(
				ADAPTER_ERROR_IDS.POSTURE_TRANSITION,
				`${from} -> ${to} rejected/s=${counters.activePosture !== null ? counters.activePosture.rejectedPerSecond : 0} ` +
				`pressure=${counters.lastBasePressureReason}`
			));
			// Push the transition to export subscribers immediately - a defense
			// daemon reacting to a posture change must not wait out the rest of
			// the sample window.
			if (counters.postureExportHook !== null) counters.postureExportHook();
		}
	});

// Posture push-export (opt-in): a local stream socket where an external
// process (an edge-defense daemon, a watchdog) follows the live posture as
// newline-delimited JSON - pushed on connect, on every transition, and on
// every 1 Hz sample (the cadence doubles as a liveness signal). Local-only and
// payload-free: posture, reason, and kernel pressure numbers.
const POSTURE_EXPORT = wsOptions.postureExport;
if (POSTURE_EXPORT !== undefined && POSTURE_EXPORT !== false) {
	const exportPath = typeof POSTURE_EXPORT === 'string' ? POSTURE_EXPORT : POSTURE_EXPORT?.path;
	if (typeof exportPath !== 'string' || exportPath.length === 0) {
		throw new Error("websocket.postureExport must be a socket path string or { path } (or omitted)");
	}
	const postureLine = () => ({
		v: 1,
		posture: postureLevel(),
		reason: pressureSnapshot.reason,
		value: pressureSnapshot.value,
		psi: pressureSnapshot.psi ?? null,
		cpuThrottle: pressureSnapshot.cpuThrottle ?? null
	});
	if (parentPort && hasMultipleWorkers()) {
		// One path, N workers: whoever binds last owns it and everyone else
		// is listening on an orphaned inode, so a consumer would read one
		// bind-order-chosen thread's posture and believe it was the server's.
		// The primary binds instead (see runtime/posture-collector.js) and
		// this worker reports inward on the same two occasions it would have
		// pushed locally - every transition and every sample. The path travels
		// with the first report rather than through the environment, so the
		// option stays the only place it is configured.
		counters.postureExporter = null;
		counters.postureExportHook = () => {
			try {
				parentPort.postMessage({ type: 'posture', threadId, path: exportPath, line: postureLine() });
			} catch { /* the primary is gone; the cadence stopping IS the signal */ }
		};
		// One report before the first sample, so a consumer that connects
		// during boot is not answered with silence for up to a second.
		counters.postureExportHook();
	} else {
		const exporter = startPostureExport(exportPath, postureLine);
		counters.postureExporter = exporter;
		counters.postureExportHook = () => exporter.broadcast();
	}
} else {
	// Assigned on BOTH branches, so a re-run of this module replaces a stale
	// hook rather than leaving one pointed at a closed exporter.
	counters.postureExporter = null;
	counters.postureExportHook = null;
}

/**
 * Hand back the whole-lifetime connection permit a connection holds, once.
 * Every path that ends an accepted connection goes through here - a normal
 * close, an attribution refusal at open, a failure between the handshake and
 * full registration - or the live ceiling shrinks by one until restart.
 *
 * @param {import('ws').WebSocket} rawWs
 */
function releaseConnectionPermitFor(rawWs) {
	const permit = connectionPermits?.get(rawWs);
	if (!permit) return;
	connectionPermits.delete(rawWs);
	admission.releaseConnection(permit);
	gConnectionHeadroom?.set(admission.connectionHeadroom);
}

// Rate limiters for the two doors, sharing one implementation so a
// correction can never land on only one of them. Bounds match the family:
// 10k tracked identities, 16-entry eviction sample, 128-char keys.
const MAX_RATE_ENTRIES = 10000;
const RATE_MAP_EVICTION_SAMPLE = 16;
const upgradeRateLimiter = createSlidingWindowLimiter({
	maxPerWindow: wsOptions.upgradeRateLimit ?? 10,
	windowMs: (wsOptions.upgradeRateLimitWindow ?? 10) * 1000,
	maxEntries: MAX_RATE_ENTRIES,
	evictionSample: RATE_MAP_EVICTION_SAMPLE,
	maxKeyLen: MAX_RATE_KEY_LEN,
	// An eviction at the map cap stops rate-limiting whatever identity it
	// dropped, so it is reported per door rather than folded into one number.
	onEvict: () => mUpgradeRateEvicted?.inc({ door: 'upgrade' })
});
let warnedProxyCollapse = false;
const authPathRateLimiter = createSlidingWindowLimiter({
	maxPerWindow: wsOptions.authPathRateLimit ?? 30,
	windowMs: (wsOptions.authPathRateLimitWindow ?? 10) * 1000,
	maxEntries: MAX_RATE_ENTRIES,
	evictionSample: RATE_MAP_EVICTION_SAMPLE,
	maxKeyLen: MAX_RATE_KEY_LEN,
	onEvict: () => mUpgradeRateEvicted?.inc({ door: 'auth' })
});
// The periodic sweep keeps stale identities from pinning the maps.
const _rateSweepTimer = setIntervalTimer(() => {
	const t = now();
	upgradeRateLimiter.sweep(t);
	authPathRateLimiter.sweep(t);
	// At capacity, evict the oldest decoded paths and trim envelope pairs
	// in event bucket order. New envelope pairs wait for the next sweep.
	if (decodeCache.size >= DECODE_CACHE_MAX) {
		let i = 0;
		for (const k of decodeCache.keys()) {
			if (i++ >= DECODE_CACHE_MAX / 2) break;
			decodeCache.delete(k);
		}
	}
	trimEnvelopePrefixCache();
}, 60_000);
if (typeof _rateSweepTimer?.unref === 'function') _rateSweepTimer.unref();

export const wss = new WebSocketServer({
	noServer: true,
	maxPayload: MAX_PAYLOAD_LENGTH,
	...closeDrainOptions(WebSocket, CLOSE_DRAIN_TIMEOUT_MS),
	// No server window size: ws refuses every offer whose server_max_window_bits
	// is below a configured one, and the native tier accepts those offers.
	perMessageDeflate: COMPRESSION ? {
		serverNoContextTakeover: true,
		clientNoContextTakeover: true,
		threshold: 0,
		concurrencyLimit: 10
	} : false,
	// Echo the client's offered subprotocol: the native tier passes
	// Sec-WebSocket-Protocol through, and a client that offered one
	// hard-fails its handshake when the echo is missing.
	handleProtocols: (protocols) => {
		const first = protocols.values().next().value;
		return first === undefined ? false : first;
	}
});

// Custom 101 headers (the upgradeResponse contract): ws emits a 'headers'
// event before writing the handshake; a per-request map carries the app's
// validated headers into it. The server's own Date goes after them, as the
// native tier writes it, which is why an application may not supply one.
/** @type {WeakMap<import('node:http').IncomingMessage, Record<string, string>>} */
const upgradeExtraHeaders = new WeakMap();
wss.on('headers', (headers, req) => {
	const extra = upgradeExtraHeaders.get(req);
	if (extra) {
		for (const [name, value] of Object.entries(extra)) {
			// An array value (several Set-Cookie lines) writes one header LINE per
			// element - joining them would corrupt every cookie after the first.
			if (Array.isArray(value)) {
				for (const item of value) headers.push(`${name}: ${item}`);
			} else {
				headers.push(`${name}: ${value}`);
			}
		}
	}
	headers.push('Date: ' + new Date(wallEpoch()).toUTCString()); // determinism-allow: formats the injected wall clock
});

// Names that suggest a credential or personal data in the user data, which
// every server-side handler can read through ws.getUserData().
const SENSITIVE_KEY_PATTERNS = [
	'token', 'secret', 'password', 'key', 'session', 'credential',
	'email', 'phone', 'ssn', 'dob', 'iban', 'creditcard', 'cc', 'pin'
];
/** @type {Set<string>} names already warned about */
const warnedUserDataKeys = new Set();

/** Warn once for each such name. @param {object} userData */
function warnSensitiveUserData(userData) {
	for (const key of Object.keys(userData)) {
		if (warnedUserDataKeys.has(key)) continue;
		const lower = key.toLowerCase();
		if (!SENSITIVE_KEY_PATTERNS.some((s) => lower.includes(s))) continue;
		warnedUserDataKeys.add(key);
		console.warn(
			'[svelte-adapter-ws/runtime.websocket] userData key "' + key + '" may contain sensitive data. ' +
			'userData is accessible to all server-side handlers via ws.getUserData(). ' +
			'Store sensitive data outside userData and reference it by a non-sensitive ID.\n' +
			'  See: https://svti.me/userdata-sensitive'
		);
	}
}

/**
 * Record one REJECTED admission: the counter always, and a span when a tracing
 * provider is armed, so a trace shows why a socket never opened. Accepted
 * upgrades get their span around the upgrade itself.
 *
 * The counter lives here rather than beside each branch so the reason
 * vocabulary has exactly one emit point: a branch that reports a reason to a
 * trace and not to the registry is the shape that leaves an operator's
 * dashboard short of a rejection the trace can see.
 *
 * @param {Record<string, string> | null | undefined} headers the collected
 *   header set; `null` opens the span with no parent, and `undefined` reads
 *   the trace context off the request before header collection
 * @param {string} reason
 * @param {import('node:http').IncomingMessage | boolean} [peer] the request or the resolved peer trust decision
 */
function noteUpgradeRejection(headers, reason, peer) {
	mUpgradeRejected?.inc({ reason });
	if (!tracingEnabled) return;
	let parent = null;
	if (typeof peer === 'boolean') {
		parent = incomingTraceContext(headers, peer);
	} else if (peer) {
		parent = incomingTraceContext({
			traceparent: headerValue(peer, 'traceparent'),
			tracestate: headerValue(peer, 'tracestate')
		}, peer.socket);
	}
	traceOperation('adapter.websocket.admission', {
		kind: 'server',
		parent,
		attributes: {
			'network.protocol.name': 'websocket',
			'admission.outcome': 'rejected',
			'admission.reason': reason
		}
	}, () => undefined);
}

// WS_DEBUG upgrade outcomes: one line per upgrade, carrying the request id and
// the client address class only - never headers, cookies or userData. Callers
// test `wsDebug` first, so a server without it pays one branch per outcome.
// A refusal written before the headers are read names the class of the
// transport peer; from the origin check on, it is the class of the client
// address the proxy settings resolve. `addressSource` says which one it is.

/**
 * @param {'refused' | 'aborted' | 'admitted'} outcome
 * @param {string} message
 * @param {string | null} requestId
 * @param {string} clientIp
 * @param {'transport' | 'resolved'} addressSource
 * @param {Record<string, unknown>} facts
 */
function debugUpgrade(outcome, message, requestId, clientIp, addressSource, facts) {
	console.log(formatDiagnostic({
		source: 'svelte-adapter-ws',
		component: 'runtime.websocket-upgrade',
		event: 'runtime.websocket-upgrade.' + outcome,
		severity: 'debug',
		dataClass: 'pseudonymous',
		message,
		attributes: { requestId, address: addressScope(clientIp), addressSource, ...facts }
	}));
}

/**
 * @param {import('node:http').IncomingMessage} req
 * @param {number} status
 * @param {string} reason - the gate that refused it, as the rejection metric names it
 */
function debugUpgradeRefusedEarly(req, status, reason) {
	debugUpgrade('refused', 'A WebSocket upgrade was refused.',
		resolveRequestId(headerValue(req, 'x-request-id')) || null,
		req.socket?.remoteAddress ?? '', 'transport', { status, reason });
}

/**
 * @param {string | null} requestId
 * @param {string} clientIp - the address the proxy settings resolved
 * @param {number} status
 * @param {string} reason
 */
function debugUpgradeRefused(requestId, clientIp, status, reason) {
	debugUpgrade('refused', 'A WebSocket upgrade was refused.', requestId, clientIp, 'resolved', { status, reason });
}

/**
 * @param {string} requestId
 * @param {string} clientIp
 * @param {'hook' | 'deferred'} stage - what the upgrade was waiting on
 */
function debugUpgradeAborted(requestId, clientIp, stage) {
	debugUpgrade('aborted', 'The client went away before its WebSocket upgrade completed.', requestId, clientIp, 'resolved', { stage });
}

const STATUS_TEXT = {
	200: 'OK', 400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden', 404: 'Not Found',
	426: 'Upgrade Required', 429: 'Too Many Requests', 500: 'Internal Server Error',
	503: 'Service Unavailable', 504: 'Gateway Timeout'
};

// Upgrade-decision timing, keyed by the socket the decision is about. There is
// no response object to instrument on this transport: the upgrade either hands
// the socket to `ws` or writes a refusal onto the raw socket, so the clock is
// started when the path is known to be the WebSocket path and stamped at
// whichever of those two ends the attempt. Absent when no histogram is armed,
// which is what keeps an unconfigured deployment allocation-free here.
/** @type {WeakMap<import('node:stream').Duplex, { started: number }>} */
const upgradeTimings = new WeakMap();

/**
 * Stamp one upgrade decision, once. A socket with no entry either never
 * started a decision (a non-WebSocket path) or already settled.
 *
 * @param {import('node:stream').Duplex} socket
 * @param {'admitted' | 'rejected' | 'aborted' | 'error'} outcome
 */
function observeUpgradeOutcome(socket, outcome) {
	const timing = upgradeTimings.get(socket);
	if (timing === undefined) return;
	upgradeTimings.delete(socket);
	hUpgradeDuration?.observe(
		OUTCOME_ONLY_LABELS[outcome],
		Math.max(0, monotonicNow() - timing.started) / 1000
	);
}

/**
 * Answer an upgrade attempt with a plain HTTP response on the raw socket. The
 * upgrade listener owns the socket outright - there is no ServerResponse to
 * write through - so the status line and headers are composed here.
 *
 * `extraHeaders` is either one pre-rendered header line or a list of name /
 * value pairs; a pair list supplying its own content-type wins.
 *
 * @param {import('node:stream').Duplex} socket
 * @param {number} status
 * @param {string} text
 * @param {string | Array<[string, string]>} [extraHeaders]
 * @param {boolean} [closeConnection] The refusal of a well-formed handshake closes its
 *   connection, which would keep a descriptor.
 */
function refuseUpgrade(socket, status, text, extraHeaders, closeConnection = false) {
	// Every refusal on the WebSocket path writes through here, so this is the
	// one place the rejected leg of the upgrade timing has to be stamped.
	observeUpgradeOutcome(socket, 'rejected');
	const line = STATUS_TEXT[status] || 'Error';
	let head = `HTTP/1.1 ${status} ${line}\r\n`;
	if (closeConnection) head += 'Connection: close\r\n';
	let hasType = false;
	if (typeof extraHeaders === 'string') {
		head += extraHeaders + '\r\n';
	} else if (extraHeaders) {
		for (const [name, value] of extraHeaders) {
			if (name.toLowerCase() === 'content-type') hasType = true;
			head += `${name}: ${value}\r\n`;
		}
	}
	if (!hasType) head += 'Content-Type: text/plain\r\n';
	// Every native response carries the server's Date, a refusal included.
	head += 'Date: ' + new Date(wallEpoch()).toUTCString() + '\r\n'; // determinism-allow: formats the injected wall clock
	finishUpgradeRefusal(socket, head + `Content-Length: ${Buffer.byteLength(text)}\r\n\r\n` + text, closeConnection);
}

/**
 * The request shape the shared waiting-room helpers read, over a node request.
 * A localization renderer inspects method, url and headers through this; the
 * facade is what keeps that contract identical across the family's transports.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {string} pathname
 * @param {string} query - the query string without its leading '?'
 */
function waitingRoomRequestFacade(req, pathname, query) {
	return {
		getMethod: () => String(req.method || 'GET').toLowerCase(),
		getUrl: () => pathname,
		getQuery: () => query,
		/** @param {(name: string, value: string) => void} visitor */
		forEach: (visitor) => {
			const raw = req.rawHeaders;
			for (let i = 0; i < raw.length; i += 2) visitor(raw[i].toLowerCase(), raw[i + 1]);
		}
	};
}

/**
 * The `Retry-After` a refusal answers. The room's configured base where a room
 * exists, the shared default where none does - one number per condition, so a
 * client honouring the header never reads one lane as "retry immediately"
 * while the same full gate tells another lane to wait. The jitter band widens
 * as the posture rises, so a packed server thins its own retry rate; 0.5 is
 * the jitter helper's own default, which keeps `normal` exactly where it was.
 *
 * @returns {number}
 */
function refusalRetryAfter() {
	const lvl = postureLevel();
	const spread = lvl === 'siege' ? 1.5 : lvl === 'elevated' ? 1.0 : 0.5;
	return WAITING_ROOM !== null
		? WAITING_ROOM.jitteredRetryAfter(spread)
		: jitterRetryAfter(REFUSAL_RETRY_AFTER_SECONDS, spread);
}

/**
 * Read one header off a node request without the duplicate-policy walk. The
 * refusal paths read at most two headers and must not pay for a full
 * collection; node has already merged repeated lines here.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {string} name
 * @returns {string}
 */
function headerValue(req, name) {
	const value = req.headers[name];
	if (value === undefined) return '';
	return Array.isArray(value) ? value.join(', ') : value;
}

/**
 * The node 'upgrade' listener. Wire this on the HTTP server.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:stream').Duplex} socket
 * @param {Buffer} head
 */
export async function handleUpgrade(req, socket, head) {
	const startedAt = processMonotonicNow();
	// Own the socket's 'error' event for the whole admission window. Until
	// wss.handleUpgrade hands the socket to ws, nothing is listening: a client
	// that resets the TCP connection while the admission hook is parked makes
	// node emit 'error' on an ownerless emitter, and one unauthenticated RST
	// becomes an uncaught exception that takes the worker down. The listener
	// is detached the moment ws takes ownership and installs its own.
	const onSocketError = () => socket.destroy();
	socket.on('error', onSocketError);
	const updateRefusalHead = prepareUpgradeRefusal(socket, head, onSocketError);

	// A handshake pipelined behind other requests waits its turn in the
	// connection's line, as on the native tier, and goes ahead once every HTTP
	// answer before it is on the wire; the line closes the connection instead
	// if an answer ahead is still waiting at its turn.
	endOpenTurns();
	const turn = upgradeTurn(req, socket);
	if (turn !== null && !(await turn)) {
		socket.destroy();
		return;
	}
	// The native tier refuses a request without a Host as it reads the
	// headers, a handshake included; node's own check never reaches an
	// upgrade.
	if (missesHost(req)) {
		refuseUpgrade(socket, 400, 'Bad Request', undefined, true);
		return;
	}

	const url = req.url || '/';
	const q = url.indexOf('?');
	const pathname = q === -1 ? url : url.slice(0, q);
	const query = q === -1 ? '' : url.slice(q + 1);
	if (pathname !== WS_PATH) {
		// The server routes only the WebSocket path here, on every node, so
		// another path arrives only from code that emits 'upgrade' itself. A
		// target RFC 9112 does not allow - `/ws#x` misses the path as spelled -
		// gets the 400 every lane writes for it, as on the request edge.
		if (invalidRequestTarget(pathname, query)) refuseUpgrade(socket, 400, 'Bad Request');
		else refuseUpgrade(socket, 404, 'Not Found');
		return;
	}
	// The decision clock starts once the path is known to be the WebSocket path,
	// so a 404 on some other path never seats a series here.
	if (hUpgradeDuration !== undefined) upgradeTimings.set(socket, { started: monotonicNow() });

	// AHEAD of every capacity answer below: a
	// handshake whose Transfer-Encoding names anything but chunked says the
	// sender and a server in front may disagree about where the request even
	// ends, and it is refused under its own reason before any other door is
	// consulted. Check every framing field, including empty and repeated ones.
	if (scanRawFraming(req.rawHeaders) !== null) {
		noteUpgradeRejection(undefined, 'ambiguous_framing', req);
		if (wsDebug) debugUpgradeRefusedEarly(req, 400, 'ambiguous_framing');
		refuseUpgrade(socket, 400, 'Bad Request', undefined, true);
		return;
	}

	// The handshake itself, also ahead of every capacity answer: one no one
	// could complete is refused as what it is rather than answered, or counted,
	// as load. Read off the raw header lines, where a repeated one shows. The
	// handshake's target is part of it (RFC 6455 4.2.1), refused 400 as on
	// every route. The path was matched above as sent, so with the path
	// configured in visible ASCII a `#` in it is a 404 there, and what this
	// answers for is the query.
	const handshakeRefusal = invalidRequestTarget(pathname, query)
		? 400
		: webSocketHandshakeRefusal(readRawHandshake(req.rawHeaders));
	if (handshakeRefusal !== null) {
		noteUpgradeRejection(undefined, 'malformed_handshake', req);
		if (wsDebug) debugUpgradeRefusedEarly(req, handshakeRefusal, 'malformed_handshake');
		if (handshakeRefusal === 426) refuseUpgrade(socket, 426, 'Upgrade Required', [['Upgrade', 'websocket'], ['Connection', 'Upgrade'], ['Sec-WebSocket-Version', WEBSOCKET_VERSION]]);
		else refuseUpgrade(socket, 400, 'Bad Request');
		return;
	}

	// Cursor-only upgrade lane (the worker's second WebSocket). The requested
	// subprotocol routes the upgrade through the reserved cursor sub-budget
	// only when a lane is configured; an unconfigured deployment never reads
	// the header for lane purposes and never branches on the lane.
	const cursorLaneEnabled = admission.cursorMaxConcurrent > 0;
	const isCursor = cursorLaneEnabled && isCursorLaneUpgrade(headerValue(req, 'sec-websocket-protocol'));

	// A validated WebSocket handshake always receives a retry response.
	// Browser navigation is handled by the separate HTTP route. Every refused
	// lane uses the posture-widened Retry-After, room or no room.
	const serveUpgradeRefusal = (text = 'Server is at upgrade capacity, please retry') => {
		refuseUpgrade(socket, 503, text, [
			['retry-after', String(refusalRetryAfter())]
		], true);
	};

	// The app's shutdown hook is taking apart what a new connection would use.
	if (refusesUpgrades()) {
		noteUpgradeRejection(undefined, 'shutdown', req);
		refusedUpgrades.shutdown();
		if (wsDebug) debugUpgradeRefusedEarly(req, 503, 'shutdown');
		serveUpgradeRefusal(SHUTDOWN_REFUSAL);
		return;
	}

	// Siege refuses every NEW upgrade at static-serve cost, even while the gate
	// has free slots - no slot is acquired, so an existing connection is never
	// touched.
	if (postureLevel() === 'siege') {
		recordAdmissionRefusal(counters.activePosture, 'siege');
		noteUpgradeRejection(undefined, 'siege', req);
		refusedUpgrades.siege();
		if (wsDebug) debugUpgradeRefusedEarly(req, 503, 'siege');
		serveUpgradeRefusal();
		return;
	}

	// Pre-upgrade soft filter: the cap on concurrent upgrades being processed.
	// The cheapest possible rejection - no header walk, no address decode, no
	// origin check - so a connection storm is shed before it consumes
	// per-request CPU. A cursor-lane upgrade is admitted through its reserved
	// sub-budget so it can never starve main-WS admission; a saturated cursor
	// lane is real capacity pressure, so it counts as an over-capacity reject
	// too.
	const handshakeAcquired = isCursor ? admission.tryAcquireCursor() : admission.tryAcquire();
	if (!handshakeAcquired) {
		// Count the over-capacity reject (and only this one) so the posture's
		// rolling reject rate reflects true gate pressure.
		recordAdmissionRefusal(counters.activePosture, isCursor ? 'cursor_lane' : 'over_capacity');
		if (!isCursor) admission.noteCapacityRejection();
		noteUpgradeRejection(undefined, isCursor ? 'cursor_lane' : 'over_capacity', req);
		if (isCursor) refusedUpgrades.cursor_lane();
		else refusedUpgrades.over_capacity();
		if (wsDebug) debugUpgradeRefusedEarly(req, 503, isCursor ? 'cursor_lane' : 'over_capacity');
		serveUpgradeRefusal();
		return;
	}
	let inFlightReleased = false;
	/** @type {boolean | string} */
	let connectionPermitHeld = false;
	function releaseConnectionPermit() {
		if (!connectionPermitHeld) return;
		admission.releaseConnection(connectionPermitHeld);
		connectionPermitHeld = false;
		gConnectionHeadroom?.set(admission.connectionHeadroom);
	}
	function releaseInFlight() {
		if (!inFlightReleased) {
			inFlightReleased = true;
			if (isCursor) admission.releaseCursorInFlight();
			else admission.release();
		}
		releaseConnectionPermit();
		// Nothing is left for the abandoned-handshake listener to hand back;
		// drop it so an accepted connection does not retain the whole upgrade
		// closure - request, header bag and handshake head - for its lifetime.
		if (WATCH_RESERVATIONS) socket.removeListener('close', releaseInFlight);
	}
	/** @param {Record<string, string>} collected the handshake's header set */
	function rejectDeferredOverflow(collected) {
		recordAdmissionRefusal(counters.activePosture, 'deferred_overflow');
		noteUpgradeRejection(collected, 'deferred_overflow', directPeerTrusted);
		refusedUpgrades.deferred_overflow();
		if (wsDebug) debugUpgradeRefused(wsRequestId, clientIp, 503, 'deferred_overflow');
		mUpgradeDeferredRejected?.inc();
		releaseInFlight();
		serveUpgradeRefusal();
	}

	// The whole-lifetime connection permit is reserved across the handshake
	// too, so concurrent upgrades cannot overshoot the live-connection ceiling.
	if (!admission.tryAcquireConnection()) {
		recordAdmissionRefusal(counters.activePosture, 'connection_capacity');
		noteUpgradeRejection(undefined, 'connection_capacity', req);
		refusedUpgrades.connection_capacity();
		if (wsDebug) debugUpgradeRefusedEarly(req, 503, 'connection_capacity');
		releaseInFlight();
		serveUpgradeRefusal();
		return;
	}
	connectionPermitHeld = admission.maxConnections > 0;
	gConnectionHeadroom?.set(admission.connectionHeadroom);

	// Reclaim capacity on disconnect, even while an upgrade hook or
	// deferred handshake is still pending.
	if (WATCH_RESERVATIONS) socket.on('close', releaseInFlight);

	// Full header policy: repeated singletons refuse the handshake the same
	// way they refuse a request.
	/** @type {Record<string, string>} */
	const headers = {};
	const ambiguous = collectRequestHeaders(req.rawHeaders, headers);
	if (ambiguous !== null) {
		// Two ways to arrive: the same header twice, or one header whose value
		// frames the body two ways. A handshake carries no body at all, so the
		// second says the sender and this server disagree about where the
		// request even ends. Only that framing ambiguity ends the connection.
		// A literal per branch, not one variable read twice: the label
		// contract is checked by reading these call sites, and a name it
		// cannot fold to a string leaves this door unchecked.
		if (isFramingHeader(ambiguous)) noteUpgradeRejection(null, 'ambiguous_framing');
		else noteUpgradeRejection(null, 'duplicate_header');
		if (wsDebug) debugUpgradeRefusedEarly(req, 400, isFramingHeader(ambiguous) ? 'ambiguous_framing' : 'duplicate_header');
		refuseUpgrade(socket, 400, 'Bad Request', undefined, isFramingHeader(ambiguous));
		releaseInFlight();
		return;
	}

	const direct = req.socket?.remoteAddress || '';
	const effective = resolveTransportAddress(req.socket, direct);
	const directPeerTrusted = isTrustedProxyPeer(direct, effective);
	const clientIp = resolveClientIp(effective, headers, direct);

	// The origin stands before the limit per address, as at the authenticate
	// door: a page of another site cannot choose its Origin, and its refused
	// attempts must not spend the limit of everybody behind its visitor's
	// address.
	if (!isOriginAllowed(headers['origin'], headers, {
		directPeerTrusted,
		allowedOrigins: ALLOWED_ORIGINS,
		pinnedOrigin,
		// The proxy headers the deployment trusts: without them the check
		// falls back to the client-controlled Host and the direct scheme,
		// which behind a TLS-terminating proxy 403s every real browser and
		// behind no proxy compares two attacker-controlled headers.
		hostHeader: host_header,
		protocolHeader: protocol_header,
		portHeader: port_header,
		isTls: is_tls,
		hasUpgradeHook: !!wsModule.upgrade
	})) {
		noteUpgradeRejection(headers, 'bad_origin', directPeerTrusted);
		if (wsDebug) debugUpgradeRefused(resolveRequestId(headers['x-request-id']) || null, clientIp, 403, 'bad_origin');
		refuseUpgrade(socket, 403, 'Origin not allowed', undefined, true);
		releaseInFlight();
		return;
	}

	const overRate = upgradeRateLimiter.exceeded(clientIp, now());
	const addressPermit = !overRate && tryAcquireAddress !== null ? tryAcquireAddress(clientIp) : null;
	if (overRate || (tryAcquireAddress !== null && addressPermit === null)) {
		// Per-IP rate-limit reject. Reported on its own counter, never the
		// over-capacity one, so an attack-driven 429 storm can never escalate
		// the protection posture toward siege.
		if (counters.activePosture !== null) counters.activePosture.recordRateLimitReject();
		noteUpgradeRejection(headers, 'ip_rate_limit', directPeerTrusted);
		if (wsDebug) debugUpgradeRefused(resolveRequestId(headers['x-request-id']) || null, clientIp, 429, 'ip_rate_limit');
		refuseUpgrade(socket, 429, 'Too many upgrade requests', undefined, true);
		// Proxy-collapse advisory: this rejection was keyed on a
		// loopback/private address while no ADDRESS_HEADER is configured,
		// which is the signature of an address-rewriting proxy collapsing
		// every client onto one bucket (so the per-IP cap is really a global
		// one). Warn once, naming the limit that refused - this is the exact
		// "intermittent 429 on /ws under trivial traffic" symptom that is
		// otherwise hard to attribute. A directly internet-facing server sees real public
		// client IPs here and never trips this.
		if (!warnedProxyCollapse && !address_header) {
			const scope = addressScope(clientIp);
			if (scope === 'loopback' || scope === 'private') {
				warnedProxyCollapse = true;
				const limit = overRate ? 'upgradeRateLimit' : 'upgradeAdmission.maxConnectionsPerIp';
				console.warn(
					`[svelte-adapter-ws/runtime.websocket] Rejected a WebSocket upgrade (429) keyed on a ${scope} client address ` +
					`(${clientIp}) while ${ENV_PREFIX}ADDRESS_HEADER is unset. If this server runs behind a ` +
					'reverse proxy, load balancer, or docker userland-proxy that rewrites the ' +
					'source address, every client shares one address and the per-IP `' + limit +
					'` becomes a single GLOBAL cap (also true for the ' +
					'plugins/ratelimit per-message limiter, which keys on the same address). ' +
					'Restore real client IPs with one of:\n' +
					`  ${ENV_PREFIX}ADDRESS_HEADER=x-forwarded-for ${ENV_PREFIX}TRUSTED_PROXIES=<proxy-ip> (+ ${ENV_PREFIX}XFF_DEPTH for the trusted-proxy hop count)\n` +
					'  docker `userland-proxy: false` so iptables DNAT preserves the source IP\n' +
					'  websocket.' + limit + ': 0 to disable the per-IP limit if you throttle upstream\n' +
					'  See: https://svti.me/upgrade-ratelimit-proxy'
				);
			}
		}
		releaseInFlight();
		return;
	}

	if (addressPermit !== null) connectionPermitHeld = addressPermit;

	const wsRequestId = resolveRequestId(headers['x-request-id']) || randomUuid();

	// The connection inherits the upgrade request's trace context; a span
	// started around the upgrade hook below refines it to the hook's own.
	const wsTraceParent = tracingEnabled ? incomingTraceContext(headers, directPeerTrusted) : null;
	let connectionTraceContext = wsTraceParent;

	/** @type {Record<string | symbol, any>} */
	let merged = {};
	if (wsModule.upgrade) {
		// The admission hook is awaited under the upgrade deadline: an
		// admission source that hangs must answer 504, not park the socket.
		let timedOut = false;
		let timer = null;
		try {
			const callUpgradeHook = () => {
				connectionTraceContext = activeTraceContext() ?? wsTraceParent;
				return wsModule.upgrade({
					headers,
					cookies: parseCookies(headers['cookie']),
					url,
					remoteAddress: clientIp,
					requestId: wsRequestId,
					traceContext: connectionTraceContext
				});
			};
			const hookRun = Promise.resolve(tracingEnabled
				? traceOperation('adapter.websocket.upgrade', {
					kind: 'server',
					parent: wsTraceParent,
					attributes: { 'network.protocol.name': 'websocket' }
				}, callUpgradeHook)
				: callUpgradeHook());
			/** @type {{ cancelResponse?: (() => void) | null }} */
			const refusalRead = {};
			const cancelRefusal = () => {
				refusalRead.cancelResponse?.();
				// watchPendingUpgrade resumes the detached socket. A FIN can
				// leave it half open indefinitely while the hook is parked.
				if (WATCH_RESERVATIONS && socket.readableEnded && !socket.destroyed) socket.destroy();
			};
			socket.once('close', cancelRefusal);
			socket.once('end', cancelRefusal);
			const resolveUpgrade = async () => {
				const raw = await hookRun;
				if (socket.destroyed || socket.readableEnded || timedOut) {
					discardUpgradeRefusal(raw);
					return { kind: 'aborted' };
				}
				const refusal = upgradeRefusalResponse(raw);
				if (refusal !== null) {
					// Half-open upgrade sockets emit 'end' on client disconnect only
					// while flowing; a refusal response closes the connection anyway.
					socket.resume();
					const answer = await readUpgradeRefusal(refusal, refusalRead);
					return { kind: 'refusal', answer };
				}
				return { kind: 'result', value: raw };
			};
			const TIMEOUT = Symbol('timeout');
			const admission = UPGRADE_TIMEOUT_S > 0
				? Promise.race([resolveUpgrade(), new Promise((resolve) => {
					timer = setTimeout(() => { timedOut = true; refusalRead.cancelResponse?.(); resolve(TIMEOUT); }, UPGRADE_TIMEOUT_S * 1000); // determinism-allow: admission deadline over a real socket
					timer.unref?.();
				})])
				: resolveUpgrade();
			const stopWatching = watchPendingUpgrade(socket, head);
			let outcome;
			try {
				outcome = await admission;
			} finally {
				socket.off('close', cancelRefusal);
				socket.off('end', cancelRefusal);
				head = stopWatching();
				updateRefusalHead(head);
			}
			if (timer) clearTimeout(timer); // determinism-allow: pairs with the admission deadline above
			// A client that has gone before the deadline was not refused.
			if (outcome === TIMEOUT && (socket.destroyed || socket.readableEnded)) outcome = { kind: 'aborted' };
			if (outcome === TIMEOUT) {
				noteUpgradeRejection(headers, 'auth_timeout', directPeerTrusted);
				if (wsDebug) debugUpgradeRefused(wsRequestId, clientIp, 504, 'auth_timeout');
				refuseUpgrade(socket, 504, 'Upgrade timed out', undefined, true);
				releaseInFlight();
				return;
			}
			if (outcome.kind === 'aborted') {
				if (wsDebug) debugUpgradeAborted(wsRequestId, clientIp, 'hook');
				observeUpgradeOutcome(socket, 'aborted');
				forgetUpgradeRefusal(socket);
				if (!socket.destroyed) socket.destroy();
				releaseInFlight();
				return;
			}
			if (outcome.kind === 'refusal') {
				if (socket.destroyed || socket.readableEnded) {
					if (wsDebug) debugUpgradeAborted(wsRequestId, clientIp, 'hook');
					observeUpgradeOutcome(socket, 'aborted');
					forgetUpgradeRefusal(socket);
					if (!socket.destroyed) socket.destroy();
					releaseInFlight();
					return;
				}
				noteUpgradeRejection(headers, 'auth_rejected', directPeerTrusted);
				if (wsDebug) debugUpgradeRefused(wsRequestId, clientIp, outcome.answer.status, 'auth_rejected');
				observeUpgradeOutcome(socket, 'rejected');
				writeUpgradeRefusal(socket, outcome.answer);
				releaseInFlight();
				return;
			}
			const result = outcome.value;
			const wrapped = isUpgradeResponse(result);
			const userData = wrapped ? /** @type {any} */ (result).userData : result;
			// Only an object accepts. `false` refuses, and so does the answer of a
			// lookup that found nobody: null, undefined, 0, NaN or ''.
			if (!userData) {
				if (userData !== false) reportEmptyUpgradeAnswer(wsModule.upgrade, userData);
				noteUpgradeRejection(headers, 'auth_rejected', directPeerTrusted);
				if (wsDebug) debugUpgradeRefused(wsRequestId, clientIp, 401, 'auth_rejected');
				refuseUpgrade(socket, 401, 'Unauthorized', undefined, true);
				releaseInFlight();
				return;
			}
			if (wrapped) {
				const responseHeaders = snapshotUpgradeHeaders(/** @type {any} */ (result).headers);
				if (responseHeaders && Object.keys(responseHeaders).length > 0) {
					warnSetCookieOnUpgradeOnce(responseHeaders);
					upgradeExtraHeaders.set(req, responseHeaders);
				}
			}
			if (typeof userData === 'object') warnSensitiveUserData(userData);
			// Reading application properties can throw. Finish the snapshot
			// under the hook's error handling before scheduling acceptance.
			merged = copyUpgradeUserData(userData);
		} catch (err) {
			if (timer) clearTimeout(timer); // determinism-allow: pairs with the admission deadline above
			if (!timedOut) {
				emitOperationalEvent({
					source: 'svelte-adapter-ws',
					component: 'runtime.websocket-upgrade',
					event: 'runtime.websocket-upgrade.failed',
					severity: 'error',
					dataClass: 'application',
					message: 'The WebSocket upgrade hook failed.',
					attributes: { requestId: wsRequestId, error: diagnosticError(err) }
				});
				noteUpgradeRejection(headers, 'hook_error', directPeerTrusted);
				if (wsDebug) debugUpgradeRefused(wsRequestId, clientIp, 500, 'hook_error');
				refuseUpgrade(socket, 500, 'Internal Server Error', 'X-Request-ID: ' + wsRequestId, true);
			}
			releaseInFlight();
			return;
		}
	}

	// A peer that vanished during admission has nothing left to accept or
	// refuse; ws would notice on its own, but skipping the accept avoids
	// tearing down a connection that never opened.
	if (socket.destroyed) {
		if (wsDebug) debugUpgradeAborted(wsRequestId, clientIp, 'hook');
		observeUpgradeOutcome(socket, 'aborted');
		releaseInFlight();
		return;
	}

	/** @type {(() => void) | null} */
	let stopDeferredWatch = null;
	const acceptUpgrade = (deferred) => {
		stopDeferredWatch?.();
		// Between admission and a paced execution the client may have hung up.
		if (socket.destroyed) { if (wsDebug) debugUpgradeAborted(wsRequestId, clientIp, 'deferred'); observeUpgradeOutcome(socket, 'aborted'); releaseInFlight(); return; }
		// It was waiting for its hook or its turn when the shutdown hook started.
		if (refusesUpgrades()) {
			noteUpgradeRejection(headers, 'shutdown', directPeerTrusted);
			refusedUpgrades.shutdown();
			if (wsDebug) debugUpgradeRefused(wsRequestId, clientIp, 503, 'shutdown');
			releaseInFlight();
			serveUpgradeRefusal(SHUTDOWN_REFUSAL);
			return;
		}
		try {
			if (!merged.remoteAddress) merged.remoteAddress = clientIp;
			try {
				forgetUpgradeRefusal(socket);
				if (COMPRESSION) normalizeDeflateOffer(req.headers);
				wss.handleUpgrade(req, socket, head, (ws) => {
					// A peer reset during setup must have an error listener,
					// including when setup itself fails before open.
					ws.on('error', onConnectionError);
					socket.removeListener('error', onSocketError);
					socket.resume();
					mUpgradeAdmitted?.inc();
					observeUpgradeOutcome(socket, 'admitted');
					try {
						// Only the accept callback transfers the permit to close.
						declareConnectionSlots(merged);
						merged[WS_UPGRADE_GRANTS] = !!wsModule.upgrade && wsOptions.wireSubscribeStated !== true;
						merged[WS_UPGRADE_STARTED] = startedAt;
						if (connectionPermitHeld) {
							connectionPermits.set(ws, connectionPermitHeld);
							connectionPermitHeld = false;
						}
						if (COMPRESSION) releaseIdleCompression(ws);
						openConnection(ws, merged, wsRequestId, connectionTraceContext);
						if (wsDebug) debugUpgrade('admitted', 'A WebSocket upgrade was admitted.', wsRequestId, clientIp, 'resolved', { sessionRef: privateValueMetadata(merged[WS_SESSION_ID], 'session').ref, deferred });
					} catch (err) {
						// A failure between accept and full registration must tear
						// the socket down completely - a half-registered connection
						// would sit in the walks forever with no close listener to
						// reap it. A close listener that was already armed must not run
						// the app close hook for a connection whose open hook never ran.
						failedOpenConnections.add(ws);
						emitOperationalEvent({
							source: 'svelte-adapter-ws',
							component: 'runtime.websocket-open',
							event: 'runtime.websocket-open.failed',
							severity: 'error',
							dataClass: 'application',
							message: 'Connection setup failed after the upgrade completed.',
							attributes: { requestId: wsRequestId, error: diagnosticError(err) }
						});
						const facade = wsWrappers.get(ws);
						unregisterSocket(ws);
						wsWrappers.delete(ws);
						if (facade) wsConnections.delete(facade);
						releaseConnectionPermitFor(ws);
						try { ws.close(1011, 'Connection setup failed'); endBehindCloseFrame(ws); } catch { /* already gone */ }
					}
				});
			} catch (error) {
				observeUpgradeOutcome(socket, 'error');
				throw error;
			}
			// handleUpgrade has a third outcome: it answers the peer itself and
			// calls nothing back (a non-GET, an unparseable subprotocol).
			// That is a refusal, and a no-op once the accept above stamped.
			observeUpgradeOutcome(socket, 'rejected');
		} finally {
			releaseInFlight();
		}
	};

	// Bounded deferral: the per-tick budget paces how many handshakes complete
	// in one turn, and the queue behind it is finite. A full queue sheds rather
	// than growing without bound.
	const accept = tracingEnabled && !wsModule.upgrade
		? (deferred) => traceOperation('adapter.websocket.upgrade', {
			kind: 'server',
			parent: wsTraceParent,
			attributes: { 'network.protocol.name': 'websocket' }
		}, () => {
			connectionTraceContext = activeTraceContext() ?? wsTraceParent;
			acceptUpgrade(deferred);
		})
		: acceptUpgrade;
	const admitted = admission.admit(accept);
	if (admitted === null) rejectDeferredOverflow(headers);
	else if (admitted === false && WATCH_RESERVATIONS && head.length === 0) {
		// It waits for its turn. A client that hangs up now gives its place back.
		const hungUp = () => { socket.destroy(); };
		socket.once('end', hungUp);
		const stopWatching = watchPendingUpgrade(socket, head);
		stopDeferredWatch = () => {
			socket.off('end', hungUp);
			head = stopWatching();
		};
	}
}

/**
 * Accepted sockets whose setup failed before the app open hook. Their close
 * is setup cleanup, not a connection close, so the close hook stays paired
 * with the open hook.
 * @type {WeakSet<import('ws').WebSocket>}
 */
const failedOpenConnections = new WeakSet();

/** @this {import('ws').WebSocket} @param {Error} err */
/**
 * What a connection is owed once it takes frames again. A refused window goes
 * ahead of the coalesced values: the client may be holding sends for it.
 */
function sendOwed(ws, userData) {
	const lease = userData[WS_LEASE];
	if (lease && lease.regrant) {
		const grant = grantSizeFor(ws);
		lease.granted = grant.count;
		sendLeaseGrant(ws, lease, grant);
	}
	flushWireRetirements(ws, sendControl);
	flushCoalescedFor(ws);
	skippedEvents.resume(ws, userData);
}

/**
 * Hand a lease window to the client. A grant refused past the backpressure
 * limit is not lost: the slot is marked and sendOwed sends a fresh one. Without
 * that, a client whose replenish was answered while the server was backed up
 * keeps its queued sends until it queues enough more to ask again.
 */
function sendLeaseGrant(ws, slot, grant) {
	slot.regrant = sendControl(ws, leaseGrantFrame(grant.count, grant.ttlMs)) === CONTROL_REFUSED;
	if (slot.regrant && !deliveryAuthorization.armed) skippedEvents.kept(ws);
}

function onConnectionError(err) {
	if (this.readyState !== 1) markSocketClosing(this);
	if (/** @type {any} */ (err)?.code !== 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH') {
		console.error('[svelte-adapter-ws] connection error:', err);
	}
}

/** @param {number} byteLength */
function onDrop(facade, byteLength) {
	skippedEvents.lost(facade, openUserData(facade));
	counters.droppedFrames++;
	counters.droppedBytes += byteLength;
	recordBackpressureDrop(counters, { byteLength });
}

/** @param {import('ws').WebSocket} peer */
function peerFacadeOf(peer) { return wsWrappers.get(peer); }

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {any} userData
 * @param {string} requestId
 */
function openConnection(rawWs, userData, requestId, connectionTraceContext = null) {
	if (connectionPermits) {
		const permitRestored = connectionPermits.has(rawWs);
		fatal(permitRestored, 'ws.connection-permit-carrier', null);
		if (!permitRestored) return;
	}
	registerSocket(rawWs);
	/** @type {any} */ (rawWs)._socket?.once('end', () => markSocketClosing(rawWs));
	userData[WS_SUBSCRIPTIONS] = new LogicalSubscriptionSet();

	// A platform slot already set on a fresh open is unrecoverable structural
	// corruption: a re-entrant or duplicate open on the same handle. Continuing
	// would overwrite live per-connection state, so escalate to the hard tier.
	fatal(!userData[WS_PLATFORM], 'ws.platform-double-init', null);
	// Outside an explicit trace boundary the platform falls back to the
	// connection context. Each message starts a new root linked to it.
	const wsPlatform = Object.create(platform);
	wsPlatform.requestId = requestId;
	Object.defineProperty(wsPlatform, 'connectionTraceContext', { value: connectionTraceContext });
	userData[WS_PLATFORM] = wsPlatform;

	// The close this server started, if it did. uWS hands the close handler
	// the code and reason the server itself sent - 0 when it sent no code -
	// and runs close teardown synchronously on ws.end() without waiting for a
	// peer close echo. Track sockets still finishing their TCP close handshake
	// separately so drainSockets() still waits for queued close frames to flush.
	/** @type {{ code: number, reason: Buffer } | null} */
	let serverEnd = null;
	let closed = false;
	/** @param {number} peerCode @param {Buffer} peerReason */
	function finishClose(peerCode, peerReason) {
		if (closed) return;
		closed = true;
		firstMessage?.cancel(facade);
		markSocketClosing(rawWs);
		// The close frames and the TCP end are still in flight.
		if (rawWs.readyState === 2) closingSockets.add(rawWs);
		const { code, reason } = serverEnd ?? normalizePeerClose(peerCode, peerReason);
		if (IDLE_TIMEOUT_MS > 0 && !idleChecks.cancel(rawWs)) shiftedChecks.cancel(rawWs);
		if (failedOpenConnections.delete(rawWs)) return;
		// 1000 (normal) and 1001 (going away) are the two codes a peer sends
		// deliberately; everything else - including the 1006 a dropped TCP
		// connection synthesizes - is an abnormal end.
		hWsConnectionDuration?.observe(
			OUTCOME_ONLY_LABELS[code === 1000 || code === 1001 ? 'clean' : 'abnormal'],
			Math.max(0, monotonicNow() - userData[WS_STATS].openedAt) / 1000
		);
		try { closeConnection(rawWs, facade, userData, code, reason); }
		finally { /** @type {any} */ (facade)._left = true; }
	}
	const facade = wrapWebSocket(rawWs, userData, {
		maxBackpressure: MAX_BACKPRESSURE,
		closeOnBackpressureLimit: CLOSE_ON_BACKPRESSURE_LIMIT,
		compressionEnabled: !!COMPRESSION,
		onEnd: (code, sent) => {
			if (serverEnd !== null) return;
			serverEnd = { code: code ?? 0, reason: sent === undefined ? Buffer.alloc(0) : Buffer.from(typeof sent === 'string' ? Buffer.from(sent) : sent) };
		},
		onEnded: (code = 0) => { finishClose(code, Buffer.alloc(0)); },
		onDrop: (byteLength) => onDrop(facade, byteLength),
		onDrain: (f) => {
			if (!deliveryAuthorization.drain(f)) return;
			sendOwed(f, userData);
			// A value sent here can have closed the connection.
			if (closed || isClosePending(f)) return;
			if (wsModule.drain) runDrainHook(wsModule, f, { platform: userData[WS_PLATFORM] });
		},
		peerFacadeOf
	});
	markSocketOpen(facade);
	guardSocketTopics(facade);

	// Attribution: resolved once, before the app open hook, fail-closed.
	try {
		installAttribution(wsModule.attribution, userData);
	} catch (err) {
		reportAttributionFailure(requestId, err);
		unregisterSocket(rawWs);
		releaseConnectionPermitFor(rawWs);
		try { rawWs.close(1008, 'Attribution failed'); endBehindCloseFrame(rawWs); } catch { /* already gone */ }
		return;
	}

	const openContext = createOpenContext(wsModule, userData[WS_PLATFORM], facade);
	const sessionId = randomUuid();
	userData[WS_SESSION_ID] = sessionId;
	userData[WS_STATS] = createConnStats(monotonicNow());

	wsWrappers.set(rawWs, facade);
	wsConnections.add(facade);

	// Idle reaping: ws has no built-in idle timeout, so a JS timer plus
	// ping/pong stands in. A live peer answers the half-interval ping and the
	// deadline never fires; a vanished peer is terminated at the timeout.
	// Activity is tracked from here; the timer itself is armed only once the
	// close listener that clears it is registered.
	let lastActivity = monotonicNow();
	rawWs.on('pong', () => { lastActivity = monotonicNow(); });
	rawWs.on('ping', countTransportFrame);
	rawWs.on('pong', countTransportFrame);
	rawWs.on('close', (peerCode, peerReason) => {
		closingSockets.delete(rawWs);
		finishClose(peerCode, peerReason);
	});
	onPeerClose(rawWs, finishClose);

	const welcome = '{"type":"welcome","wireRevision":' + WIRE_REVISION + ',"sessionId":"' + sessionId + '","maxPayloadLength":' + MAX_PAYLOAD_LENGTH + '}';
	if (sendControl(facade, welcome) !== CONTROL_DELIVERED) throw new Error('Welcome frame refused');
	if (wsDebug) console.log('[svelte-adapter-ws/runtime.websocket] open connections=%d sessionRef=%s', wsConnections.size, privateValueMetadata(sessionId, 'session').ref);

	/** @param {any} raw @param {boolean} isBinary */
	function handleFrame(raw, isBinary) {
		if (closed) return;
		if (loopHold.holds(facade, raw.length)) {
			if (!isClosePending(facade)) refuseLoopHold(facade);
			return;
		}
		if (firstMessage?.size) firstMessage.cancel(facade);
		// The message handler's own turn, on the native tier: every open HTTP
		// turn is over.
		endOpenTurns();
		lastActivity = monotonicNow();
		// One RED observation per inbound message. `ws` dispatches per socket, so
		// the timing wraps this dispatch rather than a shared behavior object.
		const kind = isBinary ? 'binary' : 'text';
		const messages = mWsMessages;
		const duration = hWsMessageDuration;
		const startedAt = duration === undefined ? 0 : monotonicNow();
		let result;
		try {
			result = handleMessage(rawWs, facade, userData, /** @type {Buffer} */ (raw), !!isBinary);
		} catch (err) {
			observeWsMessage(kind, 'error', messages, duration, startedAt);
			containMessageWorkFailure(facade, err);
			return;
		}
		// Admission normalizes asynchronous work to a native Promise. Leave
		// synchronous routes in this turn, including their metrics and slot release.
		if (!(result instanceof Promise)) {
			observeWsMessage(kind, 'ok', messages, duration, startedAt);
			return;
		}
		finishBeforeNextFrame(rawWs);
		void result.then(
			() => observeWsMessage(kind, 'ok', messages, duration, startedAt),
			(err) => {
				observeWsMessage(kind, 'error', messages, duration, startedAt);
				containMessageWorkFailure(facade, err);
			}
		);
	}
	const turns = new FrameTurns(rawWs, handleFrame);
	/** @type {any} */ (rawWs)[FRAME_TURNS] = turns;
	rawWs.on('message', (raw, isBinary) => {
		if (turns.busy) turns.wait(raw, isBinary);
		else handleFrame(raw, isBinary);
	});

	// Armed after the close listener: a setup throw before this point leaves
	// no timer behind, and any later end reaches close, which clears it.
	if (!closed) firstMessage?.schedule(facade, null);
	if (IDLE_TIMEOUT_MS > 0 && !closed) {
		let probedActivity = null;
		idleChecks.schedule(rawWs, function checkIdle() {
			// A callback-less write (ping, pong, close) may have drained.
			/** @type {any} */ (facade)._checkDrain?.();
			if (closed) return;
			const idleFor = monotonicNow() - lastActivity;
			if (idleFor >= IDLE_TIMEOUT_MS) {
				markSocketClosing(rawWs);
				rawWs.terminate();
				return;
			}
			if (SEND_PINGS && idleFor >= IDLE_MIDPOINT_MS && probedActivity !== lastActivity && rawWs.readyState === OPEN) {
				probedActivity = lastActivity;
				try { rawWs.ping(); } catch { /* closing */ }
			}
			if (closed) return;
			// A timer can wake just before the midpoint, especially when a
			// pong moved it by one round trip. Waiting a full half-interval
			// again could miss the ping and terminate a responsive peer.
			const next = SEND_PINGS && idleFor < IDLE_MIDPOINT_MS ? IDLE_MIDPOINT_MS : IDLE_TIMEOUT_MS;
			const delay = Math.min(IDLE_MIDPOINT_MS, next - idleFor);
			if (delay === IDLE_MIDPOINT_MS) idleChecks.schedule(rawWs, checkIdle);
			else shiftedChecks.schedule(rawWs, Math.ceil(delay), checkIdle);
		});
	}

	// The app open hook runs LAST, with every listener armed: a throw or a
	// rejection closes the connection with 1011, and its close path runs.
	if (!closed && wsModule.open) runOpenHook(wsModule, facade, openContext);
	// An admission hook can finish after the drain's connection sweep. Its
	// accepted socket still receives the same closing handshake.
	if (socketsDraining && !closed) {
		try { deliveryAuthorization.end(facade, 1001, 'Server shutting down'); } catch { markSocketClosing(rawWs); rawWs.terminate(); }
	}
}

/**
 * One completed inbound message, by kind and outcome.
 * @param {'text' | 'binary'} kind
 * @param {'ok' | 'error'} outcome
 * @param {typeof mWsMessages} messages
 * @param {typeof hWsMessageDuration} duration
 * @param {number} startedAt
 */
function observeWsMessage(kind, outcome, messages, duration, startedAt) {
	if (messages === undefined && duration === undefined) return;
	const labels = WS_MESSAGE_METRIC_LABELS[kind][outcome];
	messages?.inc(labels);
	duration?.observe(labels, Math.max(0, monotonicNow() - startedAt) / 1000);
}

/** @param {object} facade @param {any} rejection */
function rejectApplicationMessage(facade, rejection) {
	mMessageAdmissionRejected?.inc({ reason: rejection.reason, scope: rejection.scope });
	// A flood of refused messages is answered once a second.
	const notice = messageAdmission.notice(facade, rejection);
	if (notice !== null) sendControl(facade, notice);
}

/** The frames of one connection that wait for the message before them. */
const FRAME_TURNS = Symbol('frame-turns');
const RESOLVED = Promise.resolve();

/**
 * `ws` hands on all frames of one read in one go. A subscribe and an async
 * message hook go on in the microtasks behind their frame, so the next frame
 * waits until those have run: its hook then finds the subscription in place,
 * and does not run when the hook before it failed. Other frames stay as they are.
 */
class FrameTurns {
	/** @param {import('ws').WebSocket} rawWs @param {(raw: Buffer, isBinary: boolean) => void} handle */
	constructor(rawWs, handle) {
		this.rawWs = rawWs;
		this.handle = handle;
		this.busy = false;
		/** @type {any[]} */
		this.waiting = [];
		this.at = 0;
		// A tick queued by a microtask runs once no microtask is left.
		const next = () => {
			this.busy = false;
			try {
				while (!this.busy && this.at < this.waiting.length) this.handle(this.waiting[this.at++], this.waiting[this.at++]);
			} finally {
				if (!this.busy) this.finish();
			}
		};
		this.next = next;
		const settle = () => {
			// All frames of a read have been handed on by now. Without another one,
			// or a close, there is nothing to keep in order.
			if (this.waiting.length === 0 && dropPeerCloseHold(this.rawWs)) this.busy = false;
			else process.nextTick(this.next); // determinism-allow: orders the frames of a real socket
		};
		this.settle = settle;
	}

	/** @param {Buffer} raw @param {boolean} isBinary */
	wait(raw, isBinary) {
		if (this.waiting.length === 0) beginBurst();
		this.waiting.push(raw, isBinary);
	}

	finish() {
		if (this.waiting.length > 0) {
			this.waiting = [];
			this.at = 0;
			endBurst();
		}
		releasePeerClose(this.rawWs);
	}
}

/** @param {any} rawWs */
function finishBeforeNextFrame(rawWs) {
	const turns = /** @type {FrameTurns} */ (rawWs[FRAME_TURNS]);
	if (turns.busy) return;
	turns.busy = true;
	holdPeerClose(rawWs);
	// Cheaper than queueMicrotask, and a busy socket pays for it with each message.
	RESOLVED.then(turns.settle);
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {any} facade
 * @param {any} userData
 * @param {Buffer} raw
 * @param {boolean} isBinary
 */
function handleMessage(rawWs, facade, userData, raw, isBinary) {
	// A message on a connection with no platform slot means open never ran or
	// the slot was clobbered - unrecoverable. One truthiness check (the property
	// read happens regardless), so the hot path is unchanged.
	fatal(userData[WS_PLATFORM], 'ws.platform-missing-in-message', null);
	const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(/** @type {any} */ (raw));
	bumpIn(userData, buf);

	// Binary ingress (client-to-server 0x03): an ingress-capable connection's
	// id-addressed binary frames decode and route ahead of the JSON control
	// block and the app hook. Only an actual 0x03 frame pays the cap lookup.
	if (isBinary && buf[0] === WIRE_CLOCK_SYNC_TAG && userData[WS_CAPS]?.has(LIVENESS_CAP)) {
		const reply = clockReply(buf);
		if (reply) sendControl(facade, reply, null, true);
		return;
	}
	if (isBinary && buf[0] === 0x03) {
		const icaps = userData[WS_CAPS];
		if (icaps !== undefined && icaps.has(WIRE_INGRESS_CAP)) {
			return runAdmittedMessageWork(messageAdmission, facade, { data: buf, ud: userData, platform: userData[WS_PLATFORM] }, runIngressApplicationWork, rejectApplicationMessage);
		}
	}

	// Oversized control-shaped frame: reject explicitly instead of a silent
	// fall-through.
	if (!isBinary && buf.byteLength >= 8192 && isControlFramePrefix(buf)) {
		// Charged and counted like every other control-demux send
		// (welcome, lease-ok, resumed, ingress-ok, subscribe-denied). An
		// error frame is outbound traffic like any other: a close hook's
		// byte accounting must not silently drop it, and a client that
		// provokes refusals is spending the same channel as one that
		// provokes acks.
		sendControl(facade, controlFrameTooLargeFrame(buf.byteLength));
		return;
	}

	/** @type {any} */
	let msg;
	if (!isBinary && buf.byteLength < 8192 && isControlFramePrefix(buf)) {
		/** @type {any} */
		let parsed;
		try {
			parsed = JSON.parse(buf.toString());
		} catch {
			parsed = undefined;
		}
		if (!carriesPreParsedEnvelope(parsed)) {
			// Not the declared envelope (the parse failed, or produced
			// null, a primitive or an array). Forward raw bytes only.
			// The shape question is the shared policy's, not this
			// surface's, because all three surfaces have to answer it
			// the same way and this one used to answer it differently.
			return runAdmittedMessageHook(messageAdmission, getMountedMessageHook(facade), facade, { data: buf, isBinary, msg, platform: userData[WS_PLATFORM] }, rejectApplicationMessage);
		}
		msg = parsed;
	}

	// Control dispatch runs OUTSIDE the parse guard: a throw inside a control
	// handler surfaces to the message-loop catch instead of being swallowed
	// and the frame re-delivered to the app hook as raw bytes.
	if (msg !== undefined) {

			if (msg.type === 'subscribe' && typeof msg.topic === 'string') {
				finishBeforeNextFrame(rawWs);
				return handleSubscribe(rawWs, facade, userData, msg);
			}
			if ((msg.type === 'unsubscribe' && typeof msg.topic === 'string') ||
				(msg.type === 'unsubscribe-batch' && Array.isArray(msg.topics))) {
				let retiredIds = null;
				const topics = msg.type === 'unsubscribe-batch' ? msg.topics : [msg.topic];
				for (let i = 0; i < Math.min(topics.length, 256); i++) {
					if (rawWs.readyState !== 1 || isSettledSubscriptionRegistry(userData[WS_SUBSCRIPTIONS])) break;
					const topic = topics[i];
					if (typeof topic !== 'string') continue;
					// A reader leaving the page does not take the connection out of a
					// group that server code joined.
					if (joinedByServer(userData, topic)) continue;
					tombstonePendingSubscribe(userData, topic);
					// Observer taps go with the topic, except those server code keeps.
					releaseDerivedSubscriptions(facade, topic, true);
					let left;
					try { left = leaveAsPage(facade, userData[WS_SUBSCRIPTIONS], topic); }
					catch { counters.closedWsAborts++; break; }
					if (userData[WS_PUBLISH_GRANT] === topic) userData[WS_PUBLISH_GRANT] = undefined;
					// Drop the cohort memberships + release the shared wire-id ref for a
					// shared topic, so an unsubscribed client stops receiving its
					// cohort-split publishes. No-op for an ordinary topic.
					const sharedEntry = left ? sharedTopics.get(topic) : undefined;
					if (sharedEntry !== undefined) {
						const retired = leaveSharedCohort(facade, userData, topic, sharedEntry, true);
						if (retired !== undefined) (retiredIds ??= []).push(retired);
					}
					if (wsDebug) console.log(formatDiagnostic({
						source: 'svelte-adapter-ws',
						component: 'runtime.subscription',
						event: 'runtime.subscription.removed',
						severity: 'debug',
						message: 'A client topic subscription was removed.',
						attributes: { topicRef: privateValueMetadata(topic, 'topic').ref }
					}));
					runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: userData[WS_PLATFORM] });
				}
				const evicted = evictUnsubscribedTopicWireIds(userData, WS_TOPIC_IDS, WS_SUBSCRIPTIONS);
				if (evicted.length > 0) {
					if (retiredIds === null) retiredIds = evicted;
					else for (const id of evicted) retiredIds.push(id);
				}
				if (retiredIds?.length && wsConnections.has(facade) && !isClosePending(facade) && !isSettledSubscriptionRegistry(userData[WS_SUBSCRIPTIONS]) && userData[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
					sendWireRetirement(facade, retiredIds, sendControl);
				}
				return;
			}
			if (msg.type === 'subscribe-batch' && Array.isArray(msg.topics)) {
				finishBeforeNextFrame(rawWs);
				return handleSubscribeBatch(rawWs, facade, userData, msg);
			}
			if (msg.type === 'hello' && Array.isArray(msg.caps)) {
				if (incompatibleHello(msg)) {
					try { facade.end(1008, 'Incompatible wire revision'); } catch { counters.closedWsAborts++; }
					return;
				}
				if (!allowHelloFrame(userData, monotonicNow())) return;
				const caps = filterHelloCaps(msg.caps, capCounts, (c) => getWireCodec(c) !== null, userData[WS_CAPS]);
				// A re-sent hello REPLACES the cap set; the live per-capability
				// counts follow the diff.
				capCounts.adjust(userData[WS_CAPS], caps);
				userData[WS_CAPS] = caps;
				if (sharedTopics.size > 0) {
					const joins = [];
					for (const topic of receivedTopics(userData[WS_SUBSCRIPTIONS])) {
						const entry = sharedTopics.get(topic);
						if (entry) joins.push({ topic, entry });
					}
					if (joins.length) joinSharedCohortsBatch(facade, userData, joins);
				}
				// Only the first hello allocates the lease slot and emits the
				// first window, so a re-sent hello does not reset the gate.
				let lease;
				if (caps.has('lease') && !userData[WS_LEASE]) {
					const grant = grantSizeFor(facade);
				// Only the client queues sends or checks the deadline. The server
				// needs the last grant for backlog reporting.
				userData[WS_LEASE] = { granted: grant.count, saturation: 0, saturationTick: -1, regrant: false };
				lease = grant;
				}
				if (caps.has(HELLO_OK_CAP)) {
					const sent = sendControl(facade, helloOkFrame({
						t: wallEpoch(), lease, ingress: caps.has(WIRE_INGRESS_CAP),
						liveness: caps.has(LIVENESS_CAP), noSeq: caps.has(WIRE_NO_SEQ_CAP)
					}));
					if (lease) userData[WS_LEASE].regrant = sent === CONTROL_REFUSED;
					return;
				}
				if (lease) {
					sendControl(facade, '{"type":"lease-ok"}');
					sendLeaseGrant(facade, userData[WS_LEASE], lease);
				}
				if (caps.has(WIRE_INGRESS_CAP)) sendControl(facade, ingressOkFrame());
				if (caps.has(LIVENESS_CAP)) sendControl(facade, LIVENESS_FRAME);
				if (wsDebug) console.log('[svelte-adapter-ws/runtime.websocket] hello caps=%o', [...caps]);
				return;
			}
			if (msg.type === 'liveness' && isLivenessProbe(buf, userData[WS_CAPS])) {
				sendControl(facade, livenessReply(msg));
				return;
			}
			if (msg.type === 'reply' && (typeof msg.ref === 'number' || typeof msg.ref === 'string')) {
				const pending = userData[WS_PENDING_REQUESTS];
				const entry = pending?.get(msg.ref);
				if (entry) {
					pending.delete(msg.ref);
					(entry.cancelTimer ?? clearTimer)(entry.timer);
					if (typeof msg.error === 'string') entry.reject(new Error(msg.error));
					else entry.resolve(msg.data);
				}
				return;
			}
			if (msg.type === 'resume' && typeof msg.sessionId === 'string' &&
				msg.lastSeenSeqs && typeof msg.lastSeenSeqs === 'object') {
				return handleWholeSessionResume(rawWs, facade, userData, msg);
			}
			if (msg.type === 'ingress-bind' && typeof msg.id === 'number' && typeof msg.kind === 'string') {
				// Client binds a client-allocated ingress id to a decode+route
				// destination. Unknown kind: no bind, no ack, JSON fallback.
				if (!userData?.[WS_CAPS]?.has(WIRE_INGRESS_CAP)) return;
				const bound = bindIngress(userData, facade, msg.id, msg.kind, msg.target);
				if (bound === true) {
					sendControl(facade, ingressBoundFrame(msg.id));
				} else if (bound === null) {
					sendControl(facade, ingressRefusedFrame(msg.id));
				} else if (wsDebug) {
					console.log('[svelte-adapter-ws/runtime.websocket] ingress-bind for unregistered kind=%s (kept on JSON fallback)', msg.kind);
				}
				return;
			}
			if (msg.type === 'request-n') {
				const slot = userData[WS_LEASE];
				if (slot) {
					// Counted once per connection and pressure window, so no client can
					// lift the reading of the whole worker by itself.
					const reported = leaseReportedSaturation(msg.queued, slot.granted);
					const tick = counters.leaseSaturationTick;
					if (slot.saturationTick !== tick) {
						slot.saturationTick = tick;
						slot.saturation = reported;
						counters.leaseSaturationWindowSum += reported;
					} else if (reported > slot.saturation) {
						counters.leaseSaturationWindowSum += reported - slot.saturation;
						slot.saturation = reported;
					}
					const grant = grantSizeFor(facade);
					slot.granted = grant.count;
					sendLeaseGrant(facade, slot, grant);
				}
				return;
			}
			if (msg.type === 'game') {
				return runAdmittedMessageWork(messageAdmission, facade, { msg, platform: userData[WS_PLATFORM], data: raw }, runGameApplicationWork, rejectApplicationMessage);
			}
	}

	return runAdmittedMessageHook(messageAdmission, getMountedMessageHook(facade), facade, { data: buf, isBinary, msg, platform: userData[WS_PLATFORM] }, rejectApplicationMessage);
}

/** @param {any} facade @param {any} context */
const runIngressApplicationWork = (facade, context) =>
	dispatchIngressFrame(facade, context.ud, context.data, context.platform, sendControl);
/** @param {any} facade @param {any} context */
const runGameApplicationWork = (facade, context) => {
	const grantTopic = facade.getUserData()[WS_PUBLISH_GRANT];
	const clusterSafe = gameLaneClusterSafe(workerData);
	return relayClientGame(facade, context.platform, clusterSafe, grantTopic, context.msg, sendControl);
};

/** @param {unknown} ref @returns {ref is number | string} */
function hasRefValue(ref) {
	return typeof ref === 'number' || typeof ref === 'string';
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {any} facade
 * @param {any} userData
 * @param {any} msg
 */
async function handleSubscribe(rawWs, facade, userData, msg) {
	const ref = hasRefValue(msg.ref) ? msg.ref : null;
	const kept = takeDeferredRecover(userData, msg.topic);
	const recover = msg.recover !== undefined ? msg.recover : (ref !== null ? kept : undefined);
	// A ref-less frame gets deliberate silence from every refusal below - the
	// client said it would not listen. The recover lane is the exception: a
	// caller replaying an offset and hearing nothing cannot tell "it took" from
	// "something refused it", and resumes into a gap. Refused first, before any
	// check or hook can swallow it, with the uncorrelatable-error shape.
	if (deniesRefLessRecover({ hasResumeHook: wsModule.resume, recover: msg.recover, ref })) {
		sendControl(facade, recoverRequiresRefFrame(msg.topic));
		return;
	}
	if (!isValidWireTopic(msg.topic, ALLOW_NON_ASCII_TOPICS)) {
		sendDenied(facade, msg.topic, ref, 'INVALID_TOPIC');
		return;
	}
	if (deniesWireSystemTopicSubscribe({ allowSystem: ALLOW_SYSTEM_TOPIC_SUBSCRIBE, topic: msg.topic })) {
		sendDenied(facade, msg.topic, ref, 'INVALID_TOPIC');
		return;
	}
	const subs = userData[WS_SUBSCRIPTIONS];
	// The subscription slot is assigned a Set once at open and never
	// reassigned; a non-Set here is unrecoverable heap/dispatch corruption.
	// One instanceof guard, identical in cost to the assert it replaces.
	fatal(subs instanceof Set, 'subs.shape', null);
	const isNew = !subs.has(msg.topic);
	if (exceedsSubscriptionCap({ held: !isNew, size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
		returnDeferredRecover(msg.topic, kept, 'RATE_LIMITED');
		sendDenied(facade, msg.topic, ref, 'RATE_LIMITED');
		return;
	}
	// One reading of the app's hooks per frame.
	const hooks = readSubscribeHooks(wsModule);
	let hasUserHook = hasUserSubscribeHook(hooks);
	const topicUngranted = () => deniesWireSubscribePreHook({ armed: wireSubscribeArmed(subscribeAuth.enabled, userData), hasUserHook: hasUserHook && !subscribeAuth.strict, held: subs.has(msg.topic) && !membershipUnconfirmed(userData, msg.topic), topic: msg.topic });
	let refused = topicUngranted();
	// A platform.subscribe that still waits for its hook decides instead.
	const grant = refused ? runningServerGrants(facade, [msg.topic]) : undefined;
	if (grant !== undefined) {
		await grant;
		if (isSettledSubscriptionRegistry(subs) || !wsConnections.has(facade)) return;
		refused = topicUngranted();
	}
	if (refused) {
		noticeUngrantedSubscribe(subscribeAuth.enabled, workerData?.startupNotices);
		sendDenied(facade, msg.topic, ref, 'FORBIDDEN');
		return;
	}
	if (exceedsPendingSubscribeCap({ pending: pendingSubscribeTotal(userData), max: MAX_PENDING_SUBSCRIBES_PER_CONNECTION })) {
		returnDeferredRecover(msg.topic, kept, 'RATE_LIMITED');
		sendDenied(facade, msg.topic, ref, 'RATE_LIMITED');
		return;
	}
	// Enrol before the await so a revocation landing while the hook is parked
	// can see this subscribe and cancel it.
	const pendingToken = beginPendingSubscribe(userData, msg.topic, subs.has(msg.topic));
	const stopClosedSubscribe = () => {
		if (wsConnections.has(facade) && !isClosePending(facade) && !isSettledSubscriptionRegistry(subs)) return false;
		settlePendingSubscribe(userData, msg.topic, pendingToken);
		return true;
	};
	const denial = await runUserSubscribeGate(facade, msg.topic, 'wire', hooks);
	if (stopClosedSubscribe()) return;
	if (denial !== null) {
		if (settleDeniedSubscribe(userData, msg.topic, pendingToken, subs.has(msg.topic)) === 'deny-unwind') {
			unwindRevokedMembership(facade, msg.topic);
			runUnsubscribeHook(wsModule.unsubscribe, facade, msg.topic, { platform: userData[WS_PLATFORM] });
		}
		returnDeferredRecover(msg.topic, kept, denial);
		sendDenied(facade, msg.topic, ref, denial);
		return;
	}
	// A hook that is gone when its answer arrives no longer decides, so
	// the topic needs a server grant from here on.
	hasUserHook = hasUserHook && hasUserSubscribeHook();
	// Post-await held re-check - except when a gap-fill was requested: live
	// membership arriving during the await carries no history.
	const _wantsRecover = wantsRecover({ hasResumeHook: wsModule.resume, recover });
	if (subs.has(msg.topic) && deniesWireSubscribeLanding({ armed: wireSubscribeArmed(subscribeAuth.enabled, userData), hasUserHook: hasUserHook && !subscribeAuth.strict, held: subs.has(msg.topic) && heldSubscribeIsAuthorized(userData, msg.topic, pendingToken), topic: msg.topic })) {
		if (settleDeniedSubscribe(userData, msg.topic, pendingToken, subs.has(msg.topic)) === 'deny-unwind') {
			unwindRevokedMembership(facade, msg.topic);
			runUnsubscribeHook(wsModule.unsubscribe, facade, msg.topic, { platform: userData[WS_PLATFORM] });
		}
		sendDenied(facade, msg.topic, ref, 'FORBIDDEN');
		return;
	}
	if (subs.has(msg.topic) && !_wantsRecover) {
		const heldVerdict = settleHeldSubscribe(userData, msg.topic, pendingToken);
		if (heldVerdict === 'ack') {
			sendSubscribed(facade, msg.topic, ref);
			return;
		}
		if (heldVerdict === 'deny-unwind') {
			unwindRevokedMembership(facade, msg.topic);
			runUnsubscribeHook(wsModule.unsubscribe, facade, msg.topic, { platform: userData[WS_PLATFORM] });
		}
		sendDenied(facade, msg.topic, ref, 'FORBIDDEN');
		return;
	}
	// Scoped to a topic the socket does NOT already hold. The recover
	// fall-through above can reach this line with the topic already a
	// membership, and refusing that would answer RATE_LIMITED to a
	// connection that is not growing at all. The cap is answered before the
	// landing gate below, as on svelte-adapter-uws's single lane, so a socket that is
	// both full and unauthorized hears RATE_LIMITED here. The batch lane
	// lands before it caps, on both adapters.
	if (exceedsSubscriptionCap({ held: subs.has(msg.topic), size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
		// The hook admitted the topic and may have set up state for it (a
		// plugin join, whose tap can take the last slot), so it is told.
		if (settleDeniedSubscribe(userData, msg.topic, pendingToken, true) === 'deny-unwind') {
			runUnsubscribeHook(wsModule.unsubscribe, facade, msg.topic, { platform: userData[WS_PLATFORM] });
		}
		returnDeferredRecover(msg.topic, kept, 'RATE_LIMITED');
		sendDenied(facade, msg.topic, ref, 'RATE_LIMITED');
		return;
	}
	// Resume-on-subscribe: gap-fill via the resume hook before subscribing to
	// live, so __replay frames precede the first live frame.
	let capture = null;
	let covered;
	const _recoverRevoked = recoverIsRevoked({
		held: subs instanceof Set && subs.has(msg.topic) && heldLandingWouldAck(userData, msg.topic, pendingToken),
		wireAuthz: wireSubscribeArmed(subscribeAuth.enabled, userData) && (subscribeAuth.strict || !hasUserHook),
		cancelled: isPendingSubscribeCancelled(userData, msg.topic, pendingToken),
		topic: msg.topic
	});
	if (_recoverRevoked && _wantsRecover) {
		if (settleDeniedSubscribe(userData, msg.topic, pendingToken, true) === 'deny-unwind') {
			unwindRevokedMembership(facade, msg.topic);
			runUnsubscribeHook(wsModule.unsubscribe, facade, msg.topic, { platform: userData[WS_PLATFORM] });
		}
		sendDenied(facade, msg.topic, ref, 'FORBIDDEN');
		return;
	}
	if (!_recoverRevoked && _wantsRecover) {
		const epochs = Number.isInteger(recover.epoch) ? { [msg.topic]: recover.epoch } : undefined;
		capture = beginResumeCapture([msg.topic], facade);
		try {
			covered = await wsModule.resume(facade, {
				sessionId: userData[WS_SESSION_ID],
				lastSeenSeqs: { [msg.topic]: recover.offset },
				lastSeenEpochs: epochs,
				platform: userData[WS_PLATFORM]
			});
		} catch (err) {
			capture.failed = true;
			reportRecoverHookError(err);
		}
		if (stopClosedSubscribe()) {
			if (capture) discardResumeCapture(capture);
			return;
		}
		hasUserHook = hasUserHook && hasUserSubscribeHook();
		if (subs.has(msg.topic) && deniesWireSubscribeLanding({ armed: wireSubscribeArmed(subscribeAuth.enabled, userData), hasUserHook: hasUserHook && !subscribeAuth.strict, held: subs.has(msg.topic) && heldSubscribeIsAuthorized(userData, msg.topic, pendingToken), topic: msg.topic })) {
			discardResumeCapture(capture);
			if (settleDeniedSubscribe(userData, msg.topic, pendingToken, subs.has(msg.topic)) === 'deny-unwind') {
				unwindRevokedMembership(facade, msg.topic);
				runUnsubscribeHook(wsModule.unsubscribe, facade, msg.topic, { platform: userData[WS_PLATFORM] });
			}
			sendDenied(facade, msg.topic, ref, 'FORBIDDEN');
			return;
		}
		if (subs.has(msg.topic)) {
			const heldVerdictR = settleHeldSubscribe(userData, msg.topic, pendingToken);
			if (heldVerdictR === 'ack') {
				// Server code joined meanwhile: the buffer holds the frames from before that.
				if (flushResumeTopic(capture, msg.topic, coveredSeqFor(covered, msg.topic))) return;
				sendSubscribed(facade, msg.topic, ref);
				return;
			}
			if (heldVerdictR === 'deny-unwind') {
				unwindRevokedMembership(facade, msg.topic);
				runUnsubscribeHook(wsModule.unsubscribe, facade, msg.topic, { platform: userData[WS_PLATFORM] });
			}
			discardResumeCapture(capture);
			sendDenied(facade, msg.topic, ref, 'FORBIDDEN');
			return;
		}
	}
	// Landing re-check, AFTER the resume await: the pre-gate stands aside for
	// a plugin-owned topic so the plugin's hook can run, and the landing
	// confirms the hook actually admitted this socket. It also reads the gate
	// fresh, so a gate armed while this subscribe was parked in its hook or
	// its resume refuses the install instead of missing it. Checked BEFORE
	// the grant is marked: stamping this attempt as post-revocation authority
	// and then refusing the install left a revoked sibling's landing reading
	// that mark as current. The batch lane checks first as well.
	const allowed = !deniesWireSubscribeLanding({ armed: wireSubscribeArmed(subscribeAuth.enabled, userData), hasUserHook: hasUserHook && !subscribeAuth.strict, held: subs.has(msg.topic), topic: msg.topic });
	// Landing settle: a revocation that bumped this subscribe's epoch while
	// the hook was parked means the grant is discarded, not installed.
	if (!landPendingSubscribe(facade, userData, msg.topic, pendingToken, allowed)) {
		if (capture) discardResumeCapture(capture);
		sendDenied(facade, msg.topic, ref, 'FORBIDDEN');
		return;
	}
	try {
		subscribeRecorded(facade, subs, msg.topic);
	} catch {
		if (capture) discardResumeCapture(capture);
		counters.closedWsAborts++;
		return;
	}
	addWireSubscription(subs, msg.topic, ref, subscribeAuth.strict);
	// A flush that closed the connection leaves nobody to cohort or to ack:
	// every send below would charge a closed-socket abort for a close this
	// runtime performed itself, so the landing stops here.
	if (capture && flushResumeTopic(capture, msg.topic, coveredSeqFor(covered, msg.topic))) return;
	// A topic already promoted to shared fan-out cohorts this new joiner
	// into the right cohort (announcing the server-wide id now) so the
	// next cohort-split publish reaches it. No-op for an ordinary topic.
	const sharedEntry = resolveSharedTopicOnSubscribe(msg.topic);
	if (sharedEntry !== undefined) joinSharedCohort(facade, userData, msg.topic, sharedEntry);
	if (wsDebug) console.log(formatDiagnostic({
		source: 'svelte-adapter-ws',
		component: 'runtime.subscription',
		event: 'runtime.subscription.accepted',
		severity: 'debug',
		message: 'A client topic subscription was installed.',
		attributes: { topicRef: privateValueMetadata(msg.topic, 'topic').ref }
	}));
	sendSubscribed(facade, msg.topic, ref);
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {any} facade
 * @param {any} userData
 * @param {any} msg
 */
async function handleSubscribeBatch(rawWs, facade, userData, msg) {
	const ref = hasRefValue(msg.ref) ? msg.ref : null;
	const kept = takeDeferredRecovers(userData, msg.topics);
	/** @type {Array<[string, string]>} */
	const handBack = [];
	// One ref covers the whole batch, so a missing one orphans every history
	// request the frame's recover map names - refused whole, before any entry
	// is inspected, like the batch's other contract refusals.
	if (deniesRefLessRecoverBatch({ hasResumeHook: wsModule.resume, recover: msg.recover, ref })) {
		sendControl(facade, recoverRequiresRefFrame(null));
		return;
	}
	const topics = msg.topics.slice(0, 256);
	// Topics past the 256 cap are denied loudly, never silently dropped.
	for (let i = 256; i < msg.topics.length; i++) {
		if (typeof msg.topics[i] === 'string') {
			const topic = msg.topics[i];
			if (kept !== null) {
				if (msg.topics.indexOf(topic) < 256) handBack.push([topic, 'BATCH_OVERFLOW']);
				else returnDeferredRecover(topic, kept.get(topic), 'BATCH_OVERFLOW');
			}
			sendDenied(facade, topic, ref, 'BATCH_OVERFLOW');
		}
	}
	const valid = [];
	for (const topic of topics) {
		if (!isValidWireTopic(topic, ALLOW_NON_ASCII_TOPICS)) {
			sendDenied(facade, topic, ref, 'INVALID_TOPIC');
			continue;
		}
		if (deniesWireSystemTopicSubscribe({ allowSystem: ALLOW_SYSTEM_TOPIC_SUBSCRIBE, topic })) {
			sendDenied(facade, topic, ref, 'INVALID_TOPIC');
			continue;
		}
		valid.push(topic);
	}
	// One reading of the app's hooks per frame - the reload path reassigns
	// them, and a per-topic read could split one frame across two versions.
	// Checked again after each await as on the single path.
	const hooks = readSubscribeHooks(wsModule);
	let _hasUserHook = hasUserSubscribeHook(hooks);
	const _wireAuthz = wireSubscribeArmed(subscribeAuth.enabled, userData) && (subscribeAuth.strict || !_hasUserHook);
	const _authzSubs = userData[WS_SUBSCRIPTIONS];
	const ungranted = (/** @type {string} */ t) => deniesWireSubscribePreHook({ armed: wireSubscribeArmed(subscribeAuth.enabled, userData), hasUserHook: _hasUserHook && !subscribeAuth.strict, held: _authzSubs instanceof Set && _authzSubs.has(t) && !membershipUnconfirmed(userData, t), topic: t });
	const authzDenied = _wireAuthz
		? valid.map(ungranted)
		: null;
	const grants = authzDenied !== null ? runningServerGrants(facade, valid, authzDenied) : undefined;
	if (authzDenied !== null && grants !== undefined) {
		await grants;
		if (isSettledSubscriptionRegistry(_authzSubs) || !wsConnections.has(facade)) return;
		for (let i = 0; i < valid.length; i++) authzDenied[i] = ungranted(valid[i]);
	}
	// In-flight authorization capacity: topics beyond the pending budget take
	// no further part in the frame.
	const headroom = MAX_PENDING_SUBSCRIBES_PER_CONNECTION - pendingSubscribeTotal(userData);
	if (headroom < valid.length) {
		for (let i = Math.max(headroom, 0); i < valid.length; i++) {
			const topic = valid[i];
			const reason = authzDenied?.[i] ? 'FORBIDDEN' : 'RATE_LIMITED';
			if (kept !== null) {
				if (valid.indexOf(topic) < Math.max(headroom, 0)) handBack.push([topic, reason]);
				else returnDeferredRecover(topic, kept.get(topic), reason);
			}
			sendDenied(facade, topic, ref, reason);
		}
		valid.length = Math.max(headroom, 0);
	}
	// Enrol every topic in the batch before any prefix gate or hook awaits.
	const batchTokens = valid.map((t) => beginPendingSubscribe(userData, t, _authzSubs instanceof Set && _authzSubs.has(t)));
	const stopClosedBatch = (checkSocket = false) => {
		if (wsConnections.has(facade) && !isClosePending(facade) && !isSettledSubscriptionRegistry(_authzSubs) && (!checkSocket || !isSubscriptionSettled(facade))) return false;
		for (let i = 0; i < valid.length; i++) settlePendingSubscribe(userData, valid[i], batchTokens[i], false);
		return true;
	};
	// A topic the grant gate already denied must not reach the prefix gate or hook.
	const prefixGateResults = hasAnyPrefixSubscribeGate()
		? await Promise.all(valid.map((t, i) =>
			(authzDenied !== null && authzDenied[i])
				? { denial: null, topic: t }
				: runPrefixSubscribeGate(facade, t, 'wire-batch', reportSubscribeHookError, ALLOW_NON_ASCII_TOPICS)))
		: null;
	if (prefixGateResults !== null && stopClosedBatch(true)) return;
	const hookTopics = [];
	const hookWireTopics = prefixGateResults === null ? undefined : [];
	for (let i = 0; i < valid.length; i++) {
		if (authzDenied !== null && authzDenied[i]) continue;
		if (prefixGateResults !== null) {
			if (prefixGateResults[i].denial !== null) continue;
			hookTopics.push(prefixGateResults[i].topic);
			hookWireTopics?.push(valid[i]);
		} else {
			hookTopics.push(valid[i]);
		}
	}

	/** @type {Record<string, string> | null} */
	let batchDenials = null;
	/** @type {Array<string | null> | null} */
	let perTopicDenials = null;
	if (hookTopics.length > 0) {
		batchDenials = await runSubscribeBatchHook(wsModule, hooks, facade, hookTopics, hookWireTopics);
		if (stopClosedBatch()) return;
	}
	if (batchDenials === null && hooks.subscribe) {
		perTopicDenials = await Promise.all(valid.map((t, i) =>
			(authzDenied !== null && authzDenied[i]) || (prefixGateResults !== null && prefixGateResults[i].denial !== null)
				? Promise.resolve(null)
				: runSubscribeHook(facade, prefixGateResults !== null ? prefixGateResults[i].topic : t, t, hooks)));
		if (stopClosedBatch()) return;
	}
	_hasUserHook = _hasUserHook && hasUserSubscribeHook();

	const udSubs = userData[WS_SUBSCRIPTIONS];
	assert(udSubs instanceof Set, 'subs.shape-batch', null);

	// Resume-on-subscribe (batch): gap-fill every recover-tagged topic that
	// passed the gates in one resume-hook call, before the subscribe loop.
	/** @type {Record<string, number> | null} */
	let recoverSeqs = null;
	/** @type {Record<string, number> | null} */
	let recoverEpochs = null;
	/** @type {Record<string, string> | null} */
	let capDenied = null;
	// Recovery barrier for the batch cutover: one live-frame buffer per
	// recovered topic, opened before the shared resume await and flushed
	// per topic after that topic subscribes (see the single-subscribe
	// path). Empty behind a synchronous resume.
	let batchCapture = null;
	let batchCovered;
	const explicitRecover = msg.recover && typeof msg.recover === 'object' ? msg.recover : null;
	const deferred = msg.recover === undefined && ref !== null ? kept : null;
	if (explicitRecover !== null || deferred !== null) {
		/** @type {Set<string> | null} */
		let plannedNew = null;
		for (let i = 0; i < valid.length; i++) {
			const t = valid[i];
			const held = udSubs instanceof Set && udSubs.has(t);
			const hookTopic = prefixGateResults !== null ? prefixGateResults[i].topic : t;
			// The revocation check reads the gate FRESH, not from the pre-await
			// `_wireAuthz` snapshot. `subscribeAuth.enabled` is runtime-mutable
			// via platform.authorizeWireSubscribe() and latches false->true, so
			// a gate armed while this batch was parked in its hook leaves the
			// snapshot reading "off" - and this call serves REPLAY HISTORY. The
			// landing below reads it fresh too; a stale snapshot here disclosed
			// a topic's history and then denied the subscription in the same
			// frame. Both halves read the way the landing reads them: `armed`
			// fresh, `hasUserHook` the frame's reading as long as the app still
			// exports a hook. Without one the topic needs a server grant.
			const denial = (authzDenied !== null && authzDenied[i] ? 'FORBIDDEN' : null)
				?? (prefixGateResults !== null ? prefixGateResults[i].denial : null)
				?? (recoverIsRevoked({ held: held && heldLandingWouldAck(userData, t, batchTokens[i]) && (!wireSubscribeArmed(subscribeAuth.enabled, userData) || (_hasUserHook && !subscribeAuth.strict) || heldSubscribeIsAuthorized(userData, t, batchTokens[i])), wireAuthz: wireSubscribeArmed(subscribeAuth.enabled, userData) && (subscribeAuth.strict || !_hasUserHook), cancelled: isPendingSubscribeCancelled(userData, t, batchTokens[i]), topic: t }) ? 'FORBIDDEN' : null)
				?? (batchDenials !== null ? (batchDenials[hookTopic] ?? null) : (perTopicDenials !== null ? perTopicDenials[i] : null));
			if (denial !== null) continue;
		const alreadyPlanned = !held && plannedNew !== null && plannedNew.has(t);
		if (!alreadyPlanned) {
			if (exceedsSubscriptionCap({ held, size: udSubs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION, adding: plannedNew !== null ? plannedNew.size : 0 })) {
				if (capDenied === null) capDenied = Object.create(null);
				capDenied[t] = 'RATE_LIMITED';
				continue;
			}
			if (!held) {
				if (plannedNew === null) plannedNew = new Set();
				plannedNew.add(t);
			}
		}
			const rec = explicitRecover !== null ? explicitRecover[t] : deferred.get(t);
			if (wantsRecover({ hasResumeHook: wsModule.resume, recover: rec })) {
				if (recoverSeqs === null) recoverSeqs = {};
				recoverSeqs[t] = rec.offset;
				if (Number.isInteger(rec.epoch)) {
					if (recoverEpochs === null) recoverEpochs = {};
					recoverEpochs[t] = rec.epoch;
				}
			}
		}
		if (recoverSeqs !== null && wsModule.resume) {
			batchCapture = beginResumeCapture(Object.keys(recoverSeqs), facade);
			try {
				batchCovered = await wsModule.resume(facade, {
					sessionId: userData[WS_SESSION_ID],
					lastSeenSeqs: recoverSeqs,
					lastSeenEpochs: recoverEpochs || undefined,
					platform: userData[WS_PLATFORM]
				});
			} catch (err) {
				batchCapture.failed = true;
				reportRecoverHookError(err);
			}
			// Honor only a per-topic map: a bare number would apply one floor to
			// every topic and could skip a lagging one.
			if (typeof batchCovered !== 'object') batchCovered = undefined;
			if (stopClosedBatch()) {
				if (batchCapture) discardResumeCapture(batchCapture);
				return;
			}
			_hasUserHook = _hasUserHook && hasUserSubscribeHook();
		}
	}

	let pendingCohortJoins = null;
	let subscribed = 0;
	const fanout = deliveryAuthorization.begin();
	try {
		for (let i = 0; i < valid.length; i++) {
			const topic = valid[i];
			const held = udSubs.has(topic);
			const hookTopic = prefixGateResults !== null ? prefixGateResults[i].topic : topic;
			const denial = (authzDenied?.[i] ? 'FORBIDDEN' : null)
				?? (prefixGateResults !== null ? prefixGateResults[i].denial : null)
				?? (batchDenials !== null
					? (batchDenials[hookTopic] ?? null)
					: (perTopicDenials !== null ? perTopicDenials[i] : null))
				?? (deniesWireSubscribeLanding({ armed: wireSubscribeArmed(subscribeAuth.enabled, userData), hasUserHook: _hasUserHook && !subscribeAuth.strict, held: held && heldSubscribeIsAuthorized(userData, topic, batchTokens[i]), topic }) ? 'FORBIDDEN' : null)
				?? (recoverSeqs !== null && capDenied !== null ? (capDenied[topic] ?? null) : null);
			if (denial !== null) {
				if (authzDenied?.[i]) noticeUngrantedSubscribe(subscribeAuth.enabled, workerData?.startupNotices);
				// Refused for capacity after the hook admitted it: no membership,
				// but state the hook may have set up.
				const capped = !held && capDenied !== null && capDenied[topic] === denial;
				if (settleDeniedSubscribe(userData, topic, batchTokens[i], held || capped) === 'deny-unwind') {
					unwindRevokedMembership(facade, topic);
					runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: userData[WS_PLATFORM] });
				}
				if (kept !== null) handBack.push([topic, denial]);
				sendDenied(facade, topic, ref, denial);
				continue;
			}
			if (held) {
				const heldVerdict = settleHeldSubscribe(userData, topic, batchTokens[i]);
				if (heldVerdict === 'ack') {
					if (batchCapture && flushResumeTopic(batchCapture, topic, coveredSeqFor(batchCovered, topic))) break;
					sendSubscribed(facade, topic, ref);
					continue;
				}
				if (heldVerdict === 'deny-unwind') {
					unwindRevokedMembership(facade, topic);
					runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: userData[WS_PLATFORM] });
				}
				sendDenied(facade, topic, ref, 'FORBIDDEN');
				continue;
			}
			if (exceedsSubscriptionCap({ held, size: udSubs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
				if (settleDeniedSubscribe(userData, topic, batchTokens[i], true) === 'deny-unwind') {
					runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: userData[WS_PLATFORM] });
				}
				if (kept !== null) handBack.push([topic, 'RATE_LIMITED']);
				sendDenied(facade, topic, ref, 'RATE_LIMITED');
				continue;
			}
			if (!landPendingSubscribe(facade, userData, topic, batchTokens[i])) {
				sendDenied(facade, topic, ref, 'FORBIDDEN');
				continue;
			}
			try {
				subscribeRecorded(facade, udSubs, topic);
			} catch {
				counters.closedWsAborts++;
				continue;
			}
			addWireSubscription(udSubs, topic, ref, subscribeAuth.strict);
			subscribed++;
			// A close here ends the connection, so the topics after this one
			// have nobody to ack and nothing to flush to. Stop the loop; the
			// discard below still closes their buffers, and it reads no socket.
			if (batchCapture) {
				if (flushResumeTopic(batchCapture, topic, coveredSeqFor(batchCovered, topic))) break;
			}
			const sharedEntry = resolveSharedTopicOnSubscribe(topic);
			if (sharedEntry !== undefined) {
				if (userData[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
					(pendingCohortJoins ??= []).push({ topic, entry: sharedEntry });
				} else joinSharedCohort(facade, userData, topic, sharedEntry);
			}
			sendSubscribed(facade, topic, ref);
		}
		if (pendingCohortJoins !== null && wsConnections.has(facade) && !isClosePending(facade) && !isSettledSubscriptionRegistry(userData[WS_SUBSCRIPTIONS])) {
			joinSharedCohortsBatch(facade, userData, pendingCohortJoins);
		}
	} finally {
		deliveryAuthorization.finish(fanout);
	}
	if (batchCapture) discardResumeCapture(batchCapture);
	// An earlier entry may have recovered and joined a topic that a later entry
	// was asked to retry. Its next subscribe must not replay that offset again.
	for (const [topic, reason] of handBack) {
		if (recoverSeqs !== null && Object.hasOwn(recoverSeqs, topic) && udSubs.has(topic)) continue;
		returnDeferredRecover(topic, kept.get(topic), reason);
	}
	if (wsDebug) console.log('[svelte-adapter-ws/runtime.websocket] subscribe-batch count=%d', subscribed);
}

/**
 * The whole-session `resume` frame (compat carrier; resume-on-subscribe is
 * the reference mechanism).
 * @param {import('ws').WebSocket} rawWs
 * @param {any} facade
 * @param {any} userData
 * @param {any} msg
 */
async function handleWholeSessionResume(rawWs, facade, userData, msg) {
	const lastSeenEpochs = (msg.lastSeenEpochs && typeof msg.lastSeenEpochs === 'object')
		? msg.lastSeenEpochs
		: undefined;
	/** @type {string[]} */
	let unanswered = [];
	if (wsModule.resume) {
		const authorized = authorizeResumeTopics({
			ud: userData,
			seqs: msg.lastSeenSeqs,
			epochs: lastSeenEpochs,
			allowNonAscii: ALLOW_NON_ASCII_TOPICS,
			allowSystem: ALLOW_SYSTEM_TOPIC_SUBSCRIBE,
			authorizationInForce: wireSubscribeArmed(subscribeAuth.enabled, userData) || Boolean(wsModule.subscribe) || Boolean(wsModule.subscribeBatch)
		});
		for (const [topic, reason] of authorized.refused) {
			if (sendControl(facade, replayDeniedFrame(topic, reason)) === CONTROL_GONE) return;
		}
		if (Object.keys(authorized.seqs).length > 0) {
			if (exceedsPendingResumeCap({ pending: userData[WS_PENDING_RESUMES] ?? 0, max: MAX_PENDING_RESUMES_PER_CONNECTION })) {
				try { facade.end(1013, 'Too many concurrent resumes'); } catch { counters.closedWsAborts++; }
				return;
			}
			userData[WS_PENDING_RESUMES] = (userData[WS_PENDING_RESUMES] ?? 0) + 1;
			try {
				// Awaited so per-topic replay completes before the `resumed` ack
				// tells the client to switch to live mode.
				await wsModule.resume(facade, {
					sessionId: msg.sessionId,
					lastSeenSeqs: authorized.seqs,
					lastSeenEpochs: authorized.epochs,
					platform: userData[WS_PLATFORM]
				});
			} catch (err) {
				reportResumeHookError(err);
				unanswered = Object.keys(authorized.seqs);
			} finally {
				const prev = userData[WS_PENDING_RESUMES];
				userData[WS_PENDING_RESUMES] = typeof prev === 'number' && prev > 0 ? prev - 1 : 0;
			}
		}
	}
	if (!wsConnections.has(facade) || isClosePending(facade) || isSettledSubscriptionRegistry(userData[WS_SUBSCRIPTIONS])) return;
	for (const topic of unanswered) {
		if (sendControl(facade, replayTruncatedFrame(topic)) === CONTROL_GONE) return;
	}
	sendControl(facade, resumedFrame(msg.ref));
	if (wsDebug) console.log('[svelte-adapter-ws/runtime.websocket] resume sessionRef=%s', privateValueMetadata(msg.sessionId, 'session').ref);
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {any} facade
 * @param {any} userData
 * @param {number} code
 * @param {Buffer} reason
 */
function closeConnection(rawWs, facade, userData, code, reason) {
	markSocketClosed(facade);
	deliveryAuthorization.closed(facade);
	skippedEvents.closed(facade);
	const reasonBuf = reason || Buffer.alloc(0);
	const reasonAB = reasonBuf.buffer.slice(reasonBuf.byteOffset, reasonBuf.byteOffset + reasonBuf.byteLength);
	messageAdmission.close(facade);
	loopHold.closed(facade);
	const subscriptionSlot = userData[WS_SUBSCRIPTIONS];
	const subs = isSet(subscriptionSlot) ? subscriptionSlot : new Set();
	// Reject pending requests, clearing timers first; delete-then-reject so a
	// reply racing the close cannot double-settle.
	const pending = userData[WS_PENDING_REQUESTS];
	if (pending && pending.size > 0) {
		for (const entry of pending.values()) {
			(entry.cancelTimer ?? clearTimer)(entry.timer);
			try {
				entry.reject(new Error(adapterErrorMessage(
					ADAPTER_ERROR_IDS.REQUEST_CLOSED,
					entry.status !== 2 && !entry.held
						? REQUEST_CLOSED_DETAIL.UNANSWERED
						: REQUEST_CLOSED_DETAIL.NEVER_SENT
				)));
			} catch { /* listener threw */ }
		}
		pending.clear();
	}
	const stats = userData[WS_STATS];
	const closePlatform = userData[WS_PLATFORM];
	// The app close hook fires only for a connection whose open completed
	// (an attribution refusal never opened).
	if (userData[WS_SESSION_ID] !== undefined && wsModule.close != null) {
		const recovery = deliveryAuthorization.isRecoveryClose(facade) ? { recovery: true } : undefined;
		const ctx = stats
			? {
				code,
				message: reasonAB,
				leave: code === LEAVE_CLOSE_CODE,
				...recovery,
				platform: closePlatform,
				subscriptions: subs,
				id: userData[WS_SESSION_ID],
				duration: Math.round(monotonicNow() - stats.openedAt),
				messagesIn: stats.messagesIn,
				messagesOut: stats.messagesOut,
				bytesIn: stats.bytesIn,
				bytesOut: stats.bytesOut
			}
			: { code, message: reasonAB, leave: code === LEAVE_CLOSE_CODE, ...recovery, platform: closePlatform, subscriptions: subs };
		const outer = counters.closeHookSocket;
		counters.closeHookSocket = rawWs;
		try { runCloseHook(wsModule, facade, ctx); }
		finally { counters.closeHookSocket = outer; }
	}
	// Leave the live set FIRST, before any other release. Everything below is
	// teardown that reads userData and touches no connection set, but it is
	// unguarded: one throw anywhere in it used to skip the removal and stand
	// the connection in `wsConnections` forever. A stranded entry is not a
	// leak that stays still - every publish walk keeps visiting a dead socket,
	// and its topics keep counting toward the auditor's summed bookkeeping
	// while the accountant has already released them, which reports as a
	// subscription-ledger mismatch that no membership explains. Removal owes
	// nothing to the steps below, so it goes where nothing can skip it.
	wsConnections.delete(facade);
	// Removal observers run in the accounting below and can publish. The live
	// capability counts must not include this connection by then.
	capCounts.adjust(userData[WS_CAPS], null);
	releaseConnectionPermitFor(rawWs);
	Reflect.set(userData, WS_CAPS, undefined);
	accountClosedLogicalSubscriptions(subs);
	const lease = userData[WS_LEASE];
	if (lease) {
		if (lease.saturationTick === counters.leaseSaturationTick && lease.saturation > 0) {
			counters.leaseSaturationWindowSum = Math.max(0, counters.leaseSaturationWindowSum - lease.saturation);
			lease.saturation = 0;
		}
		Reflect.set(userData, WS_LEASE, undefined);
	}
	detachWireStates(facade, userData);
	Reflect.set(userData, WS_TOPIC_IDS, undefined);
	// Release each shared-topic wire-id reference this connection held so
	// the server-wide id table reclaims a topic on its last cohort leave.
	// The topic registry drops the cohort subscriptions themselves below.
	const sharedCohorts = userData[WS_SHARED_COHORTS];
	// Emptied once released, so nothing that still holds the userData can
	// release a reference twice.
	if (sharedCohorts) { for (const t of sharedCohorts) { releaseSharedWireId(t); pruneSharedTopic(t); } sharedCohorts.clear(); }
	releaseSharedJsonCohorts(userData);
	userData[WS_ANNOUNCED_SHARED_IDS]?.clear();
	Reflect.set(userData, WS_ANNOUNCED_SHARED_IDS, undefined);
	unregisterSocket(rawWs);
	wsWrappers.delete(rawWs);
	if (wsDebug) console.log('[svelte-adapter-ws/runtime.websocket] close code=%d connections=%d', code, wsConnections.size);
}

// - Authenticate preflight endpoint ------------------------------------------

// Body size cap for the authenticate endpoint. Most requests have no body at
// all - the hook reads cookies from the Cookie header - so a small cap makes a
// malicious payload cheap to refuse.
const AUTH_BODY_LIMIT = 64 * 1024;

/** The authenticate endpoint's path, or null when the app exports no hook. */
export const AUTH_ENDPOINT = typeof wsModule.authenticate === 'function' ? WS_AUTH_PATH : null;

/**
 * Handle the authenticate POST at WS_AUTH_PATH as a normal HTTP exchange so
 * session cookies refresh via a standard Set-Cookie. Returns true when the
 * request was handled here.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 * @param {string} pathname
 * @param {{ aborted: boolean, signal?: import('../utils/request-signal.js').RequestAbort | null, cancelResponse?: (() => void) | null, finishBody?: (() => Promise<boolean>) | null }} state the request edge's own abort flag
 * @returns {boolean}
 */
export function tryAuthenticateRoute(req, res, pathname, state) {
	if (AUTH_ENDPOINT === null || pathname !== AUTH_ENDPOINT) return false;
	if (req.method !== 'POST') {
		// Its own 405 rather than send405, because the Allow value here is POST
		// alone. HEAD lands here too; node drops the payload.
		endText(res, 405, { allow: 'POST', 'content-type': 'text/plain' }, 'Method Not Allowed');
		return true;
	}

	// Repeated header lines are merged per header class. A repeated framing /
	// identity header is refused outright: this door reads the Origin and hands
	// the whole header set to a credential check, and neither can be given one
	// of two possible readings.
	/** @type {Record<string, string>} */
	const headers = {};
	const ambiguousAuthHeader = collectRequestHeaders(req.rawHeaders, headers);
	if (ambiguousAuthHeader !== null) {
		send400(res, isFramingHeader(ambiguousAuthHeader));
		return true;
	}

	const direct = req.socket?.remoteAddress || '';
	const effective = resolveTransportAddress(req.socket, direct);
	const directPeerTrusted = isTrustedProxyPeer(direct, effective);
	// CSRF defense FIRST, the limiter after: metering rejected origins would
	// let hostile cross-site traffic behind a shared NAT consume the
	// legitimate clients' whole authentication budget.
	if (!isAuthOriginAccepted(headers, {
		directPeerTrusted,
		allowedOrigins: ALLOWED_ORIGINS,
		pinnedOrigin,
		hostHeader: host_header,
		protocolHeader: protocol_header,
		portHeader: port_header,
		isTls: is_tls,
		hasUpgradeHook: false
	}, AUTH_PATH_REQUIRE_ORIGIN)) {
		endText(res, 403, { 'content-type': 'text/plain' }, 'Origin not allowed');
		return true;
	}

	const clientIp = resolveClientIp(effective, headers, direct);
	if (authPathRateLimiter.exceeded(clientIp, now())) {
		// The preflight door has its own reason: a 429 here never reached the
		// upgrade gate, and folding it into ip_rate_limit would hide which door
		// an attack is hitting.
		mUpgradeRejected?.inc({ reason: 'auth_rate_limit' });
		// About one limiter window, jittered so the clients behind one
		// address do not all come back in the same second.
		const retryAfter = jitterRetryAfter(Math.ceil(wsOptions.authPathRateLimitWindow ?? 10), 0.5);
		endText(res, 429, { 'retry-after': String(retryAfter), 'content-type': 'text/plain' }, 'Too many authentication requests');
		return true;
	}

	// `get_origin` derives the base origin from the Host (and the configured
	// PROTOCOL / HOST / PORT headers) when ORIGIN is unset, and THROWS on a
	// value it cannot make an origin out of - any Host value that is not an
	// authority, or a configured proxy header's value that is not a host, port
	// or scheme. Refused before any body is read, as the admin route refuses it.
	let baseOrigin;
	try {
		baseOrigin = pinnedOrigin || get_origin(headers, directPeerTrusted);
	} catch {
		send400(res);
		return true;
	}

	const authBodyLimit = bodyLimitFor('POST', req.url || WS_AUTH_PATH, AUTH_BODY_LIMIT);
	const contentLength = parseInt(headers['content-length'], 10);
	if (!isNaN(contentLength) && contentLength > authBodyLimit) {
		discardRefusedBody(req);
		send413(res);
		return true;
	}

	// The body streams into the Request under the cap. The stream pulls once
	// on its own as soon as it starts, which takes whatever node has read off
	// the socket - a body within the cap usually arrives whole in that read -
	// and the rest follows as the hook reads it. A hook that reads past the
	// cap rejects with PayloadTooLargeError, answered 413 below.
	const body = readBody(req, authBodyLimit, state, res);
	// The path and, when there is one, the query: a bare trailing `?` names no
	// query, so it is not carried into the URL the hook sees.
	const target = req.url || WS_AUTH_PATH;
	const queryAt = target.indexOf('?');
	const query = queryAt === -1 ? '' : target.slice(queryAt + 1);
	const url = query ? pathname + '?' + query : pathname;

	// A base origin that satisfied the protocol and port checks can still build
	// a URL the WHATWG parser refuses (a Host carrying a space), and a header
	// value the Headers constructor rejects throws here too; createCookies
	// throws when handed no usable URL. All of them are the client's to fix.
	/** @type {Request} */
	let request;
	/** @type {ReturnType<typeof createCookies>} */
	let cookies;
	const controller = openRequestSignal(res, state, true);
	try {
		request = createRequest(baseOrigin + url, {
			method: 'POST',
			headers,
			body,
			// @ts-expect-error node accepts half-duplex request bodies
			duplex: 'half'
		}, controller);
		cookies = createCookies(headers['cookie'], request.url);
	} catch {
		closeRequestSignal(controller);
		send400(res);
		return true;
	}

	const authRequestId = resolveRequestId(headers['x-request-id']) || randomUuid();
	const authPlatform = Object.create(platform);
	authPlatform.requestId = authRequestId;
	const event = {
		request,
		headers,
		cookies,
		url,
		remoteAddress: clientIp,
		getClientAddress: () => clientIp,
		platform: authPlatform
	};

	/** @param {any} [span] the active tracing span, or null without a provider */
	const authenticate = (span = null) => Promise.resolve()
		.then(() => wsModule.authenticate(event))
		.then(async (result) => {
			if (state.aborted) { discardResponseBody(result); return; }

			if (result === false) {
				if (state.finishBody && !await state.finishBody()) return;
				const outCookies = cookies._serialize();
				if (outCookies.length > 0) {
					/** @type {Array<[string, string | string[]]>} */
					const outHeaders = [['content-type', 'text/plain'], ['set-cookie', outCookies], ['content-length', '12']];
					stageHeaders(res, outHeaders);
					res.writeHead(401);
					res.end('Unauthorized');
					releaseHttpReadIfFull(res);
				} else {
					endText(res, 401, { 'content-type': 'text/plain' }, 'Unauthorized');
				}
				return;
			}

			if (result instanceof Response) {
				try { assertResponseStatus(result.status); }
				catch (error) { discardResponseBody(result); throw error; }
				// A body writes the length it has, as uWS derives it from the
				// body it is handed; a bodyless answer follows bodylessLength's
				// rule. Cookies set through `cookies.set()` are merged in, so
				// both APIs work together.
				let buf = null;
				if (!statusAllowsBody(result.status)) discardResponseBody(result);
				else if (result.body) buf = await readResponseBytes(result.body, state);
				if (state.aborted) return;
				if (state.finishBody && !await state.finishBody()) return;
				/** @type {Array<[string, string | Buffer | Array<string | Buffer>]>} */
				const outHeaders = [];
				const nominated = responseConnectionHeaders(result.headers);
				for (const [hk, hv] of result.headers) {
					if (hk === 'set-cookie' || hk === 'content-length' || hk === 'date' || isResponseHopHeader(hk, nominated)) continue;
					outHeaders.push([hk, responseHeaderBytes(hv)]);
				}
				const outCookies = [
					...(nominated?.has('set-cookie') ? [] : result.headers.getSetCookie().map(responseHeaderBytes)),
					...cookies._serialize()
				];
				if (outCookies.length > 0) outHeaders.push(['set-cookie', outCookies]);
				const length = buf ? buf.byteLength : bodylessLength(result.status, responseContentLength(result.headers), false);
				if (length !== null) outHeaders.push(['content-length', String(length)]);
				// Staged before the status, so a refused header reaches the 500
				// below with nothing committed; a status node cannot write is
				// refused before anything is staged.
				stageHeaders(res, outHeaders);
				res.writeHead(result.status);
				markShortHttpStatus(res);
				if (buf) res.end(buf);
				else res.end();
				releaseHttpReadIfFull(res);
				return;
			}

			if (state.finishBody && !await state.finishBody()) return;
			// Implicit success: 204 No Content with any Set-Cookie headers.
			const outCookies = cookies._serialize();
			// Staged like the relayed Response, which spells a name or value past
			// ASCII as its UTF-8 bytes. A value node refuses throws out to the 500
			// below with nothing staged.
			if (outCookies.length > 0) stageHeaders(res, [['set-cookie', outCookies]]);
			res.writeHead(204);
			res.end();
			releaseHttpReadIfFull(res);
		})
		.catch((err) => {
			recordTraceException(span, err);
			if (state.aborted) return;
			if (isPayloadTooLargeError(err)) {
				send413(res);
				return;
			}
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.authenticate',
				event: 'runtime.authenticate.failed',
				severity: 'error',
				dataClass: 'application',
				message: 'The WebSocket authentication endpoint failed.',
				attributes: { requestId: authRequestId, error: diagnosticError(err) }
			});
			send500(res, authRequestId);
		});
	const result = tracingEnabled ? traceHttp('adapter.http.websocket-authenticate', res, {
		kind: 'server',
		parent: incomingTraceContext(headers, directPeerTrusted),
		attributes: {
			'http.request.method': 'POST',
			'network.protocol.name': 'http'
		}
	}, authenticate) : authenticate(null);
	const done = () => closeRequestSignal(controller);
	const escaped = (error) => settleEscapedRequest(res, state, 'authenticate.request-escaped', error, done);
	void result.then(done, escaped);
	return true;
}

let initFired = false;
/**
 * Fire the app's init hook once, awaited, before readiness commits.
 * @param {any} workerData
 * @param {Int32Array} [shared]
 */
export async function fireInitOnce(workerData = null, shared) {
	if (initFired) return;
	if (typeof wsModule.init === 'function') {
		await runInitHook(async () => {
			try {
				await wsModule.init({ platform, workerData });
				initFired = true;
			}
			catch (error) {
				if (lifecycleState() === 'starting') deliveryAuthorization.reset();
				throw error;
			}
		});
	}
	if (lifecycleState() !== 'starting') return;
	noticeOpenSubscribe({
		handlers: wsModule,
		armed: subscribeAuth.enabled,
		stated: wsOptions.wireSubscribeStated === true,
		shared
	});
	if (!(admission.maxConnections > 0) &&
		(!shared || Atomics.compareExchange(shared, 1, 0, 1) === 0)) {
		emitOperationalEvent({
			source: 'svelte-adapter-ws',
			component: 'runtime.connection',
			event: 'runtime.connection.unbounded',
			severity: 'warn',
			dataClass: 'operational',
			message: 'WebSocket connections have no per-worker limit. Set websocket.upgradeAdmission.maxConnections to bound open sockets and pending upgrades.',
			attributes: {}
		});
	}
	initFired = true;
}

/** @returns {string} the configured WebSocket path (for the 426 route) */
export function wsPath() {
	return WS_PATH;
}

/**
 * The paths the realtime routes answer exactly as spelled: the auth path, the
 * waiting-room pages, and the WebSocket path while an admission ceiling
 * answers its GETs. Without a ceiling the path's pages are the application's,
 * and so are their data requests and any spelling that resolves onto it.
 *
 * @returns {string[]}
 */
export function exactPaths() {
	/** @type {string[]} */
	const paths = [];
	if (AUTH_ENDPOINT !== null) paths.push(AUTH_ENDPOINT);
	if (WAITING_ROOM !== null) paths.push(WAITING_ROOM.admitCheckPath, WAITING_ROOM.path);
	if (ADMISSION_ARMED) paths.push(WS_PATH);
	return paths;
}

/**
 * The response shape the shared refusal writers speak, over a node response.
 * The HTTP routes below answer through the same sendWaitingRoomPage() the
 * upgrade path uses, so a holding page is byte-identical whichever door it
 * came through.
 *
 * @param {import('node:http').ServerResponse} res
 */
function httpRefusalResponse(res) {
	let status = 200;
	let statusText = 'OK';
	// Null-prototype: header names arrive lowercased from a writer, and a name
	// like `__proto__` assigned into a plain object hits Object.prototype's
	// setter - the write lands nowhere, the key never appears among the own
	// properties, and nothing throws, so the header is dropped in silence.
	// `normalizeStaticHeaders` takes the same precaution for the same reason:
	// `__proto__` is a valid field-name token, so no name check refuses it and
	// only a null-prototype accumulator carries it.
	/** @type {Record<string, string>} */
	const headers = Object.create(null);
	const facade = {
		cork(fn) { fn(); return facade; },
		writeStatus(statusLine) {
			const line = String(statusLine);
			const space = line.indexOf(' ');
			status = Number.parseInt(line, 10) || 200;
			statusText = space === -1 ? '' : line.slice(space + 1);
			return facade;
		},
		writeHeader(name, value) { headers[String(name).toLowerCase()] = String(value); return facade; },
		end(body) {
			const text = body == null ? '' : String(body);
			// uWS derives a length from the body handed to end(), so this
			// facade fills one in too: without it node answers chunked where
			// the family answers with a length, and a HEAD carries no size at
			// all. Never on a status defined to carry no body, and never over a
			// length the writer set for itself.
			if (
				headers['content-length'] === undefined &&
				status >= 200 && status !== 204 && status !== 304
			) headers['content-length'] = String(Buffer.byteLength(text));
			// A renderer's header node refuses throws here, before anything
			// is committed, and is answered with the plain 500 the other lanes
			// give a refused header rather than left without an answer.
			// A Trailer is framing this writer owns: node refuses one on an
			// answer framed by its length.
			try {
				stageHeaders(res, Object.entries(headers).filter(([name]) => name !== 'trailer'));
			} catch {
				send500(res);
				return facade;
			}
			res.writeHead(status, statusText || undefined);
			// As bytes: node writes the header block together with a string body
			// in the body's encoding, which would encode a header value that
			// stageHeaders already spelled as its UTF-8 bytes a second time.
			res.end(Buffer.from(text));
			releaseHttpReadIfFull(res);
			return facade;
		}
	};
	return facade;
}

/**
 * The GET answer on the WebSocket path, for a request the upgrade listener did
 * not take.
 *
 * An ATTEMPTED upgrade among those - a key without the rest of the handshake,
 * or a websocket Upgrade with no key - is a handshake no one could complete,
 * and is refused 400 as the upgrade listener refuses the rest of the
 * malformed set, with or without a ceiling.
 *
 * A plain GET is a browser NAVIGATION. With an admission ceiling enabled the
 * two doors have to negotiate a full gate identically: below capacity it is
 * the ordinary upgrade-required hint, at capacity it is the holding page (or
 * the accessible 503 when the room is opted out) for an HTML navigation and
 * the bare 503 for everything else. Without one it, and an upgrade to another
 * protocol, goes on to the application.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 * @param {string} pathname
 * @param {string} search - the query string including its leading '?', or ''
 * @returns {boolean} true when the request was answered here
 */
export function serveWsPathGet(req, res, pathname, search) {
	if (isWebSocketUpgradeAttempt(readRawHandshake(req.rawHeaders))) {
		// The native route selects a 24-byte key even without the Upgrade
		// headers node requires before dispatching its upgrade event.
		// Its refusal belongs to upgrade metrics, while shorter keys stay
		// on the ordinary HTTP route and retain HTTP completion metrics.
		const onWebSocketRoute = takesWebSocketRoute(req, WS_PATH);
		if (onWebSocketRoute) {
			if (hUpgradeDuration !== undefined) upgradeTimings.set(req.socket, { started: monotonicNow() });
		}
		if (scanRawFraming(req.rawHeaders) !== null) {
			noteUpgradeRejection(undefined, 'ambiguous_framing', req);
			if (wsDebug) debugUpgradeRefusedEarly(req, 400, 'ambiguous_framing');
			if (onWebSocketRoute) observeUpgradeOutcome(req.socket, 'rejected');
			send400(res, true);
			return true;
		}
		noteUpgradeRejection(undefined, 'malformed_handshake', req);
		if (wsDebug) debugUpgradeRefusedEarly(req, 400, 'malformed_handshake');
		if (onWebSocketRoute) observeUpgradeOutcome(req.socket, 'rejected');
		send400(res);
		return true;
	}
	if (!ADMISSION_ARMED) return false;
	// Siege answers this navigation the same way the upgrade door answers the
	// handshake behind it; without the posture test a sieged server would hand
	// a browser 'upgrade required' and then refuse the upgrade it just asked
	// for. At normal and elevated the live gate stays the source of truth.
	if (postureLevel() !== 'siege' && admission.hasCapacity()) {
		if (scanRawFraming(req.rawHeaders) !== null) {
			send400(res, true);
			return true;
		}
		// Node adds no `close` to a Connection field of ours, and would keep the connection.
		endText(res, 426, { upgrade: 'websocket', connection: res.shouldKeepAlive ? 'Upgrade' : 'Upgrade, close', 'content-type': 'text/plain' }, 'WebSocket upgrade required');
		return true;
	}
	if (negotiateRejection(headerValue(req, 'accept'), headerValue(req, 'upgrade')) === 'html') {
		if (WAITING_ROOM !== null) {
			// The same page the refusal path serves: no seeded count, the first
			// poll fills it in.
			sendWaitingRoomPage(httpRefusalResponse(res), WAITING_ROOM.renderResponse(
				undefined,
				createWaitingRoomRequest(waitingRoomRequestFacade(req, pathname, search.slice(1)))
			));
			return true;
		}
		reportRefusedNavigation();
		sendWaitingRoomPage(httpRefusalResponse(res), {
			body: buildAccessibleCapacityRefusalPage(),
			lang: 'en',
			dir: 'ltr',
			headers: [['retry-after', String(refusalRetryAfter())]],
			varyAcceptLanguage: false
		}, '503 Service Unavailable');
		return true;
	}
	if (scanRawFraming(req.rawHeaders) !== null) {
		send400(res, true);
		return true;
	}
	reportRefusedNavigation();
	endText(res, 503, { 'content-type': 'text/plain', 'retry-after': String(refusalRetryAfter()) }, 'Server is at upgrade capacity, please retry');
	return true;
}

/** Says which limit answers 503 to somebody who opens the WebSocket path in a browser. */
function reportRefusedNavigation() {
	const level = postureLevel();
	if (level === 'siege') refusedUpgrades.siege();
	else if (admission.connectionHeadroom === 0) refusedUpgrades.connection_capacity();
	else if (admission.maxConcurrent > 0 && admission.inFlight >= admission.maxConcurrent) refusedUpgrades.over_capacity();
	else refusedUpgrades.deferred_overflow();
}

/**
 * The waiting room's own two GET routes: the capacity poll the holding page
 * calls, and direct navigation to the page itself. Both are read-only - the
 * poll probes capacity via `hasCapacity()` and never acquires - so polling can
 * never consume a gate slot. Returns true when the request was answered here.
 *
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 * @param {string} pathname
 * @param {string} search - the query string including its leading '?', or ''
 * @returns {boolean}
 */
export function tryWaitingRoomRoute(req, res, pathname, search) {
	if (WAITING_ROOM === null) return false;
	if (pathname === WAITING_ROOM.admitCheckPath) {
		pollCounter.record(now());
		// Siege never admits a reload into a full gate: it always reports busy,
		// even while the live gate has free slots. At normal and elevated
		// `hasCapacity()` stays the source of truth, so the poll only ever ADDS
		// the siege always-202 gate - it never admits a client the real gate
		// would reject.
		if (postureLevel() !== 'siege' && admission.hasCapacity()) {
			endText(res, 200, { 'content-type': 'application/json', 'cache-control': 'no-store' }, '{"admit":true}');
			return true;
		}
		const queueDepth = pollCounter.depth(now());
		const estimatedSeconds = WAITING_ROOM.estimateSeconds(queueDepth);
		// Widen the poll cadence under siege so a packed room thins its own
		// retry rate; normal and elevated keep the configured interval. The
		// client honours what is served here, so this is the only lever on it.
		const pollAfterMs = postureLevel() === 'siege'
			? WAITING_ROOM.pollIntervalMs * 2
			: WAITING_ROOM.pollIntervalMs;
		// 202 rather than 503 so the poll itself is never read as a failed or
		// rate-limited upgrade: it holds no socket and stays distinguishable
		// in logs.
		endText(res, 202, { 'content-type': 'application/json', 'cache-control': 'no-store' },
			'{"admit":false,"queueDepth":' + queueDepth +
			',"estimatedSeconds":' + estimatedSeconds +
			',"pollAfterMs":' + pollAfterMs + '}'
		);
		return true;
	}
	if (pathname === WAITING_ROOM.path) {
		sendWaitingRoomPage(httpRefusalResponse(res), WAITING_ROOM.renderResponse(
			pollCounter.depth(now()),
			createWaitingRoomRequest(waitingRoomRequestFacade(req, pathname, search.slice(1)))
		));
		return true;
	}
	return false;
}

let socketsDraining = false;
/** @type {Set<import('ws').WebSocket>} */
const closingSockets = new Set();

/** Re-arm socket admission when a closed handler starts a new lifecycle. */
export function resetSocketDrain() {
	socketsDraining = false;
	closingSockets.clear();
}

/**
 * Managed WebSocket drain: `http.close()` never completes while a socket is
 * open and live sockets keep working after it, so shutdown closes them
 * itself. With a dispersal window the reconnect advisory scatters the herd
 * and closes each socket with 1001; without one every socket is closed
 * directly. Sockets that ignore the close frame past the deadline are
 * terminated.
 *
 * @param {{ dispersalMs: number, deadlineMs: number, pollMs?: number, signal?: AbortSignal | null }} opts
 *   `signal` is the shutdown budget shared with every other phase: once it
 *   aborts the wait ends at once and the holdouts are terminated, so this drain
 *   spends what the budget has left rather than a window of its own.
 * @returns {Promise<void>}
 */
export async function drainSockets({ dispersalMs, deadlineMs, pollMs = 50, signal = null }) {
	socketsDraining = true;
	if (wsConnections.size === 0 && closingSockets.size === 0) return;
	if (dispersalMs > 0 && wsConnections.size > 0) {
		platform.adviseReconnect({ windowMs: dispersalMs, close: false });
	}
	for (const facade of [...wsConnections]) {
		try { deliveryAuthorization.end(facade, 1001, 'Server shutting down'); } catch { /* already gone */ }
	}
	// Wait for the close handshakes to land, bounded by the deadline; then
	// terminate whatever is still holding a socket open. The poll timer stays
	// referenced: once the last socket closes it can be the only handle left,
	// and an unreferenced one would let the process exit with the shutdown
	// still pending.
	const start = monotonicNow();
	while ((wsConnections.size > 0 || closingSockets.size > 0) && !(signal && signal.aborted) && monotonicNow() - start < deadlineMs) {
		await new Promise((resolve) => { setTimer(resolve, pollMs); });
	}
	for (const facade of [...wsConnections]) {
		try { /** @type {any} */ (facade).close(); } catch { /* already gone */ }
	}
	for (const rawWs of [...closingSockets]) {
		try { rawWs.terminate(); } catch { /* already gone */ }
	}
	closingSockets.clear();
}
