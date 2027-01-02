// The base `platform` object exposed to SvelteKit as `event.platform` and to
// every WebSocket hook. Same surface as the family's native tier; JSON is the
// delivery tier here, with the binary wire lanes delegating to it until the
// 0x03 path lands. Per-request and per-connection platforms are created with
// `Object.create(platform)` so getters stay live and keys installed by
// sibling packages reach every clone through the prototype chain.

// Substituted by the adapter's build step; free identifiers until then.
/* global WS_OPTIONS */
import { runtimeVersionInfo } from '../version-info.js';
import { hasSendMethod, checkSendFilter, snapshotBatchEntries } from '../utils/publish-options.js';
import {
	WS_ATTRIBUTION, WS_CAPS, WS_COALESCED, WS_PENDING_REQUESTS, WS_PLATFORM,
	WS_SYNC_TOPIC_EPOCH, WS_TOPIC_IDS, WS_PUBLISH_GRANT, WS_REVOKED_UNSUBSCRIBE, WS_COHORT_JOIN, WS_COHORT_LEAVE, WS_RELEASE_MEMBERSHIP, WS_SUBSCRIPTIONS,
	answerEarlyRequests, beginPendingSubscribe, pendingSubscribeTotal, beginSubscribeCheck, endSubscribeCheck, settlePendingSubscribe,
	settleHeldSubscribe, membershipUnconfirmed, observableSubscriptions, settleDeniedSubscribe, landPendingSubscribe, unwindRevokedMembership,
	tombstonePendingSubscribe, releaseDerivedSubscriptions,
	addLogicalSubscription, confirmServerGrant, recheckWireSubscriptions, removeLogicalSubscription, requiresObserverMembership, isSettledSubscriptionRegistry, isSubscriptionSettled, hasMatchingPrefixSubscribeGate, runPrefixSubscribeGate, askHookAlone, joinedByServer, leaveDirect, reportsClosed
} from '../utils/ws-symbols.js';
import {
	MAX_COALESCED_KEYS_PER_CONNECTION, MAX_PENDING_REQUESTS_PER_CONNECTION,
	MAX_SUBSCRIPTIONS_PER_CONNECTION
} from '../utils/caps.js';
import {
	deniesUngrantedObserve, exceedsSubscriptionCap, hasAuthorizingSubscribeHook, readSubscribeHooks, canSubscribeImmediately, wireSubscribeArmed
} from '../utils/subscribe-policy.js';
import { isValidWireTopic, createTopicHelperCache, detachName } from '../utils/topic.js';
import { subscribeRecorded, unsubscribeRecorded, receivesTopic } from '../utils/subscription-topics.js';
import { containFilterRejection } from '../utils/callback-result.js';
import { noteRefusedSubscribe, noticeUnheldSnapshot } from '../utils/open-subscribe-notice.js';
import { createDeliveryObserver } from '../utils/delivery-observer.js';
import { commitOf, PublishCommit } from '../utils/publish-commit.js';
import { createPrepareSend, keepText, sharedPayload } from '../utils/prepared-send.js';
import { sendWireRetirement } from '../utils/wire-retirement.js';
import { WS_RELAY_WATCH } from '../utils/relay-watch.js';
import { runSubscribeHook as runSingleHook, runSubscribeBatchHook } from '../utils/subscribe-hook-runner.js';
import {
	completeSerializedEnvelope, finishGameEnvelope, envelopeData, createHlc, stampSeqValue,
	resolveEntrySeq, readCommitHook, readBatchCommitHook, runBatchEntryCommits, throwCommitErrors, reportBatchCommits, settleBatchCommits,
	resolveSendSeq, resolveReceivedSeq, assertStampableSeq, prepareBatchPublications, snapshotPublicationEntries, captureDeferredBodies, deferredBodies,
	overrideTopicEpoch, topicEpochValue, mintTopicEpoch,
	WS_REPLAY_AUTHORITY, replayAuthority, advertiseReplayAuthority
} from '../utils/epoch.js';
import { parentPort, workerData } from 'node:worker_threads';
import { isUint8Array, isNativeError } from 'node:util/types';
import { collapseByCoalesceKey, CoalescedQueue, drainCoalesced, drainCoalescedEntry, supersededCoalesced } from '../utils/backpressure.js';
import { readAssertionCounts, assert, fatal } from '../utils/assertions.js';
import { now, monotonicNow, processMonotonicNow, randomFloat, randomU32, randomUuid, randomBytes, setTimer, clearTimer } from '../runtime.js';
import { createCoarseTimingWheel } from '../utils/timing-wheel.js';
import { trace, resolveTraceContext } from '../tracing.js';
import { ADAPTER_ERROR_IDS, REQUEST_CLOSED_DETAIL, adapterConsoleLine, adapterErrorMessage } from '../error-registry.js';
import { emitOperationalEvent, diagnosticError } from '../diagnostic.js';
import { privateValueMetadata } from '../utils/observability-privacy.js';
import { reportSubscribeHookError } from '../utils/hook-failure-diagnostic.js';
import { wsModule } from '../ws-handler-bridge.js';
import { metricsRegistry } from '../metrics-bridge.js';
import { deliveryAuthorization, deliveryAuthorizationArmed, skippedEvents } from './delivery-authorization.js';
import { transportDrained } from './ws-drain-observer.js';
import { registerRequest, requestSendFailureDetail, requestTimeoutMs, reserveRequestRef } from '../utils/request-outcome.js';
import { metricsSnapshot } from './metrics-snapshot.js';
import { validateMetricsRegistry, createMetricRegistry, isBuiltInMetricsRegistry, hasBuiltInUserMetrics, assertMetricsReady, replaceBuiltInMetrics } from '../utils/metrics.js';
import { binaryOnly, codecDeclinesWire, codecDeclinesWireBatch, lateWireEnvelope, wireFrame } from './wire-envelope.js';
import { readPublishEpoch, resolvePublishEpoch, resolveSendEpoch, isReplayGenerationEpoch } from '../replay-generation.js';
import { isClosePending } from '../utils/close-frame.js';
import { noticeSubscribeLoop } from '../utils/subscribe-loop-notice.js';
import { sendControl } from './control-egress.js';
import { WIRE_ID_BATCH_CAP, evictUnsubscribedTopicWireIds, buildBinaryGenerationFrame, validateSchemaVersion, WIRE_NO_SEQ_CAP, buildBinaryFrame } from '../wire.js';
import { GAP_EVENT, isGapNotice, mistakesGapNotice } from '../utils/gap-notice.js';
import { capCounts, captureResumeFrame, counters, divergenceDiagnostics, hasRetiredRelaySequence, maxSeenSeq, originStreams, pressureListeners, pressureSnapshot, publishRateListeners, recordOriginStream, recordSeen, recordStampedSeen, relayAttach, resumeBuffers, sharedTopics, sharedTopicPrefixes, streamTracking, subscribeAuth, topicSeqs, wsConnections, wsWrappers } from './state.js';
import { envelopePrefix } from './envelope-cache.js';
import { createSharedTopicEntry, registerSharedCodecPrefixes, matchSharedTopicPrefix, joinSharedCohort, leaveSharedCohort } from './cohort.js';
import { createRelayWireEncoding } from './relay-wire-encoding.js';
import { batchEnvelopeFor, snapshotBatchedEvents } from './batch-envelope.js';
import { BATCH_FRAME_WARN_BYTES, warnLargeBatchFrame } from './pressure-metrics.js';
import { admitSharedTopic } from './shared-topic-admission.js';
import { MAX_SHARED_TOPICS, sharedCohortRefs, sharedJsonCohortRefs, sharedTopicAvailable, reportSharedTopicsFull, getSharedWireId } from './shared-wire-id.js';
import { seqBound } from './seq-bound.js';
import { egressGate, resolvePublishTenant, admitPublishEgress, admitTopicEgress, admitTenantEgress, chargePublishEgress, chargeDirectEgress, binaryFrameChargeBytes, envelopeWireBytes, markAdmitted, rememberPreparedBody, preparedBatchBody, admittedByBatch } from './egress-budget.js';
import { ensureWireId, ensureWireState, wireStatePoisoned, poisonWireState, hasPoisonedWireCap } from './wire-state.js';
import { receiveRelayed, workerRelay } from '../utils/worker-relay.js';
import { CODEC_FAILED, createWireWalkJsonCheck, deliverStatelessWireFanout, deliverStatefulWireBatch, encodeContained, encodedVersion, encodeStatelessWirePayload, statefulWireData } from './wire-fanout.js';
import { registerWireCodec as _registerWireCodec, getWireCodec } from './codec-registry.js';
import { batchRelay, batchRelayCoalesced, relayBatched, relayWatch } from './relay.js';
import {
	assertClusterSequenceAuthority, assertClusterSequenceAuthorityValues,
	assertBatchSequenceAuthority, assertBatchEntrySequenceAuthority
} from './cluster-sequence-policy.js';

// The relay receive half's token, passed as an argument to publishWire and
// compared by identity. Module-private on purpose: it is never exported, never
// placed on any object a caller can reach, and never used as a property key,
// so there is nothing to name and nothing to answer. What it gates is every
// origin-side guard at once - the cluster sequence-authority rule, the seq
// value check, the egress decision, the publish counter, the stamp and the
// relay decision - because a sibling worker already did all of them for this
// frame.
const RELAY_RECEIVE = Symbol('adapter-ws.relay-receive');
const relayEncoding = createRelayWireEncoding(wsConnections, wireStatePoisoned);
const jsonSubscribers = (topic) => numSubscribers(topic + '\0json');
const emptyTopic = (topic) => numSubscribers(topic) === 0;
const wireReaders = {
	prepare: prepareSharedTopic, empty: emptyTopic, json: jsonSubscribers,
	walkNeedsJson: createWireWalkJsonCheck({
		connections: wsConnections, members: (topic) => new OpenSubscribers(topic), capCounts, sharedTopics,
		jsonRefs: sharedJsonCohortRefs, hasPoisoned: hasPoisonedWireCap, isPoisoned: wireStatePoisoned
	})
};
const sharedSubscribers = { numSubscribers };

function promoteSharedTopic(topic, capability) {
	const entry = createSharedTopicEntry(topic, capability);
	sharedTopics.set(topic, entry);
	for (const rawWs of subscribersOf(topic) ?? []) {
		if (rawWs.readyState !== OPEN) continue;
		const ws = wsWrappers.get(rawWs);
		if (!ws) continue;
		let ud;
		try { ud = ws.getUserData(); } catch { continue; }
		if (!receivesTopic(ud[WS_SUBSCRIPTIONS], topic)) continue;
		joinSharedCohort(ws, ud, topic, entry);
	}
	return entry;
}

// The open sockets of one topic, as the delivery walk visits them. A
// generator in its place costs about twice as much per socket.
class OpenSubscribers {
	constructor(topic) { this.raw = (subscribersOf(topic) ?? []).values(); }
	[Symbol.iterator]() { return this; }
	next() {
		for (;;) {
			const step = this.raw.next();
			if (step.done) return step;
			const ws = step.value.readyState === OPEN ? wsWrappers.get(step.value) : undefined;
			if (ws) return { done: false, value: ws };
		}
	}
}

function prepareSharedTopic(topic, capability, mayPromote = true) {
	const entry = sharedTopics.get(topic);
	if (entry !== undefined || sharedTopics.size >= MAX_SHARED_TOPICS || !mayPromote) return entry;
	if (sharedSubscribers.numSubscribers(topic) === 0 || !sharedTopicAvailable(sharedTopics, topic, sharedSubscribers, sharedCohortRefs)) return undefined;
	return promoteSharedTopic(topic, capability);
}

// An earlier uncohorted subscriber must still get first-publish migration.
export function resolveSharedTopicOnSubscribe(topic) {
	let entry = sharedTopics.get(topic);
	if (entry !== undefined) return entry;
	if (sharedTopicPrefixes.length === 0) return undefined;
	const capability = matchSharedTopicPrefix(sharedTopicPrefixes, topic);
	if (capability === null) return undefined;
	if (numSubscribers(topic) !== 1) return undefined;
	if (!sharedTopicAvailable(sharedTopics, topic, sharedSubscribers, sharedCohortRefs)) return undefined;
	entry = createSharedTopicEntry(topic, capability);
	sharedTopics.set(topic, entry);
	return entry;
}
const PUBLISH_PREPARED = Symbol();
const WIRE_BATCH_PREPARED = Symbol();
import { GAME_FANOUT_CAP, GAME_FANOUT_SCHEMA_VERSION, encodeGameCompact, prepareGamePublish, assertGameLaneClusterSafe, gameRoomUsesJson, markGameRoomJson, gameDeliveryReceipt } from './game-ingress.js';
import { publishShared } from './ws-facade.js';
import { allSockets, countedSubscriber, numSubscribers, subscribedTopics, subscribersOf, topicRegistryVersion } from './topic-registry.js';
import { WS_COMPRESSION_ON, ALLOW_NON_ASCII_TOPICS, wsDebug } from './config.js';
import { bumpOut, statsEnabled } from './conn-stats.js';
import { isWarmupRequest } from './warmup-registry.js';
import { runUnsubscribeHook } from '../utils/unsubscribe-hook.js';

function logWirePublish(topic, event, payloadBytes) {
	console.log('[svelte-adapter-ws/runtime.websocket] publishWire topicRef=%s eventRef=%s payloadBytes=%d',
		privateValueMetadata(topic, 'topic').ref,
		privateValueMetadata(event, 'event').ref, payloadBytes);
}

const OPEN = 1;

const deliveryObserver = createDeliveryObserver();
export { deliveryObserver };

// Whether the transport took a frame of the latest walk, for the settlement of
// a delivery observer. A walk that only sheds has reached its sockets as well.
let walkAccepted = false;

// Fan-out accepts either the raw socket or its facade.
function excludedRecipient(ws, topic) {
	const raw = ws?._raw;
	return countedSubscriber(raw && wsWrappers.get(raw) === ws ? raw : ws, topic);
}

const requestTimeouts = createCoarseTimingWheel({ tickMs: 250, slots: 256, exactThresholdMs: 500 });


/**
 * Whether the app ships its own subscribe authorization (a side-effect-only
 * plugin hook does not count).
 */
function hasUserSubscribeHook(hooks = wsModule) {
	return hasAuthorizingSubscribeHook(hooks);
}

/**
 * Acknowledge a subscribe with the topic's current generation, so a later
 * resume can detect a reset seq space.
 * @param {any} facade @param {string} topic @param {number | string | null} ref
 */
function sendSubscribed(facade, topic, ref) {
	try { answerEarlyRequests(facade.getUserData(), topic); } catch { /* the socket has closed */ }
	if (ref === null) return;
	let epoch = topicEpochValue(topic);
	// A per-topic authority that throws must not withhold the ack.
	try { epoch = facade.getUserData()[WS_PLATFORM].topicEpoch(topic); } catch { /* the built-in one answers */ }
	sendControl(facade, JSON.stringify({ type: 'subscribed', topic, ref, epoch }));
}

/** @param {any} facade @param {string} topic @param {number | string | null} ref @param {string} reason */
function sendSubscribeDenied(facade, topic, ref, reason) {
	// Server code put the connection into this group: the page reads it.
	if (ref !== null && joinedByServer(facade.getUserData(), topic)) return sendSubscribed(facade, topic, ref);
	noteRefusedSubscribe(facade);
	if (ref === null) return;
	sendControl(facade, JSON.stringify({ type: 'subscribe-denied', topic: typeof topic === 'string' ? topic : '', ref, reason }));
}
/**
 * Run the user's single-topic `subscribe` hook without consulting prefix gates
 * or `subscribeBatch` (used by both `runUserSubscribeGate` and batch fallback).
 * @param {object} facade
 * @param {string} topic
 * @param {string} [wireTopic]
 * @param {true} [authorizationOnly]
 * @returns {Promise<string | null>}
 */
function runSubscribeHook(facade, topic, wireTopic, hooks) {
	return runSingleHook(wsModule, hooks, facade, topic, wireTopic);
}

/**
 * Run any registered prefix subscribe gate first, then the user's
 * subscribe-hook chain for one topic: subscribeBatch wins when exported, else
 * subscribe.
 * @param {object} facade
 * @param {string} topic
 * @param {'wire' | 'wire-batch' | 'platform' | 'check' | 'observer'} [lane]
 * @returns {Promise<string | null>}
 */
async function runUserSubscribeGate(facade, topic, lane = 'wire', hooks = readSubscribeHooks(wsModule)) {
	let hookTopic = topic;
	if (hasMatchingPrefixSubscribeGate(topic)) {
		const allowNonAscii = lane === 'platform' || lane === 'check' ? true : ALLOW_NON_ASCII_TOPICS;
		const prefixResult = await runPrefixSubscribeGate(facade, topic, lane, reportSubscribeHookError, allowNonAscii);
		if (prefixResult.denial !== null) return prefixResult.denial;
		if (isSubscriptionSettled(facade)) return 'FORBIDDEN';
		hookTopic = prefixResult.topic;
	}
	const authorizationOnly = lane === 'observer' ? true : undefined;
	// `subscribe` waits a turn for the answer of the batch hook. A batch hook that asks about its
	// own topic needs one too: it would run inside itself until the stack is full.
	if (hooks.subscribeBatch) await null;
	const batchDenials = await runSubscribeBatchHook(wsModule, hooks, facade, [hookTopic], hookTopic === topic ? undefined : [topic], authorizationOnly);
	if (batchDenials !== null) return batchDenials[hookTopic] ?? null;
	return await runSingleHook(wsModule, hooks, facade, hookTopic, topic, authorizationOnly);
}

/**
 * Deliver one prepared frame to every open member of a cohort topic. The
 * cohort walk sends the same bytes to every member: the shared id makes
 * the binary frame identical, and the envelope was identical already.
 * @param {string} cohort
 * @param {string | Uint8Array} frame
 * @param {boolean} binary
 * @param {boolean} compress
 * @returns {boolean} whether a live subscriber was reached, its send shed or not
 */
function fanOutCohort(cohort, frame, binary, compress, logicalTopic) {
	const subscribers = subscribersOf(cohort);
	if (!subscribers) return false;
	deliveryAuthorization.checkSize(frame, logicalTopic);
	let reached = false;
	let cache = null;
	const shared = { frame: null };
	for (const rawWs of subscribers) {
		if (rawWs.readyState !== OPEN) continue;
		const facade = wsWrappers.get(rawWs);
		if (!facade) continue;
		try {
			if (deliveryAuthorizationArmed) {
				if (deliveryAuthorization.send(facade, frame, binary, compress, logicalTopic, cache ??= deliveryAuthorization.cache(), null, logicalTopic) !== 2) walkAccepted = true;
			} else if (publishShared(facade, frame, binary, compress, shared) !== 2) walkAccepted = true;
			reached = true;
		} catch {
			counters.closedWsAborts++;
		}
	}
	return reached;
}

// A fan-out walk reports whether the topic had a live subscriber. That is the
// answer the family's native publish gives, what the outcome hook classifies
// and what a publish call returns. A subscriber whose send was shed past the
// backpressure ceiling was reached; one whose send threw was not, and is
// charged a closed-socket abort. No walk charges a per-connection counter:
// `messagesOut` and `bytesOut` count direct sends only, so a subscriber's
// close context reads the same on every adapter for the same traffic.

/**
 * Deliver one text envelope to every live subscriber of `topic`, excluding at
 * most one connection (matched as facade or raw socket). Sheds per-socket past
 * the backpressure ceiling exactly like a direct send.
 *
 * @param {string} topic
 * @param {string} envelope
 * @param {object | null} excludeWs
 * @param {boolean} compress
 * @returns {boolean} whether a live subscriber was reached, its send shed or not
 */
function fanOut(topic, envelope, excludeWs, compress, cache = null) {
	const subscribers = subscribersOf(topic);
	if (!subscribers) return false;
	if (!deliveryAuthorizationArmed && !deliveryObserver.armed) {
		deliveryAuthorization.checkSize(envelope, topic);
		let reached = false;
		const shared = { frame: null };
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== OPEN) continue;
			const facade = wsWrappers.get(rawWs);
			if (excludeWs !== null && (rawWs === excludeWs || facade === excludeWs)) continue;
			if (!facade) continue;
			try {
				deliveryAuthorizationArmed
					? deliveryAuthorization.send(facade, envelope, false, compress, null, cache ??= deliveryAuthorization.cache(), null, topic)
					: publishShared(facade, envelope, false, compress, shared);
				reached = true;
			} catch {
				counters.closedWsAborts++;
			}
		}
		return reached;
	}
	return fanOutAuthorized(subscribers, topic, envelope, excludeWs, compress, cache);
}

function fanOutTopic(subscribers, topic, envelope, compress) {
	if (!deliveryAuthorizationArmed) {
		deliveryAuthorization.checkSize(envelope, topic);
		let reached = false;
		let cache = null;
		const shared = { frame: null };
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== OPEN) continue;
			const facade = wsWrappers.get(rawWs);
			if (!facade) continue;
			try {
				deliveryAuthorizationArmed
					? deliveryAuthorization.send(facade, envelope, false, compress, null, cache ??= deliveryAuthorization.cache(), null, topic)
					: publishShared(facade, envelope, false, compress, shared);
				reached = true;
			} catch {
				counters.closedWsAborts++;
			}
		}
		return reached;
	}
	return fanOutAuthorized(subscribers, topic, envelope, null, compress);
}

/**
 * `fanOut` for a frame of the event `__realtime.gap`, which leaves out a client
 * that takes a gap notice for an event of the app.
 * @param {string} topic @param {string} envelope @param {boolean} compress @param {any} [cache]
 */
function fanOutGapNotice(topic, envelope, compress, cache = null) {
	const subscribers = subscribersOf(topic);
	return subscribers !== null && fanOutAuthorized(subscribers, topic, envelope, null, compress, cache, isGapNotice(topic, envelope));
}

function fanOutAuthorized(subscribers, topic, envelope, excludeWs, compress, cache = null, notice = false) {
	const operation = deliveryAuthorization.begin();
	try {
		let reached = false;
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== OPEN) continue;
			const facade = wsWrappers.get(rawWs);
			if (excludeWs !== null && (rawWs === excludeWs || facade === excludeWs)) continue;
			if (!facade) continue;
			try {
				// It counts as reached, so nobody publishes again for a page that is left out.
				if (notice && mistakesGapNotice(/** @type {any} */ (facade).getUserData())) { reached = true; continue; }
				if (deliveryAuthorization.send(facade, envelope, false, compress, null, cache ??= deliveryAuthorization.cache(), null, topic) !== 2) walkAccepted = true;
				reached = true;
			} catch {
				counters.closedWsAborts++;
			}
		}
		return reached;
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

/**
 * Send the JSON envelope a direct wire send falls back to, built only when a
 * connection takes it: a frame the codec carries never serializes the JSON
 * form at all.
 *
 * @param {object} ws
 * @param {any} ud
 * @param {string} topic
 * @param {string} event
 * @param {unknown} data
 * @param {number | bigint | null} seq
 * @param {boolean} compress
 * @returns {number}
 */
function sendDirectJson(ws, ud, topic, event, data, seq, compress, epoch, body, shared) {
	const json = shared?.text ?? keepText(shared, completeSerializedEnvelope(body ?? (envelopePrefix(topic, event) + envelopeData(data)), seq, null, epoch), shared && deliveryAuthorization.cache());
	let result;
	try { result = deliveryAuthorization.send(ws, json, false, compress, null, shared ? shared.cache : null); } catch { counters.closedWsAborts++; return 2; }
	if (result !== 2) bumpOut(ud, json);
	return result;
}

/**
 * One send on a publish walk. A thrown send is a socket that closed under
 * the walk; it counts as an abort and reports false.
 *
 * @param {object} facade
 * @param {string | Uint8Array} value
 * @param {boolean} binary
 * @param {boolean} compress
 * @param {{ frame: Buffer | null }} publication
 * @param {string | null} [topic]
 * @param {object | null} [cache]
 * @returns {boolean}
 */
function walkSend(facade, value, binary, compress, publication, topic, cache = null) {
	try {
		const status = deliveryAuthorizationArmed
			? deliveryAuthorization.send(facade, value, binary, compress, binary ? topic : null, cache, null, topic)
			: publishShared(facade, value, binary, compress, publication);
		if (status !== 2) walkAccepted = true;
		return true;
	} catch {
		counters.closedWsAborts++;
		return false;
	}
}

/**
 * Publish one event to a topic's local subscribers, stamping the topic seq.
 *
 * @param {string} topic
 * @param {string} event
 * @param {unknown} [data]
 * @param {{ relay?: boolean, seq?: boolean | number, compress?: boolean, jitterMs?: number } | undefined} [options]
 * @returns {boolean}
 */
/**
 * Wire bytes for one text envelope across `recipients`, or 0 while the byte
 * dimension is unarmed so the hot path never pays the UTF-8 length walk when
 * the account only counts messages rather than bytes. See `envelopeWireBytes`.
 *
 * @param {string} envelope
 * @param {number} recipients
 * @returns {number}
 */
function chargeableBytes(envelope, recipients) {
	return envelopeWireBytes(envelope, recipients, egressGate.bytesArmed);
}

/**
 * The whole-batch egress decision, taken before any entry is stamped or sent.
 *
 * Every topic in the batch admits its own share, and every tenant admits ONCE
 * against the pooled weight of the topics it owns here - asking per topic
 * against a window nothing has charged yet would let a batch spanning N topics
 * of one tenant pass N times against the same allowance. One refusal refuses
 * the whole batch, so this budget never delivers a prefix and refuses the
 * tail.
 *
 * `sharedRecipients` is the recipient count every entry shares (the all-see-all
 * fast path dispatches on one topic); pass null to read each topic's own count.
 *
 * @param {Array<{ topic: string }>} messages
 * @param {number | null} sharedRecipients
 * @returns {boolean}
 */
function admitBatchEgress(messages, sharedRecipients) {
	/** @type {Map<string, number>} */
	const perTopic = new Map();
	for (let i = 0; i < messages.length; i++) {
		perTopic.set(messages[i].topic, (perTopic.get(messages[i].topic) || 0) + 1);
	}
	/** @type {Map<string, { m: number, d: number, topic: string }> | null} */
	const perTenant = egressGate.tenantArmed ? new Map() : null;
	for (const [t, c] of perTopic) {
		const recipients = sharedRecipients === null ? numSubscribers(t) : sharedRecipients;
		const deliveries = c * recipients;
		if (!admitTopicEgress(t, c, deliveries)) return false;
		if (perTenant === null) continue;
		const ten = resolvePublishTenant(t);
		if (ten === null) continue;
		const agg = perTenant.get(ten);
		if (agg === undefined) perTenant.set(ten, { m: c, d: deliveries, topic: t });
		else { agg.m += c; agg.d += deliveries; }
	}
	if (perTenant !== null) {
		for (const [ten, agg] of perTenant) {
			if (!admitTenantEgress(ten, agg.topic, agg.m, agg.d)) return false;
		}
	}
	return true;
}

function deferPublish(topic, event, data, options, captured, preparedBody) {
	if (admittedByBatch(options)) markAdmitted(captured);
	const body = preparedBody ?? (envelopePrefix(topic, event) + envelopeData(data));
	deliveryAuthorization.deferOperation(() => builtinPublish.call(platform, topic, event, data, captured, PUBLISH_PREPARED, body));
}

function deferPublishWire(topic, event, data, wire, options, captured, relayToken, relaySeq) {
	if (admittedByBatch(options)) markAdmitted(captured);
	rememberPreparedBody(captured, preparedBatchBody(options) ?? (envelopePrefix(topic, event) + envelopeData(data)));
	deliveryAuthorization.deferOperation(() =>
		builtinPublishWire.call(platform, topic, event, data, wire, captured, relayToken, relaySeq));
}

function finishStatefulWireBatch(relayed, onCommit, topic, event, wire, envelopes, datas, seqs, entrySeqs, compressIntent, batchEpoch) {
	const count = envelopes.length;
	/** @type {boolean | boolean[]} */
	let entryRelayed = false;
	if (relayed) {
		if (onCommit !== undefined) entryRelayed = new Array(count);
		const relayCap = wire && typeof wire.capability === 'string' && getWireCodec(wire.capability)
			? wire.capability
			: undefined;
		const relayEvent = relayCap !== undefined ? event : undefined;
		for (let i = 0; i < count; i++) {
			const committed = batchRelay(topic, envelopes[i], compressIntent, seqs[i] === 0 ? null : seqs[i], relayCap,
				relayEvent, relayCap !== undefined ? datas[i] : undefined, onCommit !== undefined, seqs[i] === 0 ? null : batchEpoch);
			if (onCommit !== undefined) /** @type {boolean[]} */ (entryRelayed)[i] = committed;
		}
	}
	if (onCommit !== undefined) reportBatchCommits(onCommit, count, datas, entrySeqs, entryRelayed);
}

function publish(topic, event, data, options, preparedToken = null, preparedBody) {
	// Read each option exactly once into a local before any validation - a
	// stateful accessor must not answer validation with one value and the
	// stamp with another.
	let seqOption;
	let epochOption = null;
	let relayOption;
	let compressOption;
	let jitterOption;
	let onCommit;
	if (options != null) {
		seqOption = options.seq;
		const proposedEpoch = resolvePublishEpoch(options.epoch);
		epochOption = proposedEpoch === null ? null
			: replayAuthority.forward?.(topic, event, data, seqOption, proposedEpoch, platform) ?? proposedEpoch;
		relayOption = options.relay;
		compressOption = options.compress;
		jitterOption = options.jitterMs;
		onCommit = options.onCommit;
	}
	if (onCommit !== undefined) onCommit = readCommitHook({ onCommit }, 'publish');
	assertClusterSequenceAuthorityValues(seqOption, relayOption);
	// The VALUE, ahead of the ceiling below. Stamping is the last step on this
	// lane, so a seq the wire cannot carry used to be answered with a plain
	// `false` while the budget was armed - indistinguishable from the ordinary
	// shed - and with the TypeError only once load dropped. A programming error
	// must not surface on a schedule set by traffic.
	assertStampableSeq(seqOption);
	return publishValidated(topic, event, data, options, seqOption, epochOption, relayOption, compressOption, jitterOption, onCommit, preparedToken, preparedBody);
}

// Only the public call above and the already validated batch snapshot enter
// here. Neither path reads mutable user options after validation.
function publishValidated(topic, event, data, options, seqOption, epochOption, relayOption, compressOption, jitterOption, onCommit, preparedToken, preparedBody) {
	if (deliveryAuthorizationArmed || deliveryObserver.armed) {
		if (deliveryAuthorization.deciding) {
			deferPublish(topic, event, data, options, {
				seq: seqOption, relay: relayOption, compress: compressOption, jitterMs: jitterOption, onCommit,
				epoch: seqOption === false || seqOption === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue)
			}, preparedToken === PUBLISH_PREPARED ? preparedBody : undefined);
			return numSubscribers(topic) > 0 || !!(parentPort && relayOption !== false);
		}
		return publishAuthorized(topic, event, data, options, seqOption, epochOption, relayOption, compressOption, jitterOption, onCommit, preparedToken, preparedBody);
	}
	const subVersion = topicRegistryVersion;
	let subscribers = subscribersOf(topic);
	const recipients = numSubscribers(topic);
	let egressTenant = null;
	if (egressGate.armed) {
		egressTenant = resolvePublishTenant(topic);
		if (!admittedByBatch(options) &&
			!admitPublishEgress(topic, egressTenant, 1, recipients)) return false;
	}
	const body = (preparedToken === PUBLISH_PREPARED ? preparedBody : undefined) ??
		(envelopePrefix(topic, event) + envelopeData(data));
	const seq = seqOption === false || seqOption === null
		? null
		: stampSeqValue(seqOption, topicSeqs, topic, seqBound);
	if (seq !== null) {
		if (typeof seqOption === 'number' || typeof seqOption === 'bigint') recordSeen(maxSeenSeq, topic, seq, seqBound);
		else recordStampedSeen(maxSeenSeq, topic, seq, seqBound);
	}
	const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
	const envelope = jitterOption == null
		? (seq === null ? body + '}' : body + ',"seq":' + seq + ',"epoch":' + epoch + '}')
		: completeSerializedEnvelope(body, seq, jitterOption, epoch);
	fatal(envelope.length > 0, 'envelope.empty', null);
	counters.publishCountWindow++;
	chargePublishEgress(topic, egressTenant, 1, recipients, envelope.length, egressGate.bytesArmed ? chargeableBytes(envelope, recipients) : envelope.length * recipients);
	const compress = WS_COMPRESSION_ON && compressOption !== false;
	if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress, epoch);
	if (topicRegistryVersion !== subVersion) subscribers = subscribersOf(topic);
	const reached = event === GAP_EVENT ? fanOutGapNotice(topic, envelope, compress) : subscribers !== null && fanOutTopic(subscribers, topic, envelope, compress);
	counters.publishOutcomeHook?.(reached);
	if (onCommit === undefined && !parentPort && !wsDebug) return reached;
	const relayed = !!(parentPort && relayOption !== false);
	let result = reached;
	if (onCommit === undefined) {
		if (relayed) {
			batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, false, epoch);
			result = true;
		}
	} else if (!relayed) {
		onCommit(commitOf(false, envelope, topic, event, seq, jitterOption, epoch));
	} else {
		const relayAdmitted = batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, true, epoch);
		onCommit(commitOf(relayAdmitted, envelope, topic, event, seq, jitterOption, epoch));
		result = true;
	}
	if (wsDebug) {
		console.log('[svelte-adapter-ws/runtime.websocket] publish topicRef=%s eventRef=%s bytes=%d delivered=%s',
			privateValueMetadata(topic, 'topic').ref,
			privateValueMetadata(event, 'event').ref,
			envelope.length, reached || relayed);
	}
	return result;
}

function publishAuthorized(topic, event, data, options, seqOption, epochOption, relayOption, compressOption, jitterOption, onCommit, preparedToken, preparedBody) {
	const operation = deliveryAuthorization.begin();
	let settlement = null;
	let accepted = false;
	try {
		let recipients = numSubscribers(topic);
		let egressTenant = null;
		if (egressGate.armed) {
			egressTenant = resolvePublishTenant(topic);
			if (!admittedByBatch(options) &&
				!admitPublishEgress(topic, egressTenant, 1, recipients)) return false;
		}
		// Asked before the stamp, so what the observer publishes cannot overtake it.
		settlement = deliveryObserver.ask(topic, event, data, recipients);
		if (settlement === false) recipients = 0;
		const hasPrepared = preparedToken === PUBLISH_PREPARED;
		const authSnap = !hasPrepared ? deliveryAuthorization.snapshot(data) : null;
		const body = (hasPrepared ? preparedBody : undefined) ??
			(envelopePrefix(topic, event) + envelopeData(data));
		const seq = stampSeqValue(seqOption, topicSeqs, topic, seqBound);
		if (seq !== null) {
			if (typeof seqOption === 'number' || typeof seqOption === 'bigint') recordSeen(maxSeenSeq, topic, seq, seqBound);
			else recordStampedSeen(maxSeenSeq, topic, seq, seqBound);
		}
		const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
		const envelope = completeSerializedEnvelope(body, seq, jitterOption, epoch);
		fatal(envelope.length > 0, 'envelope.empty', null);
		counters.publishCountWindow++;
		chargePublishEgress(topic, egressTenant, 1, recipients, envelope.length, chargeableBytes(envelope, recipients));
		const compress = WS_COMPRESSION_ON && compressOption !== false;
		let reached = false;
		if (settlement !== false) {
			if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress, epoch);
			walkAccepted = false;
			// Not fanOut: an observer that removed itself when it was asked still
			// hears what became of the event.
			const subscribers = subscribersOf(topic);
			if (subscribers) reached = fanOutAuthorized(subscribers, topic, envelope, null, compress, deliveryAuthorization.cache(envelope, topic, event, authSnap), event === GAP_EVENT && isGapNotice(topic, envelope));
			accepted = walkAccepted;
		}
		counters.publishOutcomeHook?.(reached);
		const relayed = !!(parentPort && relayOption !== false);
		let result = reached;
		if (onCommit === undefined) {
			if (relayed) {
				batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, false, epoch);
				result = true;
			}
		} else if (!relayed) {
			onCommit(commitOf(false, envelope, topic, event, seq, jitterOption, epoch));
		} else {
			const relayAdmitted = batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, true, epoch);
			onCommit(commitOf(relayAdmitted, envelope, topic, event, seq, jitterOption, epoch));
			result = true;
		}
		if (wsDebug) {
			console.log('[svelte-adapter-ws/runtime.websocket] publish topicRef=%s eventRef=%s bytes=%d delivered=%s',
				privateValueMetadata(topic, 'topic').ref,
				privateValueMetadata(event, 'event').ref,
				envelope.length, reached || relayed);
		}
		return result;
	} finally {
		if (settlement) deliveryObserver.settle(topic, settlement, accepted);
		deliveryAuthorization.finish(operation);
	}
}

/**
 * Publish one event with a binary codec: subscribers that advertised the
 * codec's capability receive the `0x03` frame, everyone else the JSON
 * envelope. Compression is OFF by default on the wire lanes.
 *
 * @param {string} topic
 * @param {string} event
 * @param {unknown} data
 * @param {{ capability: string, schemaVersion: number, encode: Function, state?: object }} wire
 * @param {{ seq?: boolean | number, relay?: boolean, compress?: boolean, excludeWs?: object } | undefined} [options]
 * @param {symbol} [relayToken] INTERNAL. The relay receive half's token,
 *   held by this module and passed by `relayPublishWire` only. Not part of
 *   the declared surface, and nothing an options object can answer: it is
 *   never a property key, so no accessor or proxy trap is ever asked for
 *   it. A value that is not the token leaves the call on the ordinary
 *   origin path. Code that has replaced this method on the platform object
 *   sees it when the relay dispatches, but such code already controls the
 *   relay path it could forge.
 * @param {number | null} [relaySeq] INTERNAL. The origin worker's stamped
 *   seq, carried verbatim. Read only when the token matches.
 * @returns {boolean}
 */
function publishWire(topic, event, data, wire, options, relayToken, relaySeq) {
	// One read per option field (see publish). Locals, no capture object.
	const seqOption = options != null ? options.seq : undefined;
	const relayOption = options != null ? options.relay : undefined;
	const compressOption = options != null ? options.compress : undefined;
	const excludeOption = options != null ? options.excludeWs : undefined;
	// The relay marker is an ARGUMENT, not a key on the options object, and
	// it is compared by identity against a token this module never hands
	// out. A marker read as a property could still be forged:
	// a caller does not have to name the key, only to pass an object that
	// answers for every key - `new Proxy({}, { get: () => null })`, or a
	// getter on a prototype - and it would then take the arm that skips the
	// authority check, the value check, the egress decision and the publish
	// counter. There is no property lookup here for such an object to
	// answer, and the origin path pays one comparison rather than a read.
	const isRelay = relayToken === RELAY_RECEIVE;
	const prepared = relayToken === WIRE_BATCH_PREPARED ? relaySeq : undefined;
	const onCommit = isRelay ? undefined : readCommitHook(options, 'publishWire');
	if (!isRelay) validateSchemaVersion(wire?.schemaVersion);
	if (!isRelay) assertClusterSequenceAuthorityValues(seqOption, relayOption);
	// And the value, before the admission below (see publish()). A relayed
	// frame carries its origin's seq, not this option, and that origin
	// already validated it.
	if (!isRelay) assertStampableSeq(seqOption);
	if (!deliveryAuthorizationArmed && !deliveryObserver.armed) {
		return publishWireNow(topic, event, data, wire, options, relaySeq, seqOption, relayOption, compressOption, excludeOption, isRelay, onCommit, prepared);
	}
	if (deliveryAuthorization.deciding) {
		deferPublishWire(topic, event, data, wire, options, {
			seq: seqOption, relay: relayOption, compress: compressOption, excludeWs: excludeOption, onCommit,
			epoch: resolvePublishEpoch(options?.epoch) ?? (isRelay || seqOption === false || seqOption === null ? null : readPublishEpoch(platform, topic, topicEpochValue))
		}, relayToken, relaySeq);
		return numSubscribers(topic) > 0 || !!(parentPort && relayOption !== false && !isRelay);
	}
	return publishWireAuthorized(topic, event, data, wire, options, relaySeq, seqOption, relayOption, compressOption, excludeOption, isRelay, onCommit, prepared);
}

function publishWireAuthorized(topic, event, data, wire, options, relaySeq, seqOption, relayOption, compressOption, excludeOption, isRelay, onCommit, prepared) {
	const observed = deliveryObserver.armed ? { settlement: null } : null;
	walkAccepted = false;
	const operation = deliveryAuthorization.begin();
	try {
		return publishWireNow(topic, event, data, wire, options, relaySeq, seqOption, relayOption, compressOption, excludeOption, isRelay, onCommit, prepared, observed);
	} finally {
		if (observed !== null) deliveryObserver.settle(topic, observed.settlement, walkAccepted);
		deliveryAuthorization.finish(operation);
	}
}

function publishWireNow(topic, event, data, wire, options, relaySeq, seqOption, relayOption, compressOption, excludeOption, isRelay, onCommit, prepared, observed = null) {
	// Egress recipients and admission, origin-side only: a relayed frame
	// was charged once on the worker that published it, and refusing it
	// here would fork the cluster's delivery. The decision runs before the
	// stamp, exactly as in publish(); an excluded socket that holds the
	// topic is not a recipient.
	let recipients = 0;
	let egressTenant = null;
	if (!isRelay) {
		recipients = numSubscribers(topic);
		if (excludeOption !== undefined && excludeOption !== null && excludedRecipient(excludeOption, topic)) recipients--;
		if (egressGate.armed) {
			egressTenant = resolvePublishTenant(topic);
			if (!admittedByBatch(options) &&
				!admitPublishEgress(topic, egressTenant, 1, recipients)) return false;
		}
	} else if (observed !== null) recipients = numSubscribers(topic);
	if (observed !== null) observed.settlement = deliveryObserver.ask(topic, event, data, recipients);
	const refused = observed !== null && observed.settlement === false;
	// Serialize before stamping so a non-JSON payload throws without consuming a seq.
	const excludeWs = excludeOption || null;
	const relayed = !isRelay && !!(parentPort && relayOption !== false);
	const prefix = envelopePrefix(topic, event);
	const declined = wire?.state && codecDeclinesWire(wire, event, data, isRelay);
	const capable = capCounts.has(wire?.capability);
	const encodes = wire && !wire.state && (capable || excludeWs !== null);
	let payload = !encodes ? null : isRelay ? relayEncoding.stateless(wire, event, data, topic)
		: prepared?.encoded ? prepared.payload : encodeStatelessWirePayload(wire, event, data);
	// The version belongs to the payload, so it is read after the encode.
	const version = prepared ? prepared.version : wire?.schemaVersion;
	const capturedBody = prepared ? prepared.body :
		deliveryAuthorizationArmed || isRelay ? preparedBatchBody(options) : undefined;
	const lazy = prepared ? capturedBody === null
		: capturedBody == null && !relayed && resumeBuffers.size === 0 &&
			(wire?.state ? capable && isRelay && !hasPoisonedWireCap(wire.capability) && capCounts.count(wire.capability) >= wsConnections.size
				: binaryOnly(wire, payload, excludeWs, topic, wireReaders));
	const body = lazy ? null : capturedBody ?? (prefix + (wire?.state ? statefulWireData(data) : envelopeData(data)));
	const requestedEpoch = resolvePublishEpoch(options?.epoch);
	// A relayed frame carries the origin worker's stamp verbatim: the
	// origin already stamped and counted this publish once, and stamping
	// again here would fork the topic's sequence per worker.
	// The coercion stays on the READ side: it is what decides the number
	// that reaches the wire, whatever the caller of the relay path passed.
	// Without it a value that is neither number nor null is stamped into
	// the envelope verbatim.
	const seq = isRelay
		? (typeof relaySeq === 'number' ? relaySeq : null)
		: stampSeqValue(seqOption, topicSeqs, topic, seqBound);
	// Track the highest observed seq for this topic. An explicit numeric
	// authority takes the monotone-max guard, because several workers can
	// issue those and they arrive here in any order; the in-memory counter
	// skips the compare and keeps the membership report. Skipped when
	// stamping is off, so a { seq: false }-only topic never enters the
	// convergence comparison at all.
	// Skipped on the relay path: relayPublish already recorded the carried
	// seq through the guard the reorder-prone receive path needs.
	if (!isRelay && seq !== null) {
		if (typeof seqOption === 'number' || typeof seqOption === 'bigint') recordSeen(maxSeenSeq, topic, seq, seqBound);
		else recordStampedSeen(maxSeenSeq, topic, seq, seqBound);
	}
	const epoch = seq == null ? null : requestedEpoch ?? (isRelay ? null : readPublishEpoch(platform, topic, topicEpochValue));
	let envelope = body === null ? null : completeSerializedEnvelope(body, seq, null, epoch);
	const missed = lazy ? prepared?.missed ?? { count: 0 } : null;
	const fallback = lazy ? lateWireEnvelope(prefix, data, seq, missed, epoch) : null;
	if (!isRelay) counters.publishCountWindow++;
	const compressIntent = compressOption === true;
	const compress = WS_COMPRESSION_ON && compressIntent;
	// A connection still gap-filling this topic (resume cutover in flight) is not
	// yet subscribed to live, so hold the JSON envelope it would receive as a
	// caps-less subscriber; it flushes on subscribe. One guarded size check.
	if (resumeBuffers.size > 0 && !refused) {
		if (envelope === null) envelope = fallback();
		if (envelope !== null) captureResumeFrame(topic, seq, envelope, compress, epoch, excludeWs);
	}
	// Cross-worker relay decision, taken once for every exit below. A codec
	// registered in the wire-codec registry relays its capability + raw
	// payload so a receiving worker with binary subscribers re-encodes
	// binary locally (relayPublishWire) instead of delivering JSON; an
	// unregistered codec relays the JSON envelope only - the registry IS
	// the opt-in. The compress INTENT (not the locally-gated value) rides
	// along so the receiver re-gates by its own compressor. Exclusion
	// stays local: the excluded socket cannot be on another worker.
	// The marker forces the decision off by itself, so a relayed frame
	// cannot be relayed onward whatever else the options say.
	const relayCap = relayed && !declined && wire && typeof wire.capability === 'string' && getWireCodec(wire.capability)
		? wire.capability
		: undefined;
	const relayEvent = relayCap !== undefined ? event : undefined;
	const relayData = relayCap !== undefined ? data : undefined;
	const commit = onCommit === undefined ? undefined : (/** @type {boolean} */ sent) => onCommit(envelope !== null
		? commitOf(sent, envelope, topic, event, seq, null, epoch)
		: new PublishCommit(sent, seq, () => envelopeData(data)));
	// Refused by the delivery observer. The other workers decide for
	// themselves, so the event goes on to them as if nobody here read it.
	if (refused) {
		if (!isRelay) chargePublishEgress(topic, egressTenant, 1, 0, envelope?.length ?? 0, 0);
		counters.publishOutcomeHook?.(false);
		let relayAdmitted = false;
		if (relayed) {
			const cap = encodes && payload == null ? undefined : relayCap;
			relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, cap, cap && relayEvent, cap && relayData, onCommit !== undefined, epoch);
		}
		commit?.(relayAdmitted);
		return relayed;
	}
	// A global decline uses the same JSON envelope on every worker.
	// A local absence of capable peers still allows binary on the relay.
	// An excluding publish that skipped the JSON form takes the walk below.
	if (declined || !wire || typeof wire.capability !== 'string' ||
		(!capCounts.has(wire.capability) && (excludeWs === null || envelope !== null))) {
		if (envelope === null && (envelope = fallback(numSubscribers(topic))) === null) {
			counters.publishOutcomeHook?.(false);
			if (!prepared && missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
			commit?.(false);
			return false;
		}
		// Every local recipient gets the JSON envelope on this exit, so the
		// charge is the envelope's UTF-8 bytes times the recipient set.
		if (!isRelay) chargePublishEgress(topic, egressTenant, 1, recipients, envelope?.length ?? 0, chargeableBytes(envelope, recipients));
		const reached = fanOut(topic, envelope, excludeWs, compress);
		// The outcome family counts the fan-outs the family's native tier
		// hands to one publish call; an excluding publish is a per-socket
		// walk there that the family never sees, so it reports none here.
		if (excludeWs === null) counters.publishOutcomeHook?.(reached);
		let relayAdmitted = false;
		if (relayed) {
			relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, relayCap, relayEvent, relayData, onCommit !== undefined, epoch);
		}
		if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
		commit?.(relayAdmitted);
		// An excluding publish is a per-connection walk on every adapter. It
		// reports the commit of a frame the codec did not decline.
		return reached || relayed || (excludeWs !== null && !declined && (payload != null || !!wire?.state));
	}
	if (!wire.state) {
		const cohortFallback = wire.shared && excludeWs === null && payload != null &&
			!admitSharedTopic(sharedTopics, topic, sharedSubscribers, sharedCohortRefs, reportSharedTopicsFull, wire.capability);
		if (cohortFallback) {
			if (envelope === null && emptyTopic(topic)) {
				// Nobody reads the frame and nothing relays or holds it, so its
				// JSON form stays unbuilt.
				if (!isRelay) chargePublishEgress(topic, egressTenant, 1, 0, binaryFrameChargeBytes(payload.length, seq ?? 0, false, 1, epoch), 0);
				counters.publishOutcomeHook?.(false);
				commit?.(false);
				return false;
			}
			payload = null;
			if (envelope === null && (envelope = fallback(numSubscribers(topic))) === null) {
				counters.publishOutcomeHook?.(false);
				if (!prepared && missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
				commit?.(false);
				return false;
			}
		}
		// Shared binary fan-out: a stateless codec marked `shared: true` fans
		// out by cohort - the byte-identical 0x03 frame to every member of
		// `topic\0bin`, the JSON envelope to every member of `topic\0json`.
		// Both cohorts are walks here (there is no native publish to hand
		// them to), so what the branch buys is the cohort bookkeeping, the
		// server-wide id announced at cohort join, and the split charge.
		// Eligible only with no sender exclusion and a payload the codec
		// accepted; an excluding or declined shared publish takes the
		// per-connection walk below. The frame is identical for every
		// binary subscriber because the topic-id is the shared id.
		if (wire.shared && excludeWs === null && payload != null) {
			// Lazy migration: the FIRST shared publish to a topic cohorts its
			// current subscribers (a one-time walk, paid once per topic), then
			// marks the topic shared so a later joiner is cohorted at
			// subscribe time instead.
			const entry = sharedTopics.get(topic) ?? promoteSharedTopic(topic, wire.capability);
			const { bin, json } = entry;
			if (envelope === null) {
				const readers = jsonSubscribers(topic);
				if (readers) envelope = fallback(readers);
			}
			const id = getSharedWireId(topic);
			const cohortNoSeq = (seq ?? 0) === 0 && capCounts.count(WIRE_NO_SEQ_CAP) >= wsConnections.size;
			// The one egress charge for this logical publish, split by
			// cohort: the binary cohort is charged its frame, everyone
			// else the envelope. The binary-cohort size is the shared wire-id
			// refcount (one reference per cohorted socket), so the split is
			// exact without a walk.
			if (!isRelay) {
				// Open sockets only: a closing one keeps its shared id until its close hook has returned.
				const binCount = Math.min(numSubscribers(bin), recipients);
				const frameBytes = binaryFrameChargeBytes(payload.length, seq ?? 0, cohortNoSeq, id, epoch);
				chargePublishEgress(topic, egressTenant, 1, recipients, envelope?.length ?? frameBytes,
					frameBytes * binCount + (envelope === null ? 0 : chargeableBytes(envelope, recipients - binCount)));
			}
			// The binary cohort exists only if a capable client joined it (its
			// announce succeeded); otherwise this shared topic currently has
			// only JSON subscribers and skips the binary fan-out entirely.
			// There is one outcome per cohort fan-out, so a publish that reaches this
			// split reports one for each cohort it publishes to. The two
			// fan-outs below are not symmetric about that: the binary one runs
			// only while some connection holds the binary cohort, the JSON one
			// after it runs whether or not anyone is on it - so an empty JSON
			// cohort still costs a fan-out and a `no_subscribers`, an empty
			// binary cohort costs neither. Note also what does NOT reach here:
			// with no live connection advertising the capability the publish
			// took the JSON fast path above, and a codec that declined the
			// frame published once on the logical topic.
			//
			// The counter is documented as the result of each fan-out handed
			// to the transport and is deliberately not a per-logical-publish
			// census (an excluding publish takes the per-socket walk and
			// reports nothing at all, and a batch reports once for the N
			// events its single frame carries). A cohort that is empty really
			// did find no subscribers, which is what `no_subscribers` says.
			// Reporting one merged outcome here would make this lane the only
			// one that answers a different question from the rest.
			let binReached = false;
			if (id !== undefined) {
				const frame = epoch !== null && seq > 0
					? buildBinaryGenerationFrame(version, id, seq, epoch, payload)
					: buildBinaryFrame(version, id, seq ?? 0, payload, undefined, cohortNoSeq);
				binReached = fanOutCohort(bin, frame, true, compress, topic);
				counters.publishOutcomeHook?.(binReached);
			}
			const jsonReached = envelope !== null && fanOutCohort(json, envelope, false, compress, topic);
			counters.publishOutcomeHook?.(jsonReached);
			// Cross-worker subscribers: each receiving worker re-derives the
			// shared codec from its registry (relayPublishWire) and runs ITS
			// OWN cohort split with its own server-wide id, so the
			// single-instance path needs no cross-worker id sharing.
			let relayAdmitted = false;
			if (relayed) {
				relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, relayCap, relayEvent, relayData, onCommit !== undefined, epoch);
			}
			if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
			commit?.(relayAdmitted);
			return isRelay ? (binReached || jsonReached) : true;
		}
		// The one egress charge for this logical publish. The walk below knows
		// which form each recipient got, so it charges what it sent; without a
		// payload everybody gets the envelope.
		const chargeWalk = isRelay ? undefined : (/** @type {number} */ binaryBytes, /** @type {number} */ jsonReaders) =>
			chargePublishEgress(topic, egressTenant, 1, recipients,
				envelope?.length ?? binaryFrameChargeBytes(payload.length, seq ?? 0, (seq ?? 0) === 0 && capCounts.count(WIRE_NO_SEQ_CAP) >= wsConnections.size, 1, epoch),
				binaryBytes + (envelope === null ? 0 : chargeableBytes(envelope, jsonReaders)));
		if (!isRelay && payload == null) chargePublishEgress(topic, egressTenant, 1, recipients, envelope.length, chargeableBytes(envelope, recipients));
		// A declined frame with no exclusion is the envelope to everyone:
		// the fan-out platform.publish runs, on the same primitive, with
		// one outcome read off its walk - on the relay path too, which took
		// no admission read. Every exit below this one is a per-connection
		// walk, which the family does not count.
		if (payload == null && excludeWs === null) {
			const reached = fanOut(topic, envelope, null, compress);
			counters.publishOutcomeHook?.(reached);
			let relayAdmitted = false;
			if (relayed) {
				relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, cohortFallback ? relayCap : undefined, cohortFallback ? relayEvent : undefined, cohortFallback ? relayData : undefined, onCommit !== undefined, epoch);
			}
			if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
			commit?.(relayAdmitted);
			return reached || relayed;
		}
		const subscribers = subscribersOf(topic);
		let delivered = false;
		if (subscribers) {
			const targets = [];
			for (const rawWs of subscribers) {
				if (rawWs.readyState !== 1) continue;
				const facade = wsWrappers.get(rawWs);
				if (facade && facade !== excludeWs && rawWs !== excludeWs) targets.push(facade);
			}
			const io = {
				schemaVersion: version,
				topic,
				envelope,
				getEnvelope: fallback && (() => envelope = fallback()), epoch,
				seq: seq ?? 0,
				excludeWs: undefined,
				connections: targets,
				cache: deliveryAuthorizationArmed ? deliveryAuthorization.cache() : null,
				ensureId: ensureWireId,
				isPoisoned: wireStatePoisoned,
				poison: poisonWireState,
				compress,
				counters,
				charge: payload == null ? undefined : chargeWalk,
				accepted: false
			};
			deliveryAuthorization.checkSize(envelope ?? payload, topic);
			delivered = deliverStatelessWireFanout(wire, payload, io);
			if (io.accepted) walkAccepted = true;
		} else if (payload != null) chargeWalk?.(0, 0);
		let relayAdmitted = false;
		if (relayed) {
			// A declined frame (null payload) declines identically on every
			// worker, so the codec carry would be dead IPC weight: relay the
			// envelope alone and let the receivers take their JSON path.
			if (payload == null) {
				relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, undefined, undefined, undefined, onCommit !== undefined, epoch);
			} else {
				relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, relayCap, relayEvent, relayData, onCommit !== undefined, epoch);
			}
		}
		if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
		commit?.(relayAdmitted);
		if (wsDebug && payload != null) logWirePublish(topic, event, payload.length);
		// The origin committed an encoded frame, whoever it reached. A declined
		// one is an ordinary publish, and a received one reports its readers.
		return isRelay || payload == null ? delivered || relayed : true;
	}
	// Stateful: encode per connection against its own codec state. The
	// charge prices the envelope across recipients - per-connection binary
	// sizes vary with codec state, and the envelope is both the JSON
	// degrade form and the stable upper-bound approximation.
	if (!isRelay) chargePublishEgress(topic, egressTenant, 1, recipients, envelope?.length ?? 0, chargeableBytes(envelope, recipients));
	const subscribers = subscribersOf(topic);
	const seqOnWire = seq ?? 0;
	let delivered = false;
	if (subscribers) {
		// Connections whose onAttach returned null (an older client that
		// negotiated the stateless schema) share one encode at
		// `wire.schemaVersion`, memoized by topic-id, so a mixed room keeps
		// the single-encode fan-out for those clients.
		let sharedPayload;
		let sharedEncoded = false;
		const report = { failure: null, connections: 0 };
		if (envelope !== null) deliveryAuthorization.checkSize(envelope, topic);
		let envelopeCache = null;
		const json = { frame: null };
		const sendFallback = (facade, caps) => {
			const value = envelope ?? fallback();
			return value !== null && walkSend(facade, value, false, compress, json, topic,
				envelopeCache ??= deliveryAuthorization.cache());
		};
		/** @type {Map<number, { payload: Uint8Array, frame: Buffer | null }> | null} */
		let sharedFrameById = null;
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== 1) continue;
			const facade = wsWrappers.get(rawWs);
			if (!facade || facade === excludeWs || rawWs === excludeWs) continue;
			let ud;
			try { ud = /** @type {any} */ (facade).getUserData(); } catch { counters.closedWsAborts++; continue; }
			const caps = ud[WS_CAPS];
			if (!caps || !caps.has(wire.capability)) {
				if (sendFallback(facade, caps)) delivered = true;
				continue;
			}
			const state = ensureWireState(facade, ud, wire);
			if (state == null) {
				// A poisoned capability is served exactly like a caps-less
				// connection: the shared JSON envelope, never binary (see
				// poisonWireState). Checked only on this null-state branch so
				// the per-connection hot path pays nothing for it.
				if (wireStatePoisoned(ud, wire.capability)) {
					if (sendFallback(facade, caps)) delivered = true;
					continue;
				}
				// Shared encode-once at the codec's baseline schema version.
				if (!sharedEncoded) {
					sharedPayload = encodeContained(wire, event, data, null, report);
					sharedEncoded = true;
				}
				if (sharedPayload === CODEC_FAILED) report.connections++;
				if (sharedPayload == null || sharedPayload === CODEC_FAILED) {
					if (sendFallback(facade, caps)) delivered = true;
					continue;
				}
				const id = ensureWireId(facade, ud, topic);
				if (id === -1) {
					// Dropped wire-id announce: the client can never resolve
					// this topic's numeric id, so binary for this capability is
					// permanently undecodable here. JSON for this frame + poison.
					poisonWireState(facade, ud, wire.capability);
					if (sendFallback(facade, caps)) delivered = true;
					continue;
				}
				if (sharedFrameById === null) sharedFrameById = new Map();
				const noSeq = seqOnWire === 0 && caps.has(WIRE_NO_SEQ_CAP);
				const key = noSeq ? -id : id;
				let frame = sharedFrameById.get(key);
				if (!frame) {
					frame = { payload: wireFrame(wire.schemaVersion, id, seqOnWire, sharedPayload, caps, epoch), frame: null };
					sharedFrameById.set(key, frame);
				}
				// A dropped shared frame needs no poisoning: the payload was
				// encoded against no per-connection state, so the client's
				// decoder stays in sync and the next frame is independent.
				if (walkSend(facade, frame.payload, true, compress, frame, topic)) delivered = true;
				continue;
			}
			// Per-connection encode against this connection's state, stamped
			// with the schema version that state negotiated.
			const payload = encodeContained(wire, event, data, state, report);
			if (payload === CODEC_FAILED) {
				poisonWireState(facade, ud, wire.capability);
				report.connections++;
			}
			if (payload == null || payload === CODEC_FAILED) {
				if (sendFallback(facade, caps)) delivered = true;
				continue;
			}
			const id = ensureWireId(facade, ud, topic);
			if (id === -1) {
				// Dropped wire-id announce (see the shared branch above). The
				// encode already advanced this connection's codec state for a
				// frame that will never be sent, and poisoning handles that
				// desync.
				poisonWireState(facade, ud, wire.capability);
				if (sendFallback(facade, caps)) delivered = true;
				continue;
			}
			let result;
			try {
				// No audience: a later frame builds on this one, so it goes out even if the reader has left.
				result = deliveryAuthorization.send(facade, wireFrame(state.schemaVersion ?? wire.schemaVersion, id, seqOnWire, payload, caps, epoch), true, compress, topic);
			} catch {
				counters.closedWsAborts++;
				continue;
			}
			delivered = true;
			// A dropped stateful frame desyncs the decoder forever (the encode
			// above already mutated this connection's dictionary); degrade the
			// capability to JSON until reconnect.
			if (result === 2) poisonWireState(facade, ud, wire.capability);
			else walkAccepted = true;
		}
		if (report.failure !== null) relayEncoding.report(wire, topic, report);
	}
	let relayAdmitted = false;
	if (relayed) {
		relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, relayCap, relayEvent, relayData, onCommit !== undefined, epoch);
	}
	if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
	commit?.(relayAdmitted);
	return isRelay ? delivered : true;
}

/**
 * Send one envelope to one connection, optionally carrying an explicit
 * replay `seq`.
 *
 * The seq is a replay authority's value - the channel a resume hook gap-fills
 * history through - so it is stamped and nothing else happens: no counter
 * advance, no max-seen record, no resume capture. This matters because
 * gap-fill replays history that is already accounted, and a second
 * accounting would move the watermarks the replay is reconstructing. Number
 * and bigint only; `false`, `null` and absent mean no seq and emit the same
 * bytes as a send without one.
 * `true` throws instead of drawing the in-memory counter, because this lane
 * has none to draw.
 *
 * @param {object} facade
 * @param {string} topic
 * @param {string} event
 * @param {unknown} [data]
 * @param {{ seq?: number | bigint | false | null, compress?: boolean } | undefined} [options]
 * @returns {number} 0 | 1 | 2
 */
function send(facade, topic, event, data, options, shared) {
	if (!isSendReceiver(facade)) return 2;
	let payload;
	let compress = WS_COMPRESSION_ON;
	// An invalid spelling throws to the caller regardless of socket state
	// rather than being collapsed into the DROPPED sentinel.
	let seq = null;
	let epochOption = null;
	if (options != null) {
		seq = resolveSendSeq(options.seq);
		epochOption = resolveSendEpoch(options.epoch);
	}
	const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
	payload = shared?.text ?? keepText(shared, completeSerializedEnvelope(envelopePrefix(topic, event) + envelopeData(data), seq, null, epoch), shared && deliveryAuthorization.cache());
	assert(payload.length > 0, 'envelope.send-empty', null);
	if (compress && options) compress = options.compress !== false;
	let result;
	deliveryAuthorization.checkSize(payload, topic);
	try {
		result = deliveryAuthorizationArmed
			? deliveryAuthorization.send(facade, payload, false, compress, null, shared ? shared.cache : null)
			: /** @type {any} */ (facade).send(payload, false, compress);
	} catch {
		// The documented tri-state collapse: a freed handle reports DROPPED so
		// callers can pattern-match without distinguishing closed from
		// backpressure-dropped.
		counters.closedWsAborts++;
		return 2;
	}
	if (statsEnabled && result !== 2) {
		try { bumpOut(/** @type {any} */ (facade).getUserData?.(), payload); } catch { /* stats lookup failed after send */ }
	}
	return result;
}

/** Whether `send` accepts this receiver. Warns once when it does not. */
function isSendReceiver(facade) {
	return wsConnections.has(facade) || hasSendMethod(facade, wsConnections);
}

/**
 * @param {object} facade
 * @param {string} event
 * @param {unknown} [data]
 * @param {{ timeoutMs?: number } | undefined} [options]
 * @param {string | null} topic
 * @returns {Promise<unknown>}
 */
function requestSocket(facade, event, data, timeoutMs, topic, deadline) {
	let userData;
	try {
		userData = /** @type {any} */ (facade).getUserData();
	} catch {
		counters.closedWsAborts++;
		return Promise.reject(new Error(adapterErrorMessage(ADAPTER_ERROR_IDS.REQUEST_CLOSED, REQUEST_CLOSED_DETAIL.NEVER_SENT)));
	}
	let pending = userData[WS_PENDING_REQUESTS];
	if (!pending) {
		pending = new Map();
		userData[WS_PENDING_REQUESTS] = pending;
	}
	if (pending.size >= MAX_PENDING_REQUESTS_PER_CONNECTION) {
		return Promise.reject(new Error(
			'pending requests exceeded ' + MAX_PENDING_REQUESTS_PER_CONNECTION + ' on this connection'
		));
	}
	const ref = reserveRequestRef(pending, counters.nextRequestRef);
	counters.nextRequestRef = ref + 1;
	return new Promise((resolve, reject) => {
		const expire = () => {
			if (pending.delete(ref)) reject(new Error(adapterErrorMessage(ADAPTER_ERROR_IDS.REQUEST_TIMEOUT)));
		};
		const timer = deadline ? null : requestTimeouts.schedule(timeoutMs, expire);
		deadline?.push(expire);
		// Reply and close can run in another module copy. Cancel on the
		// wheel that created the handle, even across that boundary.
		const entry = { resolve, reject, timer, cancelTimer: requestTimeouts.cancel, status: 2, held: false };
		const payload = registerRequest(pending, ref, entry, event, data);
		// The send outcome is recorded so the close sweep can say which side
		// of transmission the close landed on: 2 (DROPPED) means the frame
		// never reached the transport even though the call returned. A throw
		// is a closed socket: the request is settled here, at once, with the
		// detail that says nothing was sent, rather than left to its timer.
		try {
			entry.status = deliveryAuthorization.send(facade, payload, false, false, topic, null, entry);
		} catch {
			counters.closedWsAborts++;
			requestTimeouts.cancel(timer);
			pending.delete(ref);
			reject(new Error(adapterErrorMessage(ADAPTER_ERROR_IDS.REQUEST_CLOSED, requestSendFailureDetail(facade))));
			return;
		}
		if (entry.status !== 2) bumpOut(userData, payload);
	});
}

/**
 * The batched lane's fast-path detection against this worker's local
 * subscriber set, run on the origin and again on every relay receiver. One
 * shared batch frame may stand in for N per-event publishes only when every
 * interested connection holds every batch topic (all-see-all, so the one
 * frame reaches exactly the right set) AND advertised the batch capability
 * (a caps-less connection cannot decode the frame). Anything else takes the
 * per-event slow path, which is also the safe degradation for a mixed room.
 *
 * @param {string} firstTopic
 * @param {Set<string> | null} batchTopics - the distinct topics when the batch spans more than one, else null
 * @returns {boolean}
 */
function batchFastPathEligible(firstTopic, batchTopics) {
	const first = subscribersOf(firstTopic);
	let count = 0;
	if (first) {
		for (const rawWs of first) {
			if (rawWs.readyState !== OPEN) continue;
			count++;
			const facade = wsWrappers.get(rawWs);
			if (!facade) continue;
			const caps = /** @type {any} */ (facade).getUserData()[WS_CAPS];
			if (!caps?.has('batch')) return false;
		}
	}
	// Every other topic must have the same open members, including when
	// the first is empty. A count alone cannot detect disjoint rooms.
	if (batchTopics) {
		for (const topic of batchTopics) {
			if (topic === firstTopic) continue;
			let remaining = count;
			const others = subscribersOf(topic);
			if (others) {
				for (const rawWs of others) {
					if (rawWs.readyState !== OPEN) continue;
					if (!first?.has(rawWs)) return false;
					remaining--;
				}
			}
			if (remaining !== 0) return false;
		}
	}
	return true;
}

/**
 * Share a frame while all recipients still hold every topic. Serialization
 * and delivery policies can change membership after the initial check.
 * In that case select the stamped events for each remaining recipient.
 *
 * @param {Array<{ topic: string, env: string }>} events
 * @param {string} firstTopic
 * @param {Set<string> | null} batchTopics - the distinct topics when the batch spans more than one, else null
 * @param {boolean} compress
 * @param {number} [version] Membership version at admission.
 * @returns {boolean} whether the walk reached a live subscriber
 */
function deliverBatchedEnvelopes(events, firstTopic, batchTopics, compress, version = topicRegistryVersion) {
	// Walk a copy. A send can take a later recipient off just one topic, or
	// off and on again, and neither may lose or repeat an event. A serializer
	// can also have moved sockets between the rooms before this walk.
	const recipients = new Set(subscribersOf(firstTopic));
	if (batchTopics !== null && version !== topicRegistryVersion) {
		for (const topic of batchTopics) for (const rawWs of subscribersOf(topic) ?? []) recipients.add(rawWs);
	}
	const observed = events[0].settlement !== undefined;
	const envelopeFor = batchEnvelopeFor(events, batchTopics === null,
		() => ({ frame: null, authorization: deliveryAuthorization.cache() }), checkBatchFrame);
	const topicsBySocket = allSockets();
	let reached = false;
	for (const rawWs of recipients) {
		if (rawWs.readyState !== OPEN) continue;
		const facade = wsWrappers.get(rawWs);
		if (!facade) continue;
		try {
			const caps = facade.getUserData()[WS_CAPS];
			const topics = topicsBySocket.get(rawWs);
			if (!topics) continue;
			const partial = version !== topicRegistryVersion || !caps?.has('batch');
			const delivery = envelopeFor(caps, partial ? topics : null);
			if (!delivery) continue;
			const { frames, caches, parts } = delivery;
			for (let i = 0; i < frames.length; i++) {
				deliveryAuthorization.checkSize(frames[i], null);
				const status = deliveryAuthorizationArmed
					? deliveryAuthorization.send(facade, frames[i], false, compress, null, caches[i].authorization, null, parts[i])
					: publishShared(facade, frames[i], false, compress, caches[i]);
				if (observed && status !== 2) for (const entry of parts[i]) entry.accepted = true;
			}
			reached = true;
		} catch {
			counters.closedWsAborts++;
		}
	}
	return reached;
}

/** @type {string | null} */
let processIdValue = null;

// This lane never leaves the worker, so a refused input is not stamped either.
function publishObservedGame(senderWs, topic, event, data, id, captured) {
	const recipients = numSubscribers(topic) - (excludedRecipient(senderWs, topic) ? 1 : 0);
	const settlement = deliveryObserver.ask(topic, event, data, recipients);
	let sent = { seq: null, delivered: 0 };
	if (settlement === false) return sent;
	try { return sent = publishGameToRoom(senderWs, topic, event, data, id, captured); }
	finally { deliveryObserver.settle(topic, settlement, sent.delivered > 0); }
}

function captureGamePublish(senderWs, topic, event, data, id, reuseRecipients = true) {
	const prepared = prepareGamePublish(envelopePrefix(topic, event), event, data, id, false);
	let jsonTargets = null;
	if (capCounts.has(GAME_FANOUT_CAP)) {
		if (reuseRecipients) jsonTargets = [];
		const subscribers = subscribersOf(topic);
		if (subscribers) for (const raw of subscribers) {
			const ws = wsWrappers.get(raw);
			if (raw === senderWs || ws === senderWs || !ws || raw.readyState !== OPEN) continue;
			const ud = /** @type {any} */ (ws).getUserData();
			if (ud[WS_CAPS]?.has(GAME_FANOUT_CAP) && !wireStatePoisoned(ud, GAME_FANOUT_CAP) && !gameRoomUsesJson(ud, topic)) {
				prepared.payload = encodeGameCompact(event, data, id);
				jsonTargets = null;
				break;
			}
			jsonTargets?.push({ raw, ws, ud });
		}
	}
	return { ...prepared, jsonTargets };
}

function publishGameToRoom(senderWs, topic, event, data, id, prepared) {
	const operation = deliveryAuthorization.begin();
	try {
		// Egress: the sender is excluded by this lane's contract, so it is
		// deducted from the recipient set when it holds the topic. Compact
		// binary recipients are charged the envelope size too. The game lane
		// is the one publish with a socket in hand - its
		// tenant is the SENDER's frozen attribution, never the topic resolver:
		// the client relaying through this lane is the party whose budget the
		// fan-out spends.
		const recipients = excludedRecipient(/** @type {any} */ (senderWs), topic)
			? Math.max(0, numSubscribers(topic) - 1)
			: numSubscribers(topic);
		let egressTenant = null;
		if (egressGate.armed) {
			if (egressGate.account !== null && egressGate.account.tenantEnabled) {
				let att = null;
				try { att = /** @type {any} */ (senderWs).getUserData()[WS_ATTRIBUTION] ?? null; } catch { att = null; }
				egressTenant = att !== null && typeof att.tenantId === 'string' ? att.tenantId : null;
			}
			// { seq: null, delivered: 0 } is this lane's refusal shape.
			if (!admitPublishEgress(topic, egressTenant, 1, recipients)) return { seq: null, delivered: 0 };
		}
		// Counted as a publish, never as an outcome: this lane is a
		// per-connection walk on the family's native tier, which the outcome
		// family does not see. It is also the one fan-out that charges a
		// per-connection counter, on both adapters, for the reason a direct
		// send does: it walks viewer by viewer and hands each its own frame.
		const authSnap = prepared ? null : deliveryAuthorization.snapshot(data);
		const captured = prepared ?? captureGamePublish(senderWs, topic, event, data, id);
		const epoch = captured.epoch ?? readPublishEpoch(platform, topic, topicEpochValue);
		counters.publishCountWindow++;
		const seq = stampSeqValue(undefined, topicSeqs, topic, seqBound);
		if (seq !== null) recordStampedSeen(maxSeenSeq, topic, seq, seqBound);
		const env = finishGameEnvelope(captured.body, seq, captured.idTail, epoch);
		const seqOnWire = seq ?? 0;
		chargePublishEgress(topic, egressTenant, 1, recipients, env.length, chargeableBytes(env, recipients));
		if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, env, false, epoch, senderWs);
		const subscribers = subscribersOf(topic);
		let delivered = 0;
		const cache = deliveryAuthorization.cache(env, topic, event, authSnap);
		const json = { frame: null };
		deliveryAuthorization.checkSize(env, topic);
		// A room with only JSON readers already supplied its live targets while
		// checking for a compact subscriber. Deferred publishes must walk fresh.
		if (subscribers && captured.jsonTargets !== null) {
			for (const { raw, ws, ud } of captured.jsonTargets) {
				if (raw.readyState !== OPEN || !subscribers.has(raw)) continue;
				try {
					const result = deliveryAuthorizationArmed
						? deliveryAuthorization.send(ws, env, false, false, null, cache, null, topic)
						: publishShared(ws, env, false, false, json);
					if (result !== 2) { bumpOut(ud, env); delivered++; }
				} catch { counters.closedWsAborts++; }
			}
			return { seq, delivered };
		}
		// The compact fan-out payload is shared by every capable recipient.
		/** @type {Uint8Array | null} */
		const fanoutPayload = captured.payload;
		let firstFrameId = -1;
		/** @type {{ payload: Uint8Array, frame: Buffer | null } | null} */
		let firstFrame = null;
		/** @type {Map<number, NonNullable<typeof firstFrame>> | null} */
		let framesById = null;
		if (subscribers) {
			for (const rawWs of subscribers) {
				const facade = wsWrappers.get(rawWs);
				if (rawWs === senderWs || facade === senderWs) continue;
				if (rawWs.readyState !== OPEN || !facade) continue;
				try {
					const ud = /** @type {any} */ (facade).getUserData();
					const caps = ud[WS_CAPS];
					if (fanoutPayload !== null && caps?.has(GAME_FANOUT_CAP) && !wireStatePoisoned(ud, GAME_FANOUT_CAP) && !gameRoomUsesJson(ud, topic)) {
						const wid = ensureWireId(facade, ud, topic);
						if (wid !== -1) {
							const key = seqOnWire === 0 && caps.has(WIRE_NO_SEQ_CAP) ? -wid : wid;
							let frame;
							if (firstFrame === null) {
								firstFrameId = key;
								firstFrame = { payload: wireFrame(GAME_FANOUT_SCHEMA_VERSION, wid, seqOnWire, fanoutPayload, caps, epoch), frame: null };
								frame = firstFrame;
							} else if (key === firstFrameId) {
								frame = firstFrame;
							} else {
								framesById ??= new Map();
								frame = framesById.get(key);
								if (frame === undefined) {
									frame = { payload: wireFrame(GAME_FANOUT_SCHEMA_VERSION, wid, seqOnWire, fanoutPayload, caps, epoch), frame: null };
									framesById.set(key, frame);
								}
							}
							const receipt = deliveryAuthorization.armed ? gameDeliveryReceipt(ud, topic, seqOnWire, env) : null;
							const result = deliveryAuthorizationArmed
								? deliveryAuthorization.send(facade, frame.payload, true, false, topic, null, receipt, topic)
								: publishShared(facade, frame.payload, true, false, frame);
							if (result === 2) markGameRoomJson(ud, topic, seqOnWire);
							else { bumpOut(ud, frame.payload); delivered++; }
							continue;
						}
						markGameRoomJson(ud, topic, seqOnWire);
					}
					const result = deliveryAuthorizationArmed
						? deliveryAuthorization.send(facade, env, false, false, null, cache, null, topic)
						: publishShared(facade, env, false, false, json);
					if (result !== 2) { bumpOut(ud, env); delivered++; }
				} catch {
					counters.closedWsAborts++;
				}
			}
		}
		return { seq, delivered };
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

/**
 * Ask the delivery observer about each event of a batch, as serialized; `rest`
 * closes an envelope that is not stamped yet. An unasked event has no `settlement`.
 */
function askEvents(events, rest = '') {
	for (const entry of events) {
		entry.settlement = null;
		entry.settlement = deliveryObserver.askEnvelope(entry.topic, entry.env + rest, numSubscribers(entry.topic));
	}
}

/** Report what the transport took of the events that were asked about, each once. */
function settleEvents(events) {
	if (events[0]?.settlement === undefined) return;
	for (const entry of events) deliveryObserver.settle(entry.topic, entry.settlement, entry.accepted === true);
}

function allKnowGapNotices() { return capCounts.count(RELAY_RESYNC_CAP) >= wsConnections.size; }

/** Send one event of an observed or unobserved batch on its own. */
function fanOutEntry(entry, compress) {
	walkAccepted = false;
	const reached = isGapNotice(entry.topic, entry.env)
		? fanOutGapNotice(entry.topic, entry.env, compress) : fanOut(entry.topic, entry.env, null, compress);
	if (entry.settlement !== undefined && walkAccepted) entry.accepted = true;
	counters.publishOutcomeHook?.(reached);
}

/** @param {string} frame */
function checkBatchFrame(frame) {
	if (frame.length > BATCH_FRAME_WARN_BYTES) warnLargeBatchFrame(frame.length);
}

// Subscribers of the same topics get the same text, which is framed once.
const received = { text: '', compress: false, publication: null };
const batchDelivery = deliveryAuthorization.batchDelivery({
	observer: deliveryObserver,
	recipients: numSubscribers,
	connections: wsConnections,
	capCounts,
	envelopePrefix,
	capture({ topic, seq, env, compress, epoch }) {
		if (seq !== null) recordSeen(maxSeenSeq, topic, seq, seqBound);
		if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, env, WS_COMPRESSION_ON && compress, epoch);
	},
	candidates(first, topics) {
		const peers = new Set();
		for (const topic of topics ?? [first]) for (const ws of new OpenSubscribers(topic)) peers.add(ws);
		return peers;
	},
	publish(topic, frame, compress) {
		walkAccepted = false;
		const reached = fanOut(topic, frame, null, WS_COMPRESSION_ON && compress);
		return deliveryObserver.armed ? walkAccepted : reached;
	},
	send(ws, userData, frame, compress, cache, countDirect, audience) {
		compress = WS_COMPRESSION_ON && compress;
		try {
			let status;
			if (deliveryAuthorizationArmed) status = deliveryAuthorization.send(ws, frame, false, compress, null, cache, null, audience);
			else {
				if (received.text !== frame || received.compress !== compress) {
					deliveryAuthorization.checkSize(frame, null);
					received.text = frame;
					received.compress = compress;
					received.publication = { frame: null };
				}
				status = publishShared(ws, frame, false, compress, received.publication);
			}
			if (countDirect && status !== 2) bumpOut(userData, frame);
			return status;
		} catch { counters.closedWsAborts++; return 2; }
	},
	checkFrame: checkBatchFrame,
	outcome(result) {
		received.text = '';
		received.publication = null;
		counters.publishOutcomeHook?.(result);
	}
});

export const platform = {
	[WS_REPLAY_AUTHORITY]: replayAuthority,
	authorizeDelivery(callback, options) { deliveryAuthorization.configure(callback, options); },
	observeDelivery: deliveryObserver.observe,
	[WS_RELAY_WATCH]: relayWatch.watch,
	// The observer lane's deny-unwind (authorizeDerivedSubscribe) runs the
	// app's unsubscribe hook through this slot - the shared primitive has no
	// reference to this runtime's hook container.
	[WS_REVOKED_UNSUBSCRIBE](ws, topic, ud) {
		runUnsubscribeHook(wsModule.unsubscribe, ws, topic, { platform: ud[WS_PLATFORM] });
	},
	// trackedSubscribe / trackedUnsubscribe join and leave this worker's shared
	// cohorts through these slots, so a plugin's server-side membership on a
	// shared topic is served the cohort-split publish. See WS_COHORT_JOIN.
	[WS_RELEASE_MEMBERSHIP](ws, ud, topic) {
		try { unsubscribeRecorded(ws, ud[WS_SUBSCRIPTIONS], topic); } catch { return null; }
		return removeLogicalSubscription(ud[WS_SUBSCRIPTIONS], topic);
	},
	[WS_COHORT_JOIN](ws, ud, topic) {
		if (isClosePending(ws)) return;
		const sharedEntry = resolveSharedTopicOnSubscribe(topic);
		if (sharedEntry !== undefined) joinSharedCohort(ws, ud, topic, sharedEntry);
	},
	[WS_COHORT_LEAVE](ws, ud, topic) {
		if (sharedTopics.has(topic)) leaveSharedCohort(ws, ud, topic);
		const evictedTopicIds = evictUnsubscribedTopicWireIds(ud, WS_TOPIC_IDS, WS_SUBSCRIPTIONS);
		if (evictedTopicIds.length > 0 && !isClosePending(ws) && ud[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
			sendWireRetirement(ws, evictedTopicIds, sendControl);
		}
	},

	publish,

	/**
	 * Deliver a message received from an external cross-instance bus (Redis,
	 * Postgres, NATS, etc.) to local subscribers on this worker only.
	 *
	 * Exempt from local egress admission and egress charge, never re-relays to
	 * sibling workers, never bumps the worker publish-rate counter, and never
	 * draws the local in-memory seq counter. Preserves explicit external `seq`,
	 * `jitterMs`, optional binary `wire` codec delivery, and resume-buffer
	 * capture.
	 *
	 * @param {string} topic
	 * @param {string} event
	 * @param {unknown} [data]
	 * @param {{ seq?: number | bigint | false | null, compress?: boolean, jitterMs?: number, wire?: any } | undefined} [options]
	 * @returns {boolean}
	 */
	deliverReceived(topic, event, data, options) {
		if (typeof topic !== 'string' || typeof event !== 'string') throw new TypeError('Topic/event names must be strings.');
		const seqOption = options != null ? options.seq : undefined;
		const compressOption = options != null ? options.compress : undefined;
		const jitterOption = options != null ? options.jitterMs : undefined;
		const wireOption = options != null ? options.wire : undefined;
		if (wireOption !== undefined && wireOption !== null && (typeof wireOption !== 'object' || typeof wireOption.encode !== 'function' || typeof wireOption.capability !== 'string')) {
			throw new TypeError('deliverReceived options.wire must be a wire codec object with capability and encode');
		}
		validateSchemaVersion(wireOption?.schemaVersion);
		const seq = resolveReceivedSeq(seqOption);
		const epochOption = resolvePublishEpoch(options?.epoch);
		const preparedBody = preparedBatchBody(options);
		const authSnap = preparedBody === undefined ? deliveryAuthorization.snapshot(data) : null;
		const body = preparedBody ?? (envelopePrefix(topic, event) + envelopeData(data));
		if (deliveryAuthorization.deciding) {
			const captured = { seq: seqOption, compress: compressOption, jitterMs: jitterOption, wire: wireOption,
				epoch: seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue) };
			rememberPreparedBody(captured, body);
			deliveryAuthorization.deferOperation(() => builtinDeliverReceived.call(platform, topic, event, data, captured));
			return numSubscribers(topic) > 0;
		}
		const operation = deliveryAuthorization.begin();
		let settlement = null;
		let result = false;
		try {
			if (wireOption != null) {
				if (seq !== null) recordSeen(maxSeenSeq, topic, seq, seqBound);
				const wireOpts = { compress: compressOption === true, epoch: seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue) };
				rememberPreparedBody(wireOpts, body);
				return builtinPublishWire.call(platform, topic, event, data, wireOption, wireOpts, RELAY_RECEIVE, seq);
			}
			if (deliveryObserver.armed) settlement = deliveryObserver.ask(topic, event, data, numSubscribers(topic));
			if (seq !== null) recordSeen(maxSeenSeq, topic, seq, seqBound);
			const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
			const envelope = completeSerializedEnvelope(body, seq, jitterOption, epoch);
			fatal(envelope.length > 0, 'envelope.empty', null);
			const compress = WS_COMPRESSION_ON && compressOption !== false;
			let reached = false;
			if (settlement !== false) {
				if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress, epoch);
				walkAccepted = false;
				const cache = deliveryAuthorization.cache(envelope, topic, event, authSnap);
				reached = event === GAP_EVENT ? fanOutGapNotice(topic, envelope, compress, cache) : fanOut(topic, envelope, null, compress, cache);
				result = walkAccepted;
			}
			counters.publishOutcomeHook?.(reached);
			if (wsDebug) {
				console.log('[svelte-adapter-ws/runtime.websocket] deliverReceived topicRef=%s eventRef=%s bytes=%d delivered=%s',
					privateValueMetadata(topic, 'topic').ref,
					privateValueMetadata(event, 'event').ref,
					envelope.length, reached);
			}
			return reached;
		} finally {
			if (settlement) deliveryObserver.settle(topic, settlement, result);
			deliveryAuthorization.finish(operation);
		}
	},

	deliverReceivedBatch: batchDelivery.receive,

	/**
	 * @param {Array<{ topic: string, event: string, data?: unknown, options?: object }>} messages
	 * @param {{ compress?: boolean, onCommit?: Function } | undefined} [options]
	 */
	publishBatched(messages, options) {
		const onCommit = readCommitHook(options, 'publishBatched');
		// One compression decision for the whole batch, applied identically on
		// the shared-frame and per-event paths - the delivered shape must not
		// decide whether a frame deflates. Opt-in, like every wire lane.
		const compressOptIn = WS_COMPRESSION_ON && Boolean(options && options.compress === true);
		if (!Array.isArray(messages) || messages.length === 0) return;
		messages = collapseByCoalesceKey(messages);
		if (messages.length === 0) return;
		// Validate the WHOLE batch before one event can mutate counters or
		// reach a subscriber - a mixed safe/unsafe batch fails atomically
		// rather than publishing its prefix. One read per field, snapshotted:
		// the value judged here is the value the stamp and the relay decision
		// use below, so a stateful accessor cannot pass the atomic pre-pass
		// and then hand the fast path an authoritative number it would relay.
		const msgSeqs = new Array(messages.length);
		const msgEpochs = new Array(messages.length);
		const msgRelays = new Array(messages.length);
		const msgJitters = new Array(messages.length);
		let msgOnCommits = null;
		for (let i = 0; i < messages.length; i++) {
			const o = /** @type {any} */ (messages[i].options);
			const seqOption = o != null ? o.seq : undefined;
			const relayOption = o != null ? o.relay : undefined;
			const perCommit = readCommitHook(o, 'publishBatched');
			msgJitters[i] = o != null ? o.jitterMs : undefined;
			assertClusterSequenceAuthorityValues(seqOption, relayOption);
			// And the VALUE, here rather than in the stamping loop below. This
			// path loses no frame either way - its send sits after the loop -
			// but the entries ahead of an unstampable one have already drawn
			// the topic counter and written max-seen, so the counter skips a
			// number no client ever saw. A client watermark can then sit above
			// a value that was never sent, and republishing that seq once the
			// payload is fixed reads as already-seen. Nothing on the wire
			// marks it.
			assertStampableSeq(seqOption);
			msgSeqs[i] = seqOption;
			msgEpochs[i] = resolvePublishEpoch(o?.epoch);
			msgRelays[i] = relayOption;
			if (perCommit !== undefined) {
				if (msgOnCommits === null) msgOnCommits = new Array(messages.length);
				msgOnCommits[i] = perCommit;
			}
		}
		messages = snapshotPublicationEntries(messages);
		if (deliveryAuthorization.deciding) {
			const captured = messages.map((message, i) => ({
				topic: message.topic, event: message.event, get data() { return message.data; },
				options: { seq: msgSeqs[i], epoch: msgSeqs[i] === false || msgSeqs[i] === null ? null : msgEpochs[i] ?? readPublishEpoch(platform, message.topic, topicEpochValue), relay: msgRelays[i], jitterMs: msgJitters[i], onCommit: msgOnCommits?.[i] }
			}));
			captureDeferredBodies(captured, ({ topic, event, data }) => envelopePrefix(topic, event) + envelopeData(data));
			deliveryAuthorization.deferOperation(() =>
				builtinPublishBatched.call(platform, captured, { compress: compressOptIn, onCommit }));
			return;
		}
		/** @type {any[]} */
		let asked = [];
		const operation = deliveryAuthorization.begin();
		try {
			const events = snapshotBatchedEvents(messages, compressOptIn);
			const firstTopic = events[0].topic;
			const bodies = operation ? deferredBodies(messages) : undefined;
			let allSameTopic = true;
			for (let i = 1; i < events.length; i++) {
				if (events[i].topic !== firstTopic) { allSameTopic = false; break; }
			}
			/** @type {Set<string> | null} */
			let batchTopics = null;
			if (!allSameTopic) {
				batchTopics = new Set();
				for (let i = 0; i < events.length; i++) batchTopics.add(events[i].topic);
			}
			const version = topicRegistryVersion;
			// A gap notice that some of the clients must not get goes out on its own.
			if (!batchFastPathEligible(firstTopic, batchTopics) || (events.some((entry) => entry.event === GAP_EVENT) && !allKnowGapNotices())) {
				// The batch is atomic on this path too: admitting per event would
				// deliver a prefix and refuse the tail, and the budget never
				// sheds mid-batch. Each topic carries its own
				// recipient count here (the paths differ only in dispatch), and a
				// tenant decides once on everything it owns in the batch.
				if (egressGate.armed && !admitBatchEgress(events, null)) return;
				const prepared = prepareBatchPublications(messages, (topic, event, data) => envelopePrefix(topic, event) + envelopeData(data), operation);
				/** @type {unknown[] | null} */
				let commitErrors = null;
				// Slow-path fallback: per-event publish() so small / disjoint batch
				// shapes pay no shared-frame machinery, and the safe degradation
				// when an interested subscriber cannot decode the shared frame.
				// The snapshot, not a spread of the live options object: publish()
				// consumes exactly the fields the atomic pre-pass above judged.
				for (let i = 0; i < prepared.length; i++) {
					const m = prepared[i];
					const perCommit = msgOnCommits !== null ? msgOnCommits[i] : undefined;
					let entryCommit;
					if (onCommit !== undefined || perCommit !== undefined) {
						if (commitErrors === null) commitErrors = [];
						const errs = commitErrors;
						entryCommit = (commit) => {
							runBatchEntryCommits(
								perCommit,
								onCommit,
								commit,
								onCommit !== undefined ? { index: i, topic: m.topic, event: m.event, data: m.data, relayed: commit.relayed, seq: commit.seq } : undefined,
								errs
							);
						};
					}
					builtinPublish.call(platform, m.topic, m.event, m.data, markAdmitted({
						seq: msgSeqs[i], epoch: msgEpochs[i], relay: msgRelays[i], jitterMs: msgJitters[i],
						compress: compressOptIn,
						onCommit: entryCommit
					}), PUBLISH_PREPARED, m.body);
				}
				throwCommitErrors(commitErrors);
				return;
			}
			// Egress admission for the whole fast-path batch, before anything is
			// stamped. In all-see-all every interested subscriber holds every batch
			// topic, so the dispatch topic's count IS the recipient set for every
			// topic in the batch; a mixed-topic batch admits each distinct topic's
			// own share and pools each tenant's, and one refusal refuses the whole
			// batch (its atomicity contract).
			const recipients = numSubscribers(events[0].topic);
			const gateArmed = egressGate.armed;
			let egressTenant = null;
			if (gateArmed) {
				if (allSameTopic) {
					egressTenant = resolvePublishTenant(firstTopic);
					if (!admitPublishEgress(firstTopic, egressTenant, events.length, events.length * recipients)) return;
				} else if (!admitBatchEgress(events, recipients)) return;
			}
			// Serialize the entire frame before advancing any sequence.
			for (let i = 0; i < events.length; i++) {
				const entry = events[i];
				entry.env = bodies ? bodies[i] : envelopePrefix(entry.topic, entry.event) + envelopeData(messages[i].data);
			}
			if (deliveryObserver.armed) askEvents(asked = events, '}');
			for (let i = 0; i < events.length; i++) {
				const entry = events[i];
				counters.publishCountWindow++;
				const seq = stampSeqValue(msgSeqs[i], topicSeqs, entry.topic, seqBound);
				// See publish(): the compare-free record for the monotonic in-memory
				// counter, the monotone-max guard for an explicit numeric seq.
				if (seq !== null) {
					if (typeof msgSeqs[i] === 'number' || typeof msgSeqs[i] === 'bigint') recordSeen(maxSeenSeq, entry.topic, seq, seqBound);
					else recordStampedSeen(maxSeenSeq, entry.topic, seq, seqBound);
				}
				entry.epoch = seq === null ? null : msgEpochs[i] ?? readPublishEpoch(platform, entry.topic, topicEpochValue);
				const env = completeSerializedEnvelope(entry.env, seq, msgJitters[i], entry.epoch);
				entry.env = env;
				entry.seq = seq;
				// One egress charge per logical publish: each batched event is one,
				// priced at its own envelope's UTF-8 bytes times the shared
				// recipient set. The batch frame's wrapper bytes are uncharged
				// overhead, so a tenant pays the same for N events whether the
				// runtime batches them or not.
				chargePublishEgress(entry.topic,
					gateArmed ? (allSameTopic ? egressTenant : resolvePublishTenant(entry.topic)) : null,
					1, entry.settlement === false ? 0 : recipients, env.length, entry.settlement === false ? 0 : chargeableBytes(env, recipients));
			}
			// What the observer refused still goes to the other workers.
			const own = asked.length === 0 ? events : events.filter((entry) => entry.settlement !== false);
			// Cross-worker relay: one frame carrying the pre-built per-event
			// envelopes. The receiving worker re-runs the fast/slow detection
			// against ITS OWN subscriber set and dispatches accordingly, so the
			// wire-batching win survives worker boundaries instead of degrading
			// to per-event relays. Each event's stamped seq rides along.
			let relayedBatch = false;
			if (parentPort) {
				/** @type {Array<import('./relay.js').RelayBatchedEntry>} */
				const relayed = [];
				for (let i = 0; i < events.length; i++) {
					if (msgRelays[i] !== false) {
						relayed.push({ topic: events[i].topic, env: events[i].env, seq: events[i].seq, epoch: events[i].epoch });
					}
				}
				if (relayed.length > 0) relayedBatch = relayBatched(relayed, compressOptIn);
			}
			if (resumeBuffers.size > 0) {
				for (const { topic, seq, env, epoch } of own) captureResumeFrame(topic, seq, env, compressOptIn, epoch);
			}
			const reached = own.length > 0 && deliverBatchedEnvelopes(own, own[0].topic, batchTopics, compressOptIn, version);
			// One outcome for the whole fast-path batch: the shared frame is one
			// fan-out, and the family counts fan-outs, not the logical publishes
			// inside them (the slow path above reports one per event through
			// publish()). Same cadence as the family's native tier, and the same
			// answer it gives: what the one frame reached, not what the registry
			// held for the first topic when the batch was admitted.
			counters.publishOutcomeHook?.(reached);
			/** @type {unknown[] | null} */
			let commitErrors = null;
			if (onCommit !== undefined || msgOnCommits !== null) {
				commitErrors = [];
				for (let i = 0; i < events.length; i++) {
					const perCommit = msgOnCommits !== null ? msgOnCommits[i] : undefined;
					if (onCommit === undefined && perCommit === undefined) continue;
					const entryRelayed = relayedBatch && msgRelays[i] !== false;
					const seq = events[i].seq;
					runBatchEntryCommits(
						perCommit,
						onCommit,
						perCommit !== undefined ? commitOf(entryRelayed, events[i].env, events[i].topic, events[i].event, seq, msgJitters[i], events[i].epoch) : undefined,
						onCommit !== undefined ? { index: i, topic: events[i].topic, event: events[i].event, data: messages[i].data, relayed: entryRelayed, seq } : undefined,
						commitErrors
					);
				}
			}
			if (wsDebug) {
				console.log('[svelte-adapter-ws/runtime.websocket] publishBatched events=%d single-topic=%s fanoutTopicRef=%s delivered=%s',
					events.length, allSameTopic,
					firstTopic === null ? 'mixed' : privateValueMetadata(firstTopic, 'topic').ref, reached);
			}
			throwCommitErrors(commitErrors);
		} finally {
			settleEvents(asked);
			deliveryAuthorization.finish(operation);
		}
	},

	/**
	 * @param {Array<{ topic: string, event: string, data?: unknown, options?: object }>} messages
	 * @param {{ onCommit?: Function } | undefined} [options]
	 * @returns {boolean[]}
	 */
	batch(messages, options) {
		const { entries, onCommit } = snapshotBatchEntries(messages, options, assertClusterSequenceAuthority, wsConnections);
		if (deliveryAuthorization.deciding) {
			const captured = entries.map(({ topic, event, message, options: snap }) => ({
				topic, event, data: message.data,
				options: snap?.seq === false || snap?.seq === null || snap?.epoch != null
					? snap : { ...snap, epoch: readPublishEpoch(platform, topic, topicEpochValue) }
			}));
			captureDeferredBodies(captured, ({ topic, event, data }) => envelopePrefix(topic, event) + envelopeData(data));
			deliveryAuthorization.deferOperation(() => builtinBatch.call(platform, captured, { onCommit }));
			return captured.map((message) =>
				numSubscribers(message.topic) > 0 || !!(parentPort && message.options?.relay !== false));
		}
		const operation = deliveryAuthorization.begin();
		try {
			const bodies = operation ? deferredBodies(messages) : undefined;
			const results = new Array(entries.length);
			/** @type {unknown[] | null} */
			let commitErrors = null;
			for (let i = 0; i < results.length; i++) {
				const { topic, event, message } = entries[i];
				const data = message.data;
				let snap = entries[i].options;
				if (bodies && snap == null) snap = {};
				const perCommit = snap?.onCommit;
				if (onCommit !== undefined || perCommit !== undefined) {
					if (commitErrors === null) commitErrors = [];
					const errs = commitErrors;
					const combined = (commit) => {
						runBatchEntryCommits(
							perCommit,
							onCommit,
							commit,
							onCommit !== undefined ? { index: i, topic, event, data, relayed: commit.relayed, seq: commit.seq } : undefined,
							errs
						);
					};
					if (snap == null) snap = { onCommit: combined };
					else snap.onCommit = combined;
				}
				results[i] = publishValidated(topic, event, data, snap, snap?.seq, snap?.epoch, snap?.relay, snap?.compress, snap?.jitterMs, snap?.onCommit, PUBLISH_PREPARED, bodies?.[i]);
			}
			throwCommitErrors(commitErrors);
			return results;
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

	publishWire,

	/**
	 * One message for connections the caller picks: `send` or `sendWire` for each,
	 * with the JSON text and the bytes of a stateless codec made once.
	 */
	prepareSend: createPrepareSend(() => ({ platform, send: builtinSend, sendWire: builtinSendWire })),

	/**
	 * The binary counterpart of {@link send}, carrying the same explicit
	 * replay `seq` under the same side-effect-free rule.
	 *
	 * The seq rides the binary frame's own slot and the JSON fallback's
	 * envelope field identically, so a client keys ONE watermark whichever
	 * form its connection negotiated - a capable subscriber and a degraded one
	 * must not disagree about where the replay resumed.
	 *
	 * @param {object} ws
	 * @param {string} topic
	 * @param {string} event
	 * @param {unknown} data
	 * @param {{ capability: string, schemaVersion: number, encode: Function, state?: object }} wire
	 * @param {{ seq?: number | bigint | false | null, compress?: boolean } | undefined} [options]
	 * @returns {number} 0 | 1 | 2
	 */
	sendWire(ws, topic, event, data, wire, options, shared) {
		validateSchemaVersion(wire.schemaVersion);
		const seq = resolveSendSeq(options != null ? options.seq : undefined);
		const epochOption = resolveSendEpoch(options?.epoch);
		const prefix = envelopePrefix(topic, event);
		const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
		if (deliveryAuthorization.deciding) {
			const captured = { seq: seq ?? false, epoch, compress: options?.compress };
			let ud;
			try { ud = /** @type {any} */ (ws).getUserData(); } catch { counters.closedWsAborts++; return 2; }
			if (!ud[WS_CAPS]?.has(wire.capability) || wireStatePoisoned(ud, wire.capability)) {
				rememberPreparedBody(captured, prefix + envelopeData(data));
			}
			deliveryAuthorization.deferOperation(() => builtinSendWire.call(platform, ws, topic, event, data, wire, captured, shared));
			return 0;
		}
		const operation = deliveryAuthorization.begin();
		try {
			let ud;
			try { ud = /** @type {any} */ (ws).getUserData(); } catch { counters.closedWsAborts++; return 2; }
			const caps = ud[WS_CAPS];
			const compress = WS_COMPRESSION_ON && Boolean(options && options.compress === true);
			let payload = null;
			const stateful = wire.state;
			let schemaVersion;
			if (caps && caps.has(wire.capability) && !wireStatePoisoned(ud, wire.capability)) {
				if (stateful) {
					// The codec's per-connection state, or null once it is gone: that
					// frame is the codec's self-contained form.
					const state = ensureWireState(ws, ud, wire);
					payload = wire.encode(event, data, state);
					if (payload != null) schemaVersion = state != null ? encodedVersion(state, wire, ws, ud, poisonWireState) : wire.schemaVersion;
				} else {
					payload = shared ? sharedPayload(shared, wire, event, data) : wire.encode(event, data);
					schemaVersion = wire.schemaVersion;
				}
			}
			if (payload == null) return sendDirectJson(ws, ud, topic, event, data, seq, compress, epoch, operation ? preparedBatchBody(options) : undefined, shared);
			if (!isUint8Array(payload)) throw new TypeError('wire.encode must return Uint8Array or null');
			const id = ensureWireId(ws, ud, topic);
			if (id === -1) {
				// Dropped wire-id announce: the client can never resolve this
				// topic's numeric id, so binary for this capability is permanently
				// undecodable here. JSON for this frame + poison.
				poisonWireState(ws, ud, wire.capability);
				return sendDirectJson(ws, ud, topic, event, data, seq, compress, epoch, operation ? preparedBatchBody(options) : undefined, shared);
			}
			// The frame slot carries 0 for "no seq": on the wire 0 means
			// absent, not a stamped zero.
			const frames = shared && !stateful ? shared.frames ??= new Map() : null;
			const key = seq === null && caps.has(WIRE_NO_SEQ_CAP) ? -id : id;
			let frame = frames?.get(key);
			if (frame === undefined) {
				frame = wireFrame(schemaVersion, id, seq ?? 0, payload, caps, epoch);
				frames?.set(key, frame);
			}
			deliveryAuthorization.checkSize(frame, topic);
			let result;
			try { result = deliveryAuthorization.send(ws, frame, true, compress, topic); } catch { counters.closedWsAborts++; return 2; }
			if (result !== 2) bumpOut(ud, frame);
			// A dropped STATEFUL frame desyncs the decoder forever; JSON is the
			// recovery tier. A dropped stateless frame advances no state and is not
			// poisoned.
			if (result === 2 && wire.state) poisonWireState(ws, ud, wire.capability);
			return result;
		} finally {
				deliveryAuthorization.finish(operation);
		}
	},

	/**
	 * @param {string} topic
	 * @param {string} event
	 * @param {Array<{ data: unknown, excludeWs?: object, seq?: number }>} entries
	 * @param {{ capability: string, schemaVersion: number, encode: Function, state?: object }} wire
	 * @param {{ seq?: boolean | number, relay?: boolean, compress?: boolean, excludeWs?: object } | undefined} [options]
	 * @returns {boolean}
	 */
	publishWireBatch(topic, event, entries, wire, options) {
		// The contract is checked before the data is: an invalid seq is
		// invalid whether or not this call happens to carry entries, so an
		// empty batch cannot silently accept options a full one refuses.
		// Field reads rather than a spread - a spread copies own enumerable
		// properties only, so a numeric seq carried on a prototype or by an
		// inherited accessor would vanish from the copy and slip past a
		// refusal every other read of the same object would have thrown on.
		// Each field is read once, here; the value refused and the value used
		// are the same read.
		const opts = options == null
			? options
			: { seq: options.seq, epoch: resolvePublishEpoch(options.epoch), relay: options.relay, compress: options.compress, excludeWs: options.excludeWs };
		const onCommit = readBatchCommitHook(options);
		validateSchemaVersion(wire?.schemaVersion);
		assertBatchSequenceAuthority(opts);
		if (!Array.isArray(entries) || entries.length === 0) return false;
		if (deliveryAuthorization.deciding) {
			const captured = entries.map((entry, i) => {
				const data = entry.data;
				const excludeWs = entry.excludeWs;
				const seq = resolveEntrySeq(entry.seq, i);
				if (typeof seq === 'number' || typeof seq === 'bigint') assertBatchEntrySequenceAuthority(opts);
				else if (seq === true) assertClusterSequenceAuthorityValues(true, opts?.relay);
				return { data, excludeWs, seq };
			});
			captureDeferredBodies(captured, ({ data }) => envelopePrefix(topic, event) + envelopeData(data));
			const capturedOptions = { ...opts, epoch: opts?.epoch ?? readPublishEpoch(platform, topic, topicEpochValue), onCommit };
			deliveryAuthorization.deferOperation(() =>
				builtinPublishWireBatch.call(platform, topic, event, captured, wire, capturedOptions));
			return numSubscribers(topic) > 0 || !!(parentPort && opts?.relay !== false);
		}
		/** @type {ReturnType<typeof deliveryObserver.askBatch>} */
		let asked = null;
		const operation = deliveryAuthorization.begin();
		try {
			const count = entries.length;
			const bodies = operation ? deferredBodies(entries) : undefined;
			// A stateless codec gains nothing from a batched walk (encode-once
			// already amortizes it) - route through the per-entry path unchanged.
			if (!wire || !wire.state) {
				// Read every entry before publishing any of them: the first publish
				// runs application toJSON, and the reads for entry i+1 come after it.
				// Per-entry seqs are validated here too - a refusal must land before
				// the first publish fans out, or a mid-loop throw leaves earlier
				// entries already delivered for a batch that never went out whole.
				const datas = new Array(count);
				const excludes = new Array(count);
			let mayPromote = true;
				let entrySeqs = null;
				let sawExplicitEntrySeq = false;
				for (let i = 0; i < count; i++) {
					const entry = entries[i];
					datas[i] = entry.data;
					excludes[i] = entry.excludeWs;
				if (excludes[i]) mayPromote = false;
					// The entry lane speaks the same table as the options lane -
					// every surface resolves it through resolveEntrySeq:
					// number and bigint are the explicit authority, true is the
					// counter, false and null are no-seq - each an OVERRIDE of the
					// shared options for this entry - undefined inherits, and
					// anything else refuses the whole batch here, before the first
					// publish fans out.
					const resolved = resolveEntrySeq(entry.seq, i);
					if (resolved !== undefined) {
						if (typeof resolved === 'number') {
							if (!sawExplicitEntrySeq) {
								assertBatchEntrySequenceAuthority(opts);
								sawExplicitEntrySeq = true;
							}
						} else if (resolved === true) {
							// An entry drawing the per-worker counter takes the cluster's
							// counter refusal up front, whole-batch-or-nothing - the same
							// rule the shared options' counter form takes at the call gate.
							assertClusterSequenceAuthorityValues(true, opts != null ? opts.relay : undefined);
						}
						if (entrySeqs === null) entrySeqs = new Array(count);
						entrySeqs[i] = resolved;
					}
				}
				// One admission for the whole batch, before the first entry goes
				// out. Delegating per entry would let each admit on its own and
				// deliver a prefix of the batch under a ceiling, which the budget
				// forbids, and report that partial delivery to the caller as
				// success. Recipients are read once here
				// for the decision; each delegated entry still CHARGES itself, so
				// the ledger sees one logical publish per entry either way.
				let admitOpts = opts;
				if (egressGate.armed) {
					const batchRecipients = numSubscribers(topic);
					// Deliveries counted per RESOLVED entry - the same own-or-default
					// resolution delivery performs. A one-shot estimate discounting
					// the call-level exclusion for every entry would UNDER-estimate
					// where an entry overrides it to a socket without the topic,
					// which is the direction that admits past the ceiling.
					let deliveries = count * batchRecipients;
					if (batchRecipients > 0) {
						const shared = opts != null && opts.excludeWs !== undefined && opts.excludeWs !== null
							? opts.excludeWs : null;
						const sharedHolds = shared !== null && excludedRecipient(shared, topic);
						for (let i = 0; i < count; i++) {
							const own = excludes[i];
							if (own != null) { if (excludedRecipient(own, topic)) deliveries--; }
							else if (sharedHolds) deliveries--;
						}
					}
					if (!admitPublishEgress(topic, resolvePublishTenant(topic), count, deliveries)) return false;
					// The entries inherit the decision rather than re-taking it.
					admitOpts = markAdmitted({ ...(opts || {}) });
				}
				// Decide every entry's JSON requirement before the first sequence stamp.
				const prefix = envelopePrefix(topic, event);
				const missed = { count: 0 };
				const canSkip = !bodies && !(parentPort && opts?.relay !== false) && resumeBuffers.size === 0;
				const prepared = new Array(count);
				for (let i = 0; i < count; i++) {
					const excluded = excludes[i] ?? opts?.excludeWs;
					const encoded = wire != null && (capCounts.has(wire.capability) || excluded != null);
					const payload = encoded ? encodeStatelessWirePayload(wire, event, datas[i]) : undefined;
					const skip = canSkip && encoded && binaryOnly(wire, payload, excluded, topic, wireReaders, mayPromote);
					prepared[i] = {
						body: skip ? null : bodies ? bodies[i] : prefix + envelopeData(datas[i]),
						encoded, version: wire?.schemaVersion,
						missed,
						// A codec can reuse its output buffer on the very next encode.
						payload: payload == null ? payload : new Uint8Array(payload)
					};
				}
				const entryRelayed = onCommit !== undefined ? new Array(count) : null;
				let ok = false;
				let committed = 0;
				let failed = false;
				let failure;
				try {
					for (let i = 0; i < count; i++) {
						const entrySeq = entrySeqs === null ? undefined : entrySeqs[i];
						let per = admitOpts;
						// An entry's own exclusion overrides the call-level one the
						// delegated options already carry; a null entry exclusion is
						// ABSENT (it inherits), matching the stateful lane.
						if (excludes[i] != null || entrySeq !== undefined || entryRelayed !== null) {
							per = { ...(admitOpts || {}) };
							if (excludes[i] != null) per.excludeWs = excludes[i];
							if (entrySeq !== undefined) per.seq = entrySeq;
							if (entryRelayed !== null) {
								const noteRelayed = (c) => { entryRelayed[i] = c.relayed; };
								per.onCommit = noteRelayed;
							}
						}
						ok = builtinPublishWire.call(platform, topic, event, datas[i], wire, per, WIRE_BATCH_PREPARED, prepared[i]) || ok;
						committed = i + 1;
					}
				} catch (error) {
					failed = true;
					failure = error;
				}
				if (missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
				settleBatchCommits(onCommit, committed, datas, entrySeqs, failed, failure, entryRelayed ?? false);
				return ok;
			}
			const compressIntent = Boolean(opts && opts.compress === true);
			const compress = WS_COMPRESSION_ON && compressIntent;
			const sharedExclude = opts != null && opts.excludeWs !== undefined && opts.excludeWs !== null
				? opts.excludeWs : null;
			// Read and validate EVERY entry before anything is stamped: a numeric
			// per-entry seq must pass the value check and the clustered authority
			// rule while the batch is still whole, or a mid-loop refusal would
			// leave earlier entries already stamped for a batch that never went
			// out. One read per application-owned field: the JSON envelopes and
			// the codec must see the same values under one seq.
			const datas = new Array(count);
			const excludes = new Array(count);
			const entrySeqs = new Array(count);
			let sawExplicitEntrySeq = false;
			let anyExclude = sharedExclude !== null;
			for (let i = 0; i < count; i++) {
				const entry = entries[i];
				datas[i] = entry.data;
				excludes[i] = entry.excludeWs;
				if (excludes[i] != null) anyExclude = true;
				// The entry lane speaks the same table as the options lane, and
				// every surface resolves it through resolveEntrySeq:
				// number and bigint are the explicit authority, true is the
				// counter, false and null are no-seq - each an OVERRIDE of the
				// shared options for this entry - undefined inherits, and anything
				// else refuses the whole batch HERE, in the pre-pass, before the
				// egress ceiling has answered and before a single entry is stamped.
				// A hand-rolled number check here would let an over-range value
				// through this pass into the stamping loop, where it would throw
				// after earlier entries had already been stamped.
				const resolved = resolveEntrySeq(entry.seq, i);
				if (resolved !== undefined) {
					if (typeof resolved === 'number') {
						// An explicit entry seq is the per-entry twin of
						// publishWire({ seq: N }) and takes the same clustered rule:
						// the external allocator must also be the fan-out, proven by
						// relay: false. Checked once per batch, on the first number.
						if (!sawExplicitEntrySeq) {
							assertBatchEntrySequenceAuthority(opts);
							sawExplicitEntrySeq = true;
						}
					} else if (resolved === true) {
						// An entry drawing the per-worker counter takes the cluster's
						// counter refusal up front, whole-batch-or-nothing, the same
						// rule the shared options' counter form takes at the gate.
						assertClusterSequenceAuthorityValues(true, opts != null ? opts.relay : undefined);
					}
					entrySeqs[i] = resolved;
				}
			}
			// Egress admission for the whole batch, before anything is stamped.
			// Deliveries are counted per RESOLVED entry - the same own-or-default
			// exclusion resolution delivery performs - so a mid-batch refusal
			// cannot leave a prefix delivered, and the caller sees one decision.
			const recipients = numSubscribers(topic);
			let deliveries = count * recipients;
			/** @type {number[] | null} */
			let exDeduct = null;
			if (recipients > 0) {
				exDeduct = new Array(count).fill(0);
				const sharedHolds = sharedExclude !== null && excludedRecipient(sharedExclude, topic);
				for (let i = 0; i < count; i++) {
					const own = excludes[i];
					if (own != null) {
						if (excludedRecipient(own, topic)) { exDeduct[i] = 1; deliveries--; }
					} else if (sharedHolds) {
						exDeduct[i] = 1; deliveries--;
					}
				}
			}
			let egressTenant = null;
			if (egressGate.armed) {
				egressTenant = resolvePublishTenant(topic);
				if (!admitPublishEgress(topic, egressTenant, count, deliveries)) return false;
			}
			asked = deliveryObserver.askBatch(topic, event, datas, recipients, exDeduct);
			if (asked !== null) for (const i of asked.refused) {
				deliveries -= recipients - (exDeduct?.[i] ?? 0);
				if (exDeduct !== null) exDeduct[i] = recipients;
			}
			const refused = (i) => asked !== null && asked.settlements[i] === false;
			const seqs = new Array(count);
			const envelopes = new Array(count);
			const batchEpoch = opts?.epoch ?? readPublishEpoch(platform, topic, topicEpochValue);
			const declined = codecDeclinesWireBatch(wire, event, datas, anyExclude
				? excludes.map((value, i) => {
					const peer = value ?? sharedExclude;
					return wsWrappers.get(peer) ?? (exDeduct?.[i] ? peer : null);
				})
				: null);
			const prefix = envelopePrefix(topic, event);
			for (let i = 0; i < count; i++) {
				envelopes[i] = bodies ? bodies[i] : prefix + (wire?.state ? statefulWireData(datas[i]) : envelopeData(datas[i]));
			}
			let batchBytes = 0;
			let batchWireBytes = 0;
			// The batch records ONE watermark when every entry drew the counter -
			// they are monotone, so the highest is the only one that moves it - and
			// falls back to a per-entry pass when an explicit authority is mixed in.
			let highestSeq = null;
			for (let i = 0; i < count; i++) {
				// An explicit entry seq is authoritative for its entry; every other
				// entry draws from the batch options, so `{ seq: false }` - the only
				// form a clustered batch may carry - really stamps nothing
				// instead of quietly advancing the per-worker counter it renounced
				// and relaying the forked number cluster-wide.
				// A resolved entry seq overrides the shared options for this entry:
				// an explicit value (already validated in the pre-pass) is stamped
				// verbatim and does NOT advance the counter - the explicit
				// authority and the local counter are two tracks, exactly as they
				// are through publishWire - `true` draws this entry its own counter
				// value, and `false` (the resolution of both false and null) leaves
				// the entry seq-less under a batch that opts in.
				const resolvedEntry = entrySeqs[i];
				const seq = resolvedEntry === undefined
					? stampSeqValue(opts != null ? opts.seq : undefined, topicSeqs, topic, seqBound)
					: resolvedEntry === false
						? null
						: resolvedEntry === true
							? stampSeqValue(true, topicSeqs, topic, seqBound)
							: resolvedEntry;
				seqs[i] = seq == null ? 0 : seq;
				envelopes[i] = completeSerializedEnvelope(envelopes[i], seqs[i] || null, null, batchEpoch);
				if (seqs[i] !== 0 && (highestSeq === null || seqs[i] > highestSeq)) highestSeq = seqs[i];
				batchBytes += envelopes[i].length;
				// Per-entry wire bytes: the envelope's UTF-8 encoding times the
				// recipients this entry actually reaches (its exclusion deducted).
				// Charged at the envelope size because the binary batch frame is
				// recipient-specific, the same rule as publishWire's stateful walk.
				batchWireBytes += chargeableBytes(envelopes[i], recipients - (exDeduct === null ? 0 : exDeduct[i]));
			}
			// An explicit per-entry authority can interleave with a sibling
			// worker's numbers, so those entries go through the monotone-max
			// guard in entry order, as N separate calls would have. A batch
			// whose entries all drew the counter moves the watermark once.
			if (sawExplicitEntrySeq) {
				for (let i = 0; i < count; i++) {
					if (seqs[i] === 0) continue;
					if (typeof entrySeqs[i] === 'number') recordSeen(maxSeenSeq, topic, seqs[i], seqBound);
					else recordStampedSeen(maxSeenSeq, topic, seqs[i], seqBound);
				}
			} else if (highestSeq !== null) {
				recordStampedSeen(maxSeenSeq, topic, highestSeq, seqBound);
			}
			// One charge for the whole batch - N logical publishes under one
			// admission decision - taken only after every entry has stamped and
			// serialised, so an aborted batch never creates the topic's stats.
			chargePublishEgress(topic, egressTenant, count, deliveries, batchBytes, batchWireBytes);
			counters.publishCountWindow += count;
			// Cross-worker relay and commit report run AFTER the fan-out walk so a
			// codec exception inside the walk propagates with neither.
			const relayed = !!(parentPort && !(opts && opts.relay === false));
			// Resume cutover in flight: hold the per-entry JSON envelopes a caps-less
			// resuming subscriber would receive from this stateful batch.
			if (resumeBuffers.size > 0) {
				for (let i = 0; i < count; i++) if (!refused(i)) captureResumeFrame(topic, seqs[i] === 0 ? null : seqs[i], envelopes[i], compress, seqs[i] === 0 ? null : batchEpoch, excludes[i] ?? sharedExclude);
			}
			// Reuse the serialized entry across the topic, including when a
			// declined entry excludes one socket. Only unrestricted fan-outs
			// report publish outcomes, as on the single-event path.
			if (declined || (!anyExclude && !capCounts.has(wire?.capability))) {
				for (let i = 0; i < count; i++) {
					if (refused(i)) { if (!anyExclude) counters.publishOutcomeHook?.(false); continue; }
					walkAccepted = false;
					const reached = fanOut(topic, envelopes[i], excludes[i] ?? sharedExclude, compress);
					if (asked !== null && walkAccepted) asked.accepted[i] = true;
					if (!anyExclude) counters.publishOutcomeHook?.(reached);
				}
				finishStatefulWireBatch(relayed, onCommit, topic, event, declined ? null : wire, envelopes, datas, seqs, entrySeqs, compressIntent, batchEpoch);
				return true;
			}
			const subscribers = subscribersOf(topic);
			if (!subscribers) {
				finishStatefulWireBatch(relayed, onCommit, topic, event, wire, envelopes, datas, seqs, entrySeqs, compressIntent, batchEpoch);
				return true;
			}
			const capable = capCounts.has(wire?.capability);
			// A filtered batch has different local indices on different sockets.
			// Share JSON by original entry only, including a codec's fallback.
			const publications = [];
			const caches = deliveryAuthorization.armed
				? envelopes.map(() => deliveryAuthorization.cache())
				: null;
			const report = { failure: null, connections: 0 };
			for (const env of envelopes) deliveryAuthorization.checkSize(env, topic);
			for (const rawWs of subscribers) {
				if (rawWs.readyState !== 1) continue;
				const facade = wsWrappers.get(rawWs);
				if (!facade) continue;
				// An entry this connection does not get names it as excluded; the
				// others keep their order. A refused entry is left out for everybody.
				let skips = null;
				let skipped = 0;
				if (anyExclude || (asked !== null && asked.refused.length > 0)) for (let i = 0; i < count; i++) {
					const ex = excludes[i] != null ? excludes[i] : sharedExclude;
					if (refused(i) || (ex !== null && (ex === facade || ex === rawWs))) {
						(skips ??= new Array(count))[i] = facade;
						skipped++;
					}
				}
				if (skipped === count) continue;
				let ud = null;
				try { ud = /** @type {any} */ (facade).getUserData(); } catch { counters.closedWsAborts++; continue; }
				const caps = ud[WS_CAPS];
				if (!capable || !caps || !caps.has(wire.capability) || wireStatePoisoned(ud, wire.capability)) {
					try {
						for (let i = 0; i < count; i++) {
							if (skips?.[i] === facade) continue;
							const status = deliveryAuthorizationArmed
								? deliveryAuthorization.send(facade, envelopes[i], false, compress, null, caches?.[i], null, topic)
								: publishShared(facade, envelopes[i], false, compress, publications[i] ??= { frame: null });
							if (asked !== null && status !== 2) asked.accepted[i] = true;
						}
					} catch { counters.closedWsAborts++; }
					continue;
				}
				const state = ensureWireState(facade, ud, wire);
				const status = deliverStatefulWireBatch({
					epoch: batchEpoch,
					wire,
					event,
					datas,
					envelopes,
					publications,
					excludes: skips,
					includedCount: count - skipped,
					seqs,
					state: state ?? {},
					ws: facade,
					ud,
					topic,
					ensureId: ensureWireId,
					poison: poisonWireState,
					report,
					compress,
					counters,
					caches
				});
				if (asked !== null && (status === 0 || status === 1)) {
					for (let i = 0; i < count; i++) if (skips?.[i] !== facade) asked.accepted[i] = true;
				}
			}
			if (report.failure !== null) relayEncoding.report(wire, topic, report);
			finishStatefulWireBatch(relayed, onCommit, topic, event, wire, envelopes, datas, seqs, entrySeqs, compressIntent, batchEpoch);
			return true;
		} finally {
			if (asked !== null) deliveryObserver.settleBatch(topic, asked);
			deliveryAuthorization.finish(operation);
		}
	},

	/**
	 * Multi-entry single-target send via a stateful plugin codec: one tick's
	 * same-event updates for ONE subscriber as a single binary frame (the
	 * codec's `<event>-batch` form), or the per-entry JSON envelopes when the
	 * connection has no capability, is poisoned, or the codec keeps no
	 * per-connection state to batch against. The per-subscriber twin of
	 * publishWireBatch, for the culled (per-viewer) delivery walks. No seq is
	 * stamped and no seq option exists here - one options value cannot be
	 * one-seq-per-entry - so the binary batch frame carries seq 0; a gap-fill
	 * replaying seq'd history sends its discrete frames through `sendWire`.
	 *
	 * @param {object} ws
	 * @param {string} topic
	 * @param {string} event - the PER-ENTRY event name
	 * @param {Array<{ data: unknown }>} entries
	 * @param {{ capability: string, schemaVersion: number, encode: Function, state?: object }} wire
	 * @param {{ compress?: boolean }} [options]
	 * @returns {number} send status of the LAST frame sent (0/1/2), or 2 on a closed socket
	 */
	sendWireBatch(ws, topic, event, entries, wire, options) {
		validateSchemaVersion(wire.schemaVersion);
		if (!Array.isArray(entries) || entries.length === 0) return 1;
		const prefix = envelopePrefix(topic, event);
		if (deliveryAuthorization.deciding) {
			const captured = entries.map(({ data }) => ({ data }));
			const capturedOptions = { compress: options?.compress };
			let ud;
			try { ud = /** @type {any} */ (ws).getUserData(); } catch { counters.closedWsAborts++; return 2; }
			if (!wire.state || !ud[WS_CAPS]?.has(wire.capability) || wireStatePoisoned(ud, wire.capability)) {
				captureDeferredBodies(captured, ({ data }) => prefix + envelopeData(data));
			}
			deliveryAuthorization.deferOperation(() =>
				builtinSendWireBatch.call(platform, ws, topic, event, captured, wire, capturedOptions));
			return 0;
		}
		let ud = null;
		try { ud = /** @type {any} */ (ws).getUserData(); } catch { counters.closedWsAborts++; return 2; }
		const caps = ud[WS_CAPS];
		const operation = deliveryAuthorization.begin();
		try {
			const compress = WS_COMPRESSION_ON && Boolean(options && options.compress === true);
			const count = entries.length;
			const bodies = operation ? deferredBodies(entries) : undefined;
			// `source` is the pinned payload array once one exists, and null while it
			// does not - this walk then reads the caller's entry as it reaches it.
			// Pinning protects what has already been BUILT, and a JSON-only send
			// builds nothing a later entry's toJSON could go back and rewrite. It is
			// also one socket, so no two subscribers can be handed different bytes
			// for the same entry. Deciding it here keeps the JSON-only send
			// allocating nothing but the string it sends.
			// `prior` is the status of the send this continues from, so a call whose
			// last frame was dropped, with nothing left to send, still reports it.
			const sendJsonFrom = (i, source, prior = 1) => {
				let result = prior;
				for (; i < count; i++) {
					const d = source === null ? entries[i].data : source[i];
					const json = (bodies ? bodies[i] : prefix + envelopeData(d)) + '}';
					try { result = deliveryAuthorization.send(ws, json, false, compress); } catch { counters.closedWsAborts++; return 2; }
					if (result !== 2) bumpOut(ud, json);
				}
				return result;
			};
			if (!caps || !caps.has(wire.capability) || wireStatePoisoned(ud, wire.capability) || !wire.state) {
				return sendJsonFrom(0, null);
			}
			const state = ensureWireState(ws, ud, wire);
			if (state == null) return sendJsonFrom(0, null);
			// The batch encode is application code handed the whole array, so from
			// here the payloads are pinned: a decline falls back to per-entry encodes
			// that have to see what the batch attempt saw. This is the one array the
			// binary path allocates, handed to the codec directly rather than copied
			// into a second one. The JSON envelopes are NOT built here - a batch the
			// codec carries sends no envelope at all, and a payload the codec can
			// carry but JSON cannot (a BigInt, a cycle) would throw the whole send
			// away before the frame it can encode is ever built.
			const datas = new Array(count);
			for (let i = 0; i < count; i++) datas[i] = entries[i].data;
			const noSeq = caps.has(WIRE_NO_SEQ_CAP);
			const payload = wire.encode(event + '-batch', { updates: datas }, state);
			if (payload == null) {
				// The codec declined the batch (older codec, unrepresentable entry):
				// the N sendWire bodies this call replaces.
				let result = 1;
				for (let i = 0; i < count; i++) {
					const p = wire.encode(event, datas[i], state);
					if (p == null) {
						const json = (bodies ? bodies[i] : prefix + envelopeData(datas[i])) + '}';
						try { result = deliveryAuthorization.send(ws, json, false, compress); } catch { counters.closedWsAborts++; return 2; }
						if (result !== 2) bumpOut(ud, json);
						continue;
					}
					if (!isUint8Array(p)) throw new TypeError('sendWireBatch: wire.encode must return Uint8Array or null');
					const schemaVersion = encodedVersion(state, wire, ws, ud, poisonWireState);
					const id = ensureWireId(ws, ud, topic);
					if (id === -1) {
						poisonWireState(ws, ud, wire.capability);
						return sendJsonFrom(i, datas);
					}
					const frame = buildBinaryFrame(schemaVersion, id, 0, p, undefined, noSeq);
					try { result = deliveryAuthorization.send(ws, frame, true, compress, topic); } catch { counters.closedWsAborts++; return 2; }
					if (result !== 2) bumpOut(ud, frame);
					if (result === 2) {
						poisonWireState(ws, ud, wire.capability);
						return sendJsonFrom(i + 1, datas, 2);
					}
				}
				return result;
			}
			if (!isUint8Array(payload)) throw new TypeError('sendWireBatch: wire.encode must return Uint8Array or null');
			const schemaVersion = encodedVersion(state, wire, ws, ud, poisonWireState);
			const id = ensureWireId(ws, ud, topic);
			if (id === -1) {
				// Dropped wire-id announce; the batch encode already advanced this
				// connection's dictionaries, and poisoning handles that desync.
				poisonWireState(ws, ud, wire.capability);
				return sendJsonFrom(0, datas);
			}
			const frame = buildBinaryFrame(schemaVersion, id, 0, payload, undefined, noSeq);
			let result;
			try { result = deliveryAuthorization.send(ws, frame, true, compress, topic); } catch { counters.closedWsAborts++; return 2; }
			if (result !== 2) bumpOut(ud, frame);
			if (result === 2) poisonWireState(ws, ud, wire.capability);
			return result;
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

	registerWireCodec(wireOrPrefix, maybeWire) {
		let prefix;
		let wire;
		if (typeof wireOrPrefix === 'string') {
			prefix = wireOrPrefix;
			wire = maybeWire;
		} else {
			wire = wireOrPrefix;
		}
		_registerWireCodec(wire);
		if (wire && typeof wire.capability === 'string') capCounts.markKnown(wire.capability);
		registerSharedCodecPrefixes(sharedTopicPrefixes, wire, prefix);
	},

	send,

	/**
	 * @param {(userData: any) => boolean} filter
	 * @param {string} topic
	 * @param {string} event
	 * @param {unknown} [data]
	 * @param {{ compress?: boolean } | undefined} [options]
	 * @returns {number}
	 */
	sendTo(filter, topic, event, data, options) {
		if (!checkSendFilter(filter, wsConnections)) return 0;
		const authSnap = deliveryAuthorization.snapshot(data);
		const envelope = envelopePrefix(topic, event) + envelopeData(data) + '}';
		const operation = deliveryAuthorization.begin();
		try {
			const compress = WS_COMPRESSION_ON && Boolean(options && options.compress === true);
			const targets = [];
			let asyncAnswers = 0;
			deliveryAuthorization.checkSize(envelope, topic);
			for (const facade of wsConnections) {
				let userData;
				try {
					userData = /** @type {any} */ (facade).getUserData();
				} catch {
					counters.closedWsAborts++;
					continue;
				}
				const decision = filter(userData);
				if (decision && typeof (/** @type {any} */ (decision).then) === 'function') {
					containFilterRejection(decision, 'sendTo filter', asyncAnswers++);
					if (!counters.sendToAsyncWarned) {
						counters.sendToAsyncWarned = true;
						console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.SENDTO_ASYNC_FILTER,
							'\n  Async filters cannot be used here because sendTo iterates every active\n' +
							'  connection synchronously. Resolve the relevant fields into userData from\n' +
							'  your `upgrade` hook so the filter can read them synchronously.'));
					}
					continue;
				}
				if (decision) targets.push(facade);
			}
			if (targets.length === 0) return 0;
			// The egress decision is pre-hoc over the WHOLE recipient set (there
			// is no mid-walk shedding), and only the filter can name that set.
			let egressTenant = null;
			if (egressGate.armed) {
				egressTenant = resolvePublishTenant(topic);
				// Refused: nothing is sent and the count says so.
				if (!admitPublishEgress(topic, egressTenant, 1, targets.length)) return 0;
			}
			let count = 0;
			const cache = deliveryAuthorization.cache(envelope, topic, event, authSnap);
			const publication = { frame: null };
			for (const facade of targets) {
				let result;
				try {
					result = deliveryAuthorizationArmed
						? deliveryAuthorization.send(facade, envelope, false, compress, null, cache)
						: publishShared(facade, envelope, false, compress, publication);
				} catch { counters.closedWsAborts++; continue; }
				if (statsEnabled && result !== 2) bumpOut(/** @type {any} */ (facade).getUserData(), envelope);
				count++;
			}
			// One egress charge for the delivered set. This lane never feeds the
			// per-topic runaway stats - those keep meaning publish-family calls -
			// but its frames are egress like any other.
			if (count > 0) chargeDirectEgress(topic, egressTenant, count, chargeableBytes(envelope, count));
			return count;
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

	/**
	 * Latest-value-wins coalescing per (connection, key), flushed immediately
	 * and again on every drain. A value JSON cannot carry throws from this
	 * call when it is flushed at once, as `send` would; one flushed later from
	 * a drain is dropped and reported instead.
	 * @param {object} facade
	 * @param {{ key?: string, topic: string, event: string, data?: unknown }} message
	 */
	sendCoalesced(ws, { key, topic, event, data }) {
		const prefix = envelopePrefix(topic, event);
		let userData;
		try { userData = ws.getUserData(); }
		catch { counters.closedWsAborts++; return; }
		let pending = userData[WS_COALESCED];
		if (!pending) {
			pending = new CoalescedQueue();
			userData[WS_COALESCED] = pending;
		}
		assert(pending instanceof Map, 'coalesce.userdata-pending-type', null);
		// At cap with a brand-new key: drop the oldest insertion-order
		// entry. No later value replaces it, so the client has to be told.
		if (pending.size >= MAX_COALESCED_KEYS_PER_CONNECTION && !pending.has(key)) {
			pending.dropOldest();
			skippedEvents.lost(ws, userData);
		}
		const entry = { topic, event, data, prefix };
		const held = pending.size;
		pending.set(key, entry);
		const added = pending.size !== held;
		// Behind backpressure only the newest value is kept; the drain sends it.
		if (pending.awaitingDrain !== true || transportDrained(ws, deliveryAuthorization.armed)) flushCoalescedFor(ws, entry, userData, key);
		// Only a key that waits is kept. Most values have gone out by now.
		if (added && pending.size !== 0) detachName(key);
	},

	/**
	 * Relay a latest-wins coalesced value across sibling workers without
	 * delivering to local connections on this worker.
	 * @param {string} topic
	 * @param {string} event
	 * @param {unknown} [data]
	 * @param {string | null} [coalesceKey]
	 * @param {{ onCommit?: Function } | undefined} [options]
	 * @returns {boolean}
	 */
	relayCoalesced(topic, event, data, coalesceKey, options) {
		const onCommit = readCommitHook(options, 'relayCoalesced');
		envelopePrefix(topic, event);
		const key = coalesceKey == null ? '' : '' + coalesceKey;
		if (!parentPort) {
			if (onCommit !== undefined) {
				if (deliveryAuthorization.deciding) deliveryAuthorization.deferOperation(() => onCommit({ relayed: false }));
				else onCommit({ relayed: false });
			}
			return false;
		}
		const json = envelopeData(data);
		if (deliveryAuthorization.deciding) {
			deliveryAuthorization.deferOperation(() => {
				const admitted = batchRelayCoalesced(topic, event, key, json, onCommit !== undefined);
				if (onCommit !== undefined) onCommit({ relayed: admitted });
			});
			return true;
		}
		const admitted = batchRelayCoalesced(topic, event, key, json, onCommit !== undefined);
		if (onCommit !== undefined) onCommit({ relayed: admitted });
		return true;
	},

	/**
	 * @param {{ windowMs?: number, afterMs?: number, close?: boolean, filter?: (userData: any) => boolean } | undefined} [options]
	 * @returns {number}
	 */
	adviseReconnect(options) {
		const operation = deliveryAuthorization.begin();
		try {
			const compress = WS_COMPRESSION_ON && Boolean(options && /** @type {any} */ (options).compress === true);
			const windowMs = options && typeof options.windowMs === 'number' && options.windowMs > 0
				? Math.floor(options.windowMs) : 0;
			if (windowMs <= 0) return 0;
			const afterMs = options && typeof options.afterMs === 'number' && options.afterMs > 0
				? Math.floor(options.afterMs) : 0;
			const doClose = !options || options.close !== false;
			const filter = options && typeof options.filter === 'function' ? options.filter : null;
			const frame = afterMs > 0
				? '{"type":"reconnect","afterMs":' + afterMs + ',"windowMs":' + windowMs + '}'
				: '{"type":"reconnect","windowMs":' + windowMs + '}';
			let count = 0;
			let asyncAnswers = 0;
			for (const facade of wsConnections) {
				try {
					const userData = /** @type {any} */ (facade).getUserData();
					if (filter) {
						const decision = filter(userData);
						if (decision && typeof (/** @type {any} */ (decision).then) === 'function') {
							containFilterRejection(decision, 'adviseReconnect filter', asyncAnswers++);
							continue;
						}
						if (!decision) continue;
					}
					// end() flushes accepted buffered outbound before the 1001 close
					// frame. A dropped advisory is not counted.
					const result = deliveryAuthorization.control(facade, frame, compress);
					if (result !== 2) bumpOut(userData, frame);
					if (doClose) deliveryAuthorization.end(facade, 1001, 'Server draining');
					count++;
				} catch {
					counters.closedWsAborts++;
				}
			}
			// The advisory is operator-lane egress: it carries no topic and no
			// tenant, so it lands in the worker egress window but sits outside
			// every ceiling - a drain command must not be refusable by a budget.
			if (count > 0) chargeDirectEgress(null, null, count, chargeableBytes(frame, count));
			return count;
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

	request(ws, event, data, options) {
		return requestSocket(ws, event, data, requestTimeoutMs(options), null);
	},

	/**
	 * @param {string} topic
	 * @param {string} event
	 * @param {unknown} [data]
	 * @param {{ timeoutMs?: number } | undefined} [options]
	 */
	requestTopic(topic, event, data, options) {
		const operation = deliveryAuthorization.begin();
		try {
			const timeoutMs = requestTimeoutMs(options);
			const subscribers = subscribersOf(topic);
			const targets = [];
			if (subscribers) {
				for (const rawWs of subscribers) {
					const facade = wsWrappers.get(rawWs);
					if (facade) targets.push(facade);
				}
			}
			// One exact timer for all of them: the wheel can fire up to one tick
			// late, and a silent socket must not hold back the answers in time.
			/** @type {Array<() => void>} */
			const deadline = [];
			const timer = setTimer(() => { for (const expire of deadline) expire(); }, timeoutMs);
			return Promise.all(targets.map((facade) =>
				requestSocket(facade, event, data, timeoutMs, topic, deadline).then(
					(reply) => ({ ok: true, reply }),
					(err) => ({ ok: false, error: (err && err.message) ? err.message : String(err) })
				))).finally(() => clearTimer(timer));
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

	get connections() { return wsConnections.size; },
	get processId() {
		if (processIdValue === null) {
			processIdValue = typeof workerData?.processId === 'string' ? workerData.processId : randomUuid();
		}
		return processIdValue;
	},

	get traceContext() {
		return resolveTraceContext(/** @type {any} */ (this));
	},

	trace,

	/**
	 * Resolve one bounded state-divergence record by opaque id. Topic names are
	 * never present; affected streams are per-primary-lifetime HMAC ids. Do not
	 * expose this method on a public route.
	 *
	 * @param {string} diagnosticId
	 * @returns {any | null}
	 */
	diagnostic(diagnosticId) {
		return divergenceDiagnostics.get(diagnosticId);
	},

	get pressure() {
		// The LIVE snapshot object, mutated in place by the 1 Hz sampler.
		// Consumers must not mutate it; sampledAt null means never sampled.
		return pressureSnapshot;
	},

	get protection() {
		// The live level, or 'normal' for a deployment that never configured a
		// posture (where no machine is built at all). introspect() reads this
		// same getter, so both surfaces move together.
		return counters.activePosture !== null ? counters.activePosture.level : 'normal';
	},

	/**
	 * The active metrics registry: either the registry configured via
	 * `websocket.metrics` / `platform.setMetrics()`, or the adapter's lazily
	 * created built-in Prometheus registry. The adapter populates it with
	 * admission/posture instruments; expose its Prometheus-text output from a
	 * scrape route, e.g. `new Response(platform.metrics.serialize())`.
	 */
	get metrics() {
		const active = counters.activeMetricsRegistry ?? metricsRegistry;
		if (active != null) return active;
		assertMetricsReady(counters);
		if (counters.ensureBuiltInMetrics !== null) return counters.ensureBuiltInMetrics();
		const builtIn = createMetricRegistry({ builtIn: true });
		counters.activeMetricsRegistry = builtIn;
		return builtIn;
	},

	/**
	 * Attach a live metrics registry at runtime (typically inside `init({ platform })`)
	 * so the adapter registers its own instruments - including pre-hook upgrade
	 * refusal counters (`upgrade_rejected_total{reason}`) - directly onto the
	 * application's single shared registry without setting `websocket.metrics` or
	 * bundling a duplicate copy of the metrics module.
	 *
	 * Idempotent when called again with the same registry reference; replaces an
	 * untouched built-in registry; throws if a different configured registry is
	 * already active or if custom metrics were already registered on the built-in
	 * registry.
	 *
	 * @param {any} registry
	 */
	setMetrics(registry) {
		validateMetricsRegistry(registry);
		const current = counters.activeMetricsRegistry ?? metricsRegistry;
		if (current === registry) return;
		if (current != null) {
			if (!isBuiltInMetricsRegistry(current)) {
				throw new Error('Metrics registry is already configured');
			}
			if (hasBuiltInUserMetrics(current)) {
				throw new Error(
					'Cannot replace the built-in metrics registry after metrics were registered on platform.metrics. ' +
					'Call platform.setMetrics(registry) before registering instruments on platform.metrics, or configure websocket.metrics.'
				);
			}
		}
		replaceBuiltInMetrics(counters, current, () => {
			counters.setMetricsHandler?.(registry);
			counters.activeMetricsRegistry = registry;
		});
	},

	/**
	 * Merge adapter samples and any custom instruments on the built-in registry.
	 * @param {{ timeoutMs?: number }} [options]
	 * @returns {Promise<string>}
	 */
	metricsSnapshot(options) {
		if (counters.activeMetricsRegistry == null) assertMetricsReady(counters);
		return metricsSnapshot(options);
	},

	/**
	 * Register a callback fired when the pressure `reason` TRANSITIONS -
	 * at most once per sample tick. Returns the unsubscriber.
	 * @param {(snapshot: object) => void} cb
	 */
	onPressure(cb) {
		if (typeof cb !== 'function') return () => {};
		pressureListeners.add(cb);
		return () => { pressureListeners.delete(cb); };
	},

	/**
	 * Register a callback handed the window's top publishers once per sample
	 * window. Returns the unsubscriber.
	 * @param {(top: Array<object>) => void} cb
	 */
	onPublishRate(cb) {
		if (typeof cb !== 'function') return () => {};
		publishRateListeners.add(cb);
		return () => { publishRateListeners.delete(cb); };
	},

	/**
	 * Server-side subscribe with the app's authorization hook. Returns null
	 * on success, the denial reason string on failure.
	 * @param {object} facade
	 * @param {string} topic
	 * @returns {Promise<string | null>}
	 */
	async subscribe(facade, topic) {
		if (!isValidWireTopic(topic, true)) return 'INVALID_TOPIC';
		detachName(topic);
		let ud;
		try {
			ud = /** @type {any} */ (facade).getUserData();
		} catch {
			counters.closedWsAborts++;
			return null;
		}
		const subs = ud[WS_SUBSCRIPTIONS];
		// The subscription slot is assigned a Set once at open and never reassigned;
		// a non-Set here is unrecoverable heap/dispatch corruption. One instanceof
		// guard, identical in cost to the assert it replaces. A freed handle is
		// caught above and returns early, so this only runs on a live connection.
		fatal(subs instanceof Set, 'subs.shape', null);
		if (isSettledSubscriptionRegistry(subs)) {
			counters.closedWsAborts++;
			return null;
		}
		const held = subs.has(topic);
		if (held && !membershipUnconfirmed(ud, topic)) {
			confirmServerGrant(subs, topic);
			return null;
		}
		if (exceedsSubscriptionCap({ held, size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) return 'RATE_LIMITED';
		const pending = pendingSubscribeTotal(ud);
		if (!canSubscribeImmediately(topic, wsModule, held, pending)) {
			const counted = beginSubscribeCheck(facade, pending);
			if (counted === null) {
				noticeSubscribeLoop();
				return 'RATE_LIMITED';
			}
			// Track the in-flight subscribe so a revocation landing during the
			// hook await can cancel it: platform.unsubscribe tombstones the topic
			// in the pending set and the landing below discards the grant instead
			// of subscribing.
			const pendingToken = beginPendingSubscribe(ud, topic, held, true);
			let denial;
			try { denial = await runUserSubscribeGate(facade, topic, 'platform'); }
			finally { endSubscribeCheck(counted); }
			// A closed socket is a counted abort on the programmatic path.
			if (isSettledSubscriptionRegistry(subs) || (denial !== null && isSubscriptionSettled(facade))) {
				settlePendingSubscribe(ud, topic, pendingToken);
				counters.closedWsAborts++;
				return null;
			}
			if (denial !== null) {
				if (settleDeniedSubscribe(ud, topic, pendingToken, subs.has(topic)) === 'deny-unwind') {
					unwindRevokedMembership(facade, topic);
					runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: ud[WS_PLATFORM] });
				}
				return denial;
			}
			// Re-check after the await: a concurrent subscribe may have raced
			// through while the hook ran. The membership's provenance decides
			// whether this attempt acks it or unwinds it.
			const heldAfter = subs.has(topic);
			if (heldAfter) {
				const heldVerdict = settleHeldSubscribe(ud, topic, pendingToken);
				if (heldVerdict === 'ack') {
					confirmServerGrant(subs, topic);
					return null;
				}
				if (heldVerdict === 'deny-unwind') {
					unwindRevokedMembership(facade, topic);
					runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: ud[WS_PLATFORM] });
				}
				return 'FORBIDDEN';
			}
			if (exceedsSubscriptionCap({ held: heldAfter, size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
				// The hook admitted the topic and may have set up state for it (a
				// plugin join, whose tap can take the last slot), so it is told.
				if (settleDeniedSubscribe(ud, topic, pendingToken, true) === 'deny-unwind') {
					runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: ud[WS_PLATFORM] });
				}
				return 'RATE_LIMITED';
			}
			if (!landPendingSubscribe(facade, ud, topic, pendingToken)) return 'FORBIDDEN';
		}
		try {
			subscribeRecorded(facade, subs, topic);
		} catch {
			counters.closedWsAborts++;
			return null;
		}
		confirmServerGrant(subs, topic);
		addLogicalSubscription(subs, topic, true);
		// Programmatic join of an already-shared topic cohorts the socket too.
		const sharedEntry = resolveSharedTopicOnSubscribe(topic);
		if (sharedEntry !== undefined) joinSharedCohort(facade, /** @type {any} */ (facade).getUserData(), topic, sharedEntry);
		return null;
	},

	/**
	 * Pure gate: consult the hook chain without subscribing.
	 * @param {object} facade
	 * @param {string} topic
	 * @param {{ requireGrant?: boolean, tap?: string, tapOnly?: boolean } | undefined} [options] `tap`
	 *   names the plugin's own channel of the topic, whose confirmed membership counts as well
	 * @returns {Promise<string | null>}
	 */
	async checkSubscribe(facade, topic, options) {
		if (!isValidWireTopic(topic, options && options.requireGrant ? ALLOW_NON_ASCII_TOPICS : true)) {
			return 'INVALID_TOPIC';
		}
		const requireGrant = Boolean(options && options.requireGrant);
		let observerRequiresMembership = false;
		if (requireGrant) {
			observerRequiresMembership = requiresObserverMembership(wsModule.subscribe, wsModule.subscribeBatch);
			const granted = observableSubscriptions(facade, topic);
			if (granted === undefined) { counters.closedWsAborts++; return 'FORBIDDEN'; }
			if (deniesUngrantedObserve(wireSubscribeArmed(subscribeAuth.enabled, facade.getUserData()), observerRequiresMembership, granted, topic, facade, options)) {
				noticeUnheldSnapshot(facade, topic, subscribeAuth.enabled, workerData?.startupNotices);
				return 'FORBIDDEN';
			}
		}
		const counted = beginSubscribeCheck(facade);
		if (counted === null) {
			noticeSubscribeLoop();
			return 'RATE_LIMITED';
		}
		let denial;
		try { denial = await askHookAlone(facade, topic, () => runUserSubscribeGate(facade, topic, requireGrant ? 'observer' : 'check')); }
		finally { endSubscribeCheck(counted); }
		if (denial !== null) return denial;
		if (requireGrant) {
			// Re-read after the async hook: a grant revoked inside that await
			// must not produce an allow answer after it is gone.
			const granted = observableSubscriptions(facade, topic);
			if (granted === undefined) { counters.closedWsAborts++; return 'FORBIDDEN'; }
			if (deniesUngrantedObserve(wireSubscribeArmed(subscribeAuth.enabled, facade.getUserData()), observerRequiresMembership, granted, topic, facade, options)) {
				return 'FORBIDDEN';
			}
		}
		return null;
	},

	/**
	 * @param {'legacy' | 'strict'} [mode]
	 */
	authorizeWireSubscribe(mode = 'legacy') {
		if (mode !== 'legacy' && mode !== 'strict') {
			throw new TypeError("authorizeWireSubscribe mode must be 'legacy' or 'strict'");
		}
		const tightened = !subscribeAuth.enabled || (mode === 'strict' && !subscribeAuth.strict);
		subscribeAuth.enabled = true;
		if (mode === 'strict') subscribeAuth.strict = true;
		if (tightened) {
			for (const facade of wsConnections) {
				recheckWireSubscriptions(facade, !subscribeAuth.strict && hasUserSubscribeHook(),
					(topic, ref) => sendSubscribeDenied(facade, topic, ref, 'FORBIDDEN'));
			}
		}
		return subscribeAuth.strict ? 'strict' : 'legacy';
	},

	/**
	 * Late calls find the memberships of a closed socket already deducted. If it
	 * refuses the removal, return `false` without running the unsubscribe hook.
	 *
	 * @param {object} facade
	 * @param {string} topic
	 * @returns {boolean}
	 */
	unsubscribe(facade, topic) {
		let ud;
		try {
			ud = /** @type {any} */ (facade).getUserData();
		} catch {
			counters.closedWsAborts++;
			return false;
		}
		const subs = ud[WS_SUBSCRIPTIONS];
		assert(subs instanceof Set, 'subs.shape-unsubscribe', null);
		// Cancel any subscribe still parked in its authorization hook - a
		// revoke must not be re-installed by a parked attempt landing later.
		const cancelledPending = tombstonePendingSubscribe(ud, topic);
		// Revoking read access revokes WRITE access with it.
		if (ud[WS_PUBLISH_GRANT] === topic) ud[WS_PUBLISH_GRANT] = undefined;
		// And the observer taps a plugin registered on this topic.
		releaseDerivedSubscriptions(facade, topic);
		if (!subs.has(topic)) return leaveDirect(facade, subs, topic) || cancelledPending;
		try {
			unsubscribeRecorded(facade, subs, topic);
		} catch {
			counters.closedWsAborts++;
			return false;
		}
		removeLogicalSubscription(subs, topic);
		if (sharedTopics.has(topic)) leaveSharedCohort(facade, /** @type {any} */ (facade).getUserData(), topic);
		const evictedTopicIds = evictUnsubscribedTopicWireIds(ud, WS_TOPIC_IDS, WS_SUBSCRIPTIONS);
		if (evictedTopicIds.length > 0 && !isClosePending(facade) && ud[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
			sendWireRetirement(facade, evictedTopicIds, sendControl);
		}
		runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: ud[WS_PLATFORM] });
		return true;
	},

	// Client-publish authorization (the `game` lane). A connection is bound
	// to exactly one topic it may publish to via a topicless `game` frame.
	grantPublish(facade, topic) {
		// The per-room seq and sender-excluding walk are worker-local. Refuse
		// the first grant in a multi-I/O-worker topology instead of
		// authorizing a lane that would silently omit remote participants and
		// fork its sequence.
		assertGameLaneClusterSafe();
		// The same name rule platform.subscribe applies: a room no client can
		// name is not granted.
		if (!isValidWireTopic(topic, true)) return false;
		let ud;
		try { ud = reportsClosed(facade) ? null : /** @type {any} */ (facade).getUserData(); } catch { ud = null; }
		if (!ud) { counters.closedWsAborts++; return false; }
		detachName(topic);
		ud[WS_PUBLISH_GRANT] = topic;
		return true;
	},
	revokePublish(facade) {
		let ud;
		try {
			ud = /** @type {any} */ (facade).getUserData();
		} catch {
			counters.closedWsAborts++;
			return false;
		}
		if (!ud || ud[WS_PUBLISH_GRANT] === undefined) return false;
		ud[WS_PUBLISH_GRANT] = undefined;
		return true;
	},
	publishGrant(facade) {
		try {
			return /** @type {any} */ (facade).getUserData()?.[WS_PUBLISH_GRANT] ?? null;
		} catch {
			counters.closedWsAborts++;
			return null;
		}
	},

	/**
	 * Stamp the room seq and fan the game envelope out excluding the sender.
	 * @param {object} senderWs - facade or raw socket
	 * @param {string} topic
	 * @param {string} event
	 * @param {unknown} data
	 * @param {string | number} [id]
	 * @returns {{ seq: number | null, delivered: number }}
	 */
	publishGame(senderWs, topic, event, data, id) {
		// The room sequencer belongs to the single socket-owning I/O worker.
		assertGameLaneClusterSafe();
		if (deliveryAuthorization.deciding) {
			const captured = captureGamePublish(senderWs, topic, event, data, id, false);
			captured.epoch = readPublishEpoch(platform, topic, topicEpochValue);
			deliveryAuthorization.deferOperation(() => publishObservedGame(senderWs, topic, event, data, id, captured));
			return { seq: null, delivered: 0 };
		}
		if (deliveryObserver.armed) return publishObservedGame(senderWs, topic, event, data, id, null);
		return publishGameToRoom(senderWs, topic, event, data, id, null);
	},

	/** What the readiness route answers: true from the end of warmup until shutdown begins. */
	get ready() { return !counters.draining; },
	get assertions() { return readAssertionCounts(); },

	get closedWsAborts() { return counters.closedWsAborts; },

	introspect() {
		const p = /** @type {any} */ (this).pressure;
		return {
			connections: wsConnections.size,
			closedWsAborts: counters.closedWsAborts,
			protection: /** @type {any} */ (this).protection,
			maxPayloadLength: /** @type {any} */ (this).maxPayloadLength,
			versions: { ...runtimeVersionInfo },
			pressure: {
				sampledAt: p.sampledAt ?? null,
				stale: p.stale === true,
				active: p.active,
				reason: p.reason,
				inflightRequests: p.inflightRequests,
				baseReason: p.baseReason,
				protection: p.protection,
				value: p.value ?? 0,
				subscriberRatio: p.subscriberRatio,
				publishRate: p.publishRate,
				memoryMB: p.memoryMB,
				maxBufferedBytes: p.maxBufferedBytes ?? 0,
				backpressuredConnections: p.backpressuredConnections ?? 0,
				droppedFrames: p.droppedFrames ?? 0,
				droppedBytes: p.droppedBytes ?? 0,
				egress: {
					deliveries: p.egress?.deliveries ?? 0,
					bytes: p.egress?.bytes ?? 0,
					refusedTopic: p.egress?.refusedTopic ?? 0,
					refusedTenant: p.egress?.refusedTenant ?? 0
				}
			},
			assertions: Object.fromEntries(readAssertionCounts()),
			// Metadata only: the evidence behind an entry needs its exact id
			// through `platform.diagnostic()`.
			diagnostics: {
				retained: divergenceDiagnostics.size,
				recent: divergenceDiagnostics.list()
			}
		};
	},

	/** @param {string} topic */
	subscribers(topic) {
		return numSubscribers(topic);
	},

	isWarmupRequest,

	/**
	 * @param {string} topic
	 * @param {(ws: object, userData: object) => void} fn
	 */
	forEachSubscriber(topic, fn) {
		// A copy: the callback may join or leave sockets while it runs.
		for (const rawWs of [...(subscribersOf(topic) ?? [])]) {
			// A close hook still finds its own connection here.
			const facade = rawWs.readyState === OPEN || rawWs === counters.closeHookSocket ? wsWrappers.get(rawWs) : undefined;
			if (!facade || !wsConnections.has(facade) || !subscribersOf(topic)?.has(rawWs)) continue;
			fn(facade, facade.getUserData());
		}
	},

	get maxPayloadLength() { return (WS_OPTIONS && WS_OPTIONS.maxPayloadLength) || 1024 * 1024; },

	/** @param {object} facade */
	bufferedAmount(facade) {
		try {
			return /** @type {any} */ (facade).getBufferedAmount() + deliveryAuthorization.pendingBytes(facade);
		} catch {
			return 0;
		}
	},

	/** @param {string} name */
	topic: createTopicHelperCache((topic, event, data, options) => platform.publish(topic, event, data, options)),

	/** @param {string} name */
	[WS_SYNC_TOPIC_EPOCH](topic, epoch) {
		if (isReplayGenerationEpoch(epoch) && topicEpochValue(topic) !== epoch) overrideTopicEpoch(topic, epoch);
	},
	topicEpoch(name) {
		return topicEpochValue(name);
	},

	/**
	 * Mint this topic a fresh seq-space generation on THIS worker, so every
	 * offset a client recorded under the previous epoch mismatches at its next
	 * resume and cold-rehydrates instead of gap-filling. The escape hatch for
	 * changing a topic's seq AUTHORITY: the explicit lane is single-authority
	 * per topic, and moving a topic between authorities - counter to external
	 * allocator, one partition to another, a reset store - leaves client
	 * offsets pointing into a seq space that no longer continues them.
	 * Worker-local: call it on each worker where the authority change lands
	 * (app code runs on every worker), and the equality-only epoch repudiates
	 * old offsets everywhere identically. The subscribe ack and every resume
	 * compare pick the new value up through `topicEpoch` above.
	 *
	 * @param {string} topic
	 * @returns {number} the minted epoch, as topicEpoch(topic) now answers
	 */
	bumpTopicEpoch(topic) { return mintTopicEpoch(topic); },

	now,
	monotonic: monotonicNow,
	random: {
		float: randomFloat,
		u32: randomU32,
		uuid: randomUuid,
		bytes: randomBytes
	},
	hlc: createHlc()
};
advertiseReplayAuthority(platform, subscribedTopics);

// Captured at platform construction so internal delegation, relay, and
// deliverReceived invoke the built-in methods directly, never a
// caller-installed external-bus wrapper on `platform` (which would otherwise
// double-intercept batch/slow-path calls, loop back onto the bus, or receive
// private RELAY_RECEIVE symbols).
const builtinPublish = platform.publish;
const builtinSend = platform.send;
const builtinPublishWire = platform.publishWire;
const builtinPublishWireBatch = platform.publishWireBatch;
const builtinSendWire = platform.sendWire;
const builtinSendWireBatch = platform.sendWireBatch;
const builtinBatch = platform.batch;
const builtinPublishBatched = platform.publishBatched;
const builtinDeliverReceived = platform.deliverReceived;

/** @type {((name: string) => object) | null} */

const coalescedContinuations = new WeakSet();

/** Report a dropped entry with private identifier fields and bounded application error text. */
function reportCoalescedFailure(userData, msg, key, err) {
	try {
		emitOperationalEvent({
			source: 'svelte-adapter-ws',
			component: 'runtime.websocket',
			event: 'ws.send-coalesced.unserializable',
			severity: 'error',
			dataClass: 'application',
			message: 'A queued sendCoalesced value could not be sent and was dropped.',
			attributes: {
				errorId: ADAPTER_ERROR_IDS.COALESCED_UNSERIALIZABLE,
				requestId: userData[WS_PLATFORM]?.requestId ?? null,
				key: privateValueMetadata(key, 'coalesced-key'),
				topic: privateValueMetadata(msg.topic, 'topic'),
				event: privateValueMetadata(msg.event, 'event'),
				error: diagnosticError(err)
			}
		});
	} catch { /* reporting must not escape drain */ }
}

/**
 * Drain any pending coalesce-by-key messages on a single connection.
 * Serializes lazily: only the surviving (latest) value per key pays
 * JSON.stringify cost.
 *
 * A value JSON cannot carry (a BigInt, a cycle, a throwing `toJSON`, a
 * function) is dropped here and the rest of the queue still goes out. When
 * the value is the one the caller of `sendCoalesced` just set, the flush is
 * running inside that call, so the caller gets the TypeError exactly as
 * `send` would give it. Any other failing entry was set while the socket was
 * backpressured and is being flushed from the drain callback, where a throw
 * would take the worker down, so it is reported instead.
 *
 * @param {any} ws
 * @param {object} [callerEntry] the entry the calling `sendCoalesced` just set
 * @param {any} [callerUserData] that caller's `ws.getUserData()`
 * @param {string} [callerKey] the key it set `callerEntry` under
 */
export function flushCoalescedFor(ws, callerEntry, callerUserData, callerKey) {
	let userData = callerUserData;
	if (userData === undefined) {
		try { userData = ws.getUserData(); }
		catch { counters.closedWsAborts++; return; }
	}
	const pending = userData[WS_COALESCED];
	if (!pending) return;
	// Any flush ends the wait, an empty one too: the value that met pressure may
	// have been the last one, and the next sendCoalesced must flush at once.
	pending.startFlush();
	if (pending.size === 0) return;
	assert(pending instanceof Map, 'coalesce.pending-type', null);
	let aborted = false;
	let pressured = false;
	let callerError = null;
	// One scope for every value this flush sends.
	let yielded;
	const fanout = deliveryAuthorization.begin();
	try {
		/** @param {any} msg @param {string} key */
		const send = (msg, key) => {
			if (aborted) return 2;
			assert(typeof msg.topic === 'string', 'coalesce.entry-topic-type', null);
			assert(typeof msg.event === 'string', 'coalesce.entry-event-type', null);
			let payload;
			let failure;
			try {
				const body = JSON.stringify(msg.data ?? null);
				if (typeof body === 'string') payload = msg.prefix + body + '}';
			}
			catch (err) { failure = err; }
			// A serializer may have queued a newer value for this key.
			const current = pending.get(key);
			if (current !== msg) {
				if (current !== undefined) {
					// Dropped on a later pass than the caller's own flush, so
					// it is always reported, never thrown.
					const err = supersededCoalesced(pending, key, msg, current);
					if (err !== null) reportCoalescedFailure(userData, current, key, err);
				}
				return 1;
			}
			if (payload === undefined) {
				const err = isNativeError(failure) ? failure : new TypeError('sendCoalesced data has no JSON form');
				if (msg === callerEntry) callerError = err;
				else reportCoalescedFailure(userData, msg, key, err);
				return 1;
			}
			let result;
			try { result = deliveryAuthorization.sendReplaceable(ws, payload); }
			catch {
				// Socket closed mid-drain. There will be no further `drain`
				// event to retry on, so dropping the rest of the buffer is the
				// only correct outcome - returning 0 (enqueued-under-backpressure,
				// which is drainCoalesced's "stop" signal) clears the current
				// entry and halts the loop; `pending.clear()` below wipes the rest.
				counters.closedWsAborts++;
				aborted = true;
				return 0;
			}
			// `result` is the raw send status and MUST propagate to
			// drainCoalesced: 1=sent removes the entry and continues; 0=enqueued-
			// under-backpressure removes it and halts; 2=dropped (or refused while
			// the delivery policy holds frames or decides) retains the entry for the
			// next drain or idle flush. Without the explicit return every refused
			// value would be removed as if it had been sent.
			if (result !== 2) bumpOut(userData, payload);
			else if (!deliveryAuthorizationArmed) skippedEvents.kept(ws);
			if (result !== 1) pressured = true;
			return result;
		};
		// The caller set its entry just before this flush, so a queue of one
		// holds exactly that entry: the idle-socket case.
		yielded = callerKey !== undefined && pending.size === 1
			? drainCoalescedEntry(pending, callerKey, callerEntry, send)
			: drainCoalesced(pending, send);
		// Set before the scope closes: a delivery decision that refused the
		// value runs the idle handler from finish(), which flushes again.
		if (pressured && !aborted) pending.awaitingDrain = true;
	} finally {
		deliveryAuthorization.finish(fanout);
	}
	if (aborted) pending.clear();
	else if (yielded && !coalescedContinuations.has(pending)) {
		coalescedContinuations.add(pending);
		setTimer(() => {
			coalescedContinuations.delete(pending);
			if (!wsConnections.has(ws)) { pending.clear(); return; }
			try { flushCoalescedFor(ws); } catch { pending.clear(); }
		}, 0);
	}
	if (callerError !== null) throw callerError;
}

// - Cross-worker relay receive -----------------------------------------------

/**
 * Codec-aware relay receive: a sibling worker relayed a wire publish carrying
 * the codec's `capability` and `{ event, data }` alongside the JSON envelope.
 * When this worker has the codec registered AND a local connection advertises
 * the capability, re-encode binary locally by re-entering publishWire with the
 * origin's seq (no re-stamp), the relay marker that forces the re-relay
 * decision off by itself, and the
 * origin's compress intent (re-gated by this worker's own compressor).
 *
 * Returns false - the caller (relayPublish) then takes the plain JSON fan-out -
 * when no codec is registered for the capability or no local connection
 * advertises it, so the no-binary-subscriber worker stays on the cheaper
 * envelope path instead of entering the per-subscriber walk to hand everyone
 * JSON.
 *
 * @param {string} topic
 * @param {string} event
 * @param {any} data
 * @param {string} capability
 * @param {number | null} seq - The origin worker's stamped per-topic seq, carried verbatim.
 * @param {boolean} [compress] - The origin's compress intent (re-gated locally).
 * @returns {boolean}
 */
export function relayPublishWire(topic, event, data, capability, seq, compress, epoch = null) {
	const codec = getWireCodec(capability);
	if (!codec) return false;
	if (!capCounts.has(capability)) return false;
	// The token rides beside the options object, not inside it, and the seq
	// beside the token. `relay: false` is gone because the token forces that
	// decision off on its own: two settings that must agree are one that can
	// be forgotten, and forgetting this one sends the frame back around the
	// workers.
	builtinPublishWire.call(platform, topic, event, data, codec, { compress, epoch }, RELAY_RECEIVE, seq);
	return true;
}

/**
 * The capability a client advertises to say it can act on a gap marker: drop
 * the resume offset that has already stepped past a hole, and re-snapshot.
 * The bundled client always advertises it (src/client.js), so this is a
 * negotiation with older or third-party clients, not with ours.
 */
export const RELAY_RESYNC_CAP = 'relay.resync:1';

/**
 * Tell the affected subscribers that this worker lost frames they were owed.
 *
 * The operator hears through the diagnostic event; this is the CLIENTS
 * hearing. A subscriber whose resume offset has already stepped past the hole
 * would otherwise gap-fill straight over it and never know, so each gapped
 * topic gets two things: the marker, pushed to every opted-in subscriber, and
 * a freshly minted topic generation installed HERE - the only worker whose
 * current answer a pre-loss offset can still match - so a client that was not
 * reachable now cold-rehydrates at its next resume instead.
 *
 * Reserved lanes (a `__`-prefixed topic) and topics outside the sequence
 * registry are skipped: they carry no resume offset to poison.
 *
 * @param {Array<{ topic: string, count: number }>} gaps
 * @returns {Map<string, { signalled: number, closed: number, epoch: number }>}
 */
export function signalRelayGaps(gaps, rehydrate = false) {
	const operation = deliveryAuthorization.begin();
	try {
		/** @type {Map<string, { lost: number, marker: string, signalled: number, closed: number, epoch: number }>} */
		const byTopic = new Map();
		for (const gap of gaps) {
			if (gap.topic.charCodeAt(0) === 95 && gap.topic.charCodeAt(1) === 95) continue;
			if (!gap.previouslySequenced && !maxSeenSeq.has(gap.topic) && !hasRetiredRelaySequence(gap.topic)) continue;
			const entry = byTopic.get(gap.topic);
			if (entry === undefined) byTopic.set(gap.topic, { lost: gap.count, marker: '', signalled: 0, closed: 0, epoch: 0 });
			else entry.lost += gap.count;
		}
		if (byTopic.size === 0) return byTopic;
		for (const [topic, entry] of byTopic) {
			// De-herd the re-snapshot the marker provokes: a busy topic asks its
			// subscribers to spread their follow-up over a window rather than
			// arriving together.
			const jitterMs = Math.min(2000, numSubscribers(topic));
			entry.marker =
				'{"topic":' + JSON.stringify('__replay:' + topic) +
				(rehydrate ? ',"event":"rehydrate","data":{}' : ',"event":"gap","data":{"lost":' + entry.lost + '}') +
				(jitterMs > 0 ? ',"j":' + jitterMs : '') + '}';
			// The durable half: mint the topic's new generation and install it on
			// THIS worker - the only worker whose current answer a pre-loss offset
			// can still match. The mint precedes the walk so a subscriber
			// signalled below and one that resumes a moment later read one
			// consistent epoch.
			entry.epoch = mintTopicEpoch(topic);
		}
		for (const facade of wsConnections) {
			let ud;
			try { ud = /** @type {any} */ (facade).getUserData(); } catch { counters.closedWsAborts++; continue; }
			const caps = ud[WS_CAPS];
			if (caps === undefined || !caps.has(RELAY_RESYNC_CAP)) continue;
			const subs = ud[WS_SUBSCRIPTIONS];
			if (!subs) continue;
			let gone = false;
			for (const [topic, entry] of byTopic) {
				if (gone || !receivesTopic(subs, topic)) continue;
				let result;
				try { result = deliveryAuthorization.control(facade, entry.marker); }
				catch { counters.closedWsAborts++; gone = true; continue; }
				if (result === 2) {
					// The socket cannot even take the marker, so it cannot be told.
					// Closing it is what forces the reconnect that repairs it.
					try { deliveryAuthorization.endForRecovery(facade, 'Resync required'); entry.closed++; }
					catch { counters.closedWsAborts++; }
					gone = true;
					continue;
				}
				bumpOut(ud, entry.marker);
				entry.signalled++;
			}
		}
		/** @type {Map<string, { signalled: number, closed: number, epoch: number }>} */
		const outcomes = new Map();
		for (const [topic, entry] of byTopic) outcomes.set(topic, { signalled: entry.signalled, closed: entry.closed, epoch: entry.epoch });
		return outcomes;
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

/** Invalidate a relay stream whose continuity can no longer be proved. */
export function signalRelayStreamReset(topic, previouslySequenced = false) {
	if (topic.charCodeAt(0) === 95 && topic.charCodeAt(1) === 95) return;
	if (!previouslySequenced && !maxSeenSeq.has(topic) && !hasRetiredRelaySequence(topic)) return;
	if (numSubscribers(topic) === 0) { mintTopicEpoch(topic); return; }
	signalRelayGaps([{ topic, count: 0, previouslySequenced }], true);
}

/**
 * Deliver a publish relayed from a sibling worker to this worker's local
 * subscribers. The frame arrives pre-stamped and pre-serialized: the carried
 * seq is metadata, never re-stamped, and nothing here re-relays (the primary
 * already forwarded the frame to every other worker).
 *
 * @param {string} topic
 * @param {string} envelope - Pre-serialized JSON envelope.
 * @param {boolean} [compress] - Per-frame compress intent carried across the
 *   worker boundary; re-gated by this worker's compressor.
 * @param {number | null} [seq] - The originator's stamped per-topic seq,
 *   carried as explicit metadata so a receiver never re-parses the envelope.
 * @param {string} [capability] - A registered wire codec's capability token;
 *   its presence is the sole signal that a binary re-encode was intended.
 * @param {string} [event] - The publish event name, for the codec re-encode.
 * @param {any} [data] - The raw publish payload, for the codec re-encode.
 * @param {number} [origin] - The sending worker's thread id.
 * @param {number} [ord] - That worker's per-topic relay ordinal for this frame.
 * @param {number} [birth] - When that worker opened this topic's relay stream.
 * @param {number} [generation] - Monotonic stream generation for eviction-safe
 *   reopen tracking. origin/ord/birth/generation are the frame's stream
 *   identity: they travel on the wire for receiver-side contiguity tracking,
 *   and delivery never depends on them.
 */
export function relayPublish(topic, envelope, compress, seq, capability, event, data, origin, ord, birth, generation, epoch = null) {
	const operation = deliveryAuthorization.begin();
	try {
		// Hard tier: a non-string topic or an empty/non-string envelope arriving
		// from a sibling worker (trusted, same codebase) means the cross-worker
		// relay serialization is structurally broken - publishing it would
		// misroute or send garbage to every local subscriber and, transitively,
		// cluster-wide. That is not recoverable by dropping one frame, so it
		// escalates to a deferred worker restart rather than a soft log.
		fatal(typeof topic === 'string', 'relay.topic-type', { topic: typeof topic });
		fatal(typeof envelope === 'string' && envelope.length > 0, 'relay.envelope-type', {
			envelopeType: typeof envelope,
			envelopeLen: typeof envelope === 'string' ? envelope.length : null
		});
		// Production fatal defers the exit past this frame, so without this return
		// the dying frame would still hand the garbage to every local subscriber,
		// which the escalation must prevent.
		if (typeof topic !== 'string' || typeof envelope !== 'string' || envelope.length === 0) return;
		// The carried seq advances this worker's observed watermark whether or
		// not it has a local subscriber, so every worker that receives the frame
		// converges. recordSeen ignores a non-number seq, which is how a
		// { seq: false } topic stays out of the comparison.
		recordSeen(maxSeenSeq, topic, seq, seqBound);
		// A maximum only ever reveals a lost TAIL. The per-origin relay ordinal
		// is dense by construction, so a hole in it is a dropped frame and this
		// worker can decide that alone.
		if (streamTracking.enabled) {
			recordOriginStream(originStreams, topic, origin, ord, birth, relayAttach.at, processMonotonicNow, signalRelayStreamReset, generation);
		}
		if (workerRelay.receivers.size > 0 && receiveRelayed(topic, null, event, data, envelope, platform)) {
			if (relayWatch.active) relayWatch.received(topic, envelope);
			return;
		}
		// Codec-aware relay: a set `capability` always travels with its payload
		// and only for a codec the origin found in its registry; the gate keys on
		// `capability` alone, not on `data`, because a codec may legitimately
		// encode an undefined payload (an event-only or tick frame). The local
		// re-encode carries the relay marker, so it never re-relays and cannot loop.
		if (capability === undefined || !relayPublishWire(topic, event, data, capability, seq ?? null, compress, epoch)) {
			const settlement = deliveryObserver.armed ? deliveryObserver.askEnvelope(topic, envelope, numSubscribers(topic)) : null;
			walkAccepted = false;
			let reached = false;
			try {
				if (settlement !== false) {
					// Seq stamp is already in the envelope (origin worker stamped it).
					// A connection still recovering this topic gets the frame at its flush.
					if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress === true, epoch);
					const compressGated = WS_COMPRESSION_ON && compress === true;
					reached = isGapNotice(topic, envelope) ? fanOutGapNotice(topic, envelope, compressGated) : fanOut(topic, envelope, null, compressGated);
				}
			} finally {
				if (settlement) deliveryObserver.settle(topic, settlement, walkAccepted);
			}
			counters.publishOutcomeHook?.(reached);
		}
		if (relayWatch.active) relayWatch.received(topic, envelope);
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

/**
 * Re-dispatch a relayed publishBatched call from another worker. The
 * fast/slow detection (all-see-all + everyone batch-capable) is re-run
 * against THIS worker's local subscriber set: a worker with a different cap
 * profile or different subscription overlap may take the slow path even when
 * the originating worker took the fast path. Seqs were stamped by the
 * originator and ride along in each per-event envelope; nothing here
 * re-stamps and nothing re-relays.
 *
 * @param {Array<import('./relay.js').RelayBatchedEntry>} events
 *   The batched-lane entry contract, declared at the sender boundary
 *   (relay.js) and asserted below: the envelope travels under `env`, NOT
 *   `envelope` (the single-publish lane's field name).
 * @param {boolean} [compress] - Batch-level compress intent from the
 *   originating worker; re-gated by this worker's compressor.
 */
export function relayPublishBatched(events, compress) {
	/** @type {any[]} */
	let asked = [];
	const operation = deliveryAuthorization.begin();
	try {
		if (!Array.isArray(events) || events.length === 0) return;
		// Hard tier, same trust class as relayPublish above: a malformed entry
		// from a sibling worker means the batched-lane serialization itself is
		// broken, and one systematic fault can corrupt any entry, not just the
		// first - so every entry is vetted before any of them fans out. The
		// return matters in production, where fatal defers the exit past this
		// frame: the batch is the fault unit and none of it may be delivered.
		for (let i = 0; i < events.length; i++) {
			const entry = events[i];
			// A lost element (null/undefined entry) is the most plausible
			// serialization fault of all and must reach the same hard tier, not
			// throw a raw TypeError out of the message handler.
			const entryOk = entry !== null && typeof entry === 'object';
			const topicOk = entryOk && typeof entry.topic === 'string';
			const envOk = entryOk && typeof entry.env === 'string' && entry.env.length > 0;
			fatal(topicOk, 'relay.batched-topic-type', {
				index: i, topic: entryOk ? typeof entry.topic : String(entry)
			});
			fatal(envOk, 'relay.batched-env-type', {
				index: i,
				envType: entryOk ? typeof entry.env : String(entry),
				envLen: envOk ? entry.env.length : null
			});
			if (!topicOk || !envOk) return;
		}
		// The batch arrived as ONE frame but carries a publish per event, so each
		// event advances its own topic's watermark and its own origin stream -
		// ungated by the fan-out decision below and by whether this worker holds
		// a local subscriber.
		for (let i = 0; i < events.length; i++) {
			recordSeen(maxSeenSeq, events[i].topic, events[i].seq, seqBound);
			if (streamTracking.enabled) {
				recordOriginStream(originStreams, events[i].topic, events[i].origin, events[i].ord, events[i].birth,
					relayAttach.at, processMonotonicNow, signalRelayStreamReset, events[i].generation);
			}
		}

		const compressGated = WS_COMPRESSION_ON && compress === true;

		// A relayed entry has no compression of its own, which a frame taken
		// apart for a reader who left one of its topics needs.
		const own = events.map(({ topic, env }) => ({ topic, env, compress: compressGated, settlement: undefined, accepted: false }));
		if (deliveryObserver.armed) askEvents(asked = own);
		const local = [];
		for (let i = 0; i < events.length; i++) {
			if (own[i].settlement === false) continue;
			local.push(own[i]);
			if (resumeBuffers.size > 0) captureResumeFrame(events[i].topic, events[i].seq, events[i].env, compress === true, events[i].epoch);
		}
		if (local.length > 0) {
			const firstTopic = local[0].topic;
			const batchTopics = local.every((entry) => entry.topic === firstTopic) ? null : new Set(local.map((entry) => entry.topic));
			if (batchFastPathEligible(firstTopic, batchTopics) && (allKnowGapNotices() || !local.some(({ topic, env }) => isGapNotice(topic, env)))) {
				const reached = deliverBatchedEnvelopes(local, firstTopic, batchTopics, compressGated);
				counters.publishOutcomeHook?.(reached);
			} else for (const entry of local) fanOutEntry(entry, compressGated);
		} else counters.publishOutcomeHook?.(false);
	} finally {
		settleEvents(asked);
		deliveryAuthorization.finish(operation);
	}
	if (relayWatch.active) for (const { topic, env } of events) relayWatch.received(topic, env);
}

/**
 * Deliver a relayed latest-wins coalesced value from a sibling worker to each
 * local subscriber of `topic` via `sendCoalesced`.
 *
 * @param {string} topic
 * @param {string} event
 * @param {string} key
 * @param {string} json
 */
export function relayPublishCoalesced(topic, event, key, json) {
	const operation = deliveryAuthorization.begin();
	try {
		fatal(typeof topic === 'string', 'relay.topic-type', { topic: typeof topic });
		fatal(typeof event === 'string' && typeof key === 'string' && typeof json === 'string', 'relay.coalesced-frame-type', {
			event: typeof event, key: typeof key, json: typeof json
		});
		if (typeof topic !== 'string' || typeof event !== 'string' || typeof key !== 'string' || typeof json !== 'string') return;
		const recipients = numSubscribers(topic);
		if (recipients > 0) {
			const data = JSON.parse(json);
			if (workerRelay.receivers.size > 0 && receiveRelayed(topic, key, event, data, null, platform)) {
				if (relayWatch.active) relayWatch.received(topic, json, event);
				return;
			}
			const settlement = deliveryObserver.ask(topic, event, data, recipients);
			let reached = false;
			try {
				if (settlement !== false) for (const rawWs of [...(subscribersOf(topic) ?? [])]) {
					const facade = rawWs.readyState === OPEN ? wsWrappers.get(rawWs) : undefined;
					if (!facade) continue;
					platform.sendCoalesced(facade, { key: topic + '\0' + key, topic, event, data });
					reached = true;
				}
			} finally {
				deliveryObserver.settle(topic, settlement, reached);
			}
		}
	} finally {
		deliveryAuthorization.finish(operation);
	}
	if (relayWatch.active) relayWatch.received(topic, json, event);
}

// Taken here, so that an app that wraps the platform for another bus does not
// change how the workers of one server talk.
if (parentPort) workerRelay.send = platform.relayCoalesced;

export { hasUserSubscribeHook, sendSubscribed, sendSubscribeDenied, runSubscribeHook, runUserSubscribeGate, WS_COMPRESSION_ON, ALLOW_NON_ASCII_TOPICS };
