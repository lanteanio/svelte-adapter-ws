// The base `platform` object exposed to SvelteKit as `event.platform` and to
// every WebSocket hook. Same surface as the family's native tier; JSON is the
// delivery tier here, with the binary wire lanes delegating to it until the
// 0x03 path lands. Per-request and per-connection platforms are created with
// `Object.create(platform)` so getters stay live and keys installed by
// sibling packages reach every clone through the prototype chain.

// Substituted by the adapter's build step; free identifiers until then.
/* global WS_OPTIONS */
import {
	WS_ATTRIBUTION, WS_CAPS, WS_COALESCED, WS_PENDING_REQUESTS, WS_PLATFORM,
	WS_SYNC_TOPIC_EPOCH, WS_TOPIC_IDS, WS_PUBLISH_GRANT, WS_REVOKED_UNSUBSCRIBE, WS_COHORT_JOIN, WS_COHORT_LEAVE, WS_RELEASE_MEMBERSHIP, WS_SESSION_ID, WS_SUBSCRIPTIONS,
	beginPendingSubscribe, pendingSubscribeTotal, settlePendingSubscribe,
	settleHeldSubscribe, membershipUnconfirmed, settleDeniedSubscribe, unwindRevokedMembership,
	tombstonePendingSubscribe, releaseDerivedSubscriptions,
	addLogicalSubscription, removeLogicalSubscription, isAuthorizationHook, requiresObserverMembership, isSettledSubscriptionRegistry, isSubscriptionSettled, hasMatchingPrefixSubscribeGate, runPrefixSubscribeGate
} from '../utils/ws-symbols.js';
import {
	MAX_COALESCED_KEYS_PER_CONNECTION, MAX_PENDING_REQUESTS_PER_CONNECTION,
	MAX_PENDING_SUBSCRIBES_PER_CONNECTION, MAX_SUBSCRIPTIONS_PER_CONNECTION
} from '../utils/caps.js';
import {
	deniesUngrantedObserve, exceedsPendingSubscribeCap, exceedsSubscriptionCap
} from '../utils/subscribe-policy.js';
import { isValidWireTopic, createTopicHelperCache } from '../utils/topic.js';
import {
	completeEnvelope, completeSerializedEnvelope, finishGameEnvelope, envelopeData, createHlc, stampSeqValue,
	resolveEntrySeq, readCommitHook, readBatchCommitHook, runBatchEntryCommits, throwCommitErrors, reportBatchCommits, settleBatchCommits,
	resolveSendSeq, resolveReceivedSeq, assertStampableSeq, prepareBatchPublications, captureDeferredBodies, deferredBodies,
	overrideTopicEpoch, topicEpochValue, mintTopicEpoch
} from '../utils/epoch.js';
import { parentPort, workerData } from 'node:worker_threads';
import { isUint8Array, isNativeError } from 'node:util/types';
import { collapseByCoalesceKey, drainCoalesced } from '../utils/backpressure.js';
import { readAssertionCounts, assert, fatal } from '../utils/assertions.js';
import { now, monotonicNow, processMonotonicNow, randomFloat, randomU32, randomUuid, randomBytes, setTimer, clearTimer } from '../runtime.js';
import { trace, resolveTraceContext } from '../tracing.js';
import { ADAPTER_ERROR_IDS, REQUEST_CLOSED_DETAIL, adapterConsoleLine, adapterErrorMessage } from '../error-registry.js';
import { emitOperationalEvent, diagnosticError } from '../diagnostic.js';
import { privateValueMetadata } from '../utils/observability-privacy.js';
import { wsModule } from '../ws-handler-bridge.js';
import { metricsRegistry } from '../metrics-bridge.js';
import { deliveryAuthorization, deliveryAuthorizationArmed } from './delivery-authorization.js';
import { requestSendFailureDetail } from '../utils/request-outcome.js';
import { metricsSnapshot } from './metrics-snapshot.js';
import { validateMetricsRegistry } from '../utils/metrics.js';
import { binaryOnly, lateWireEnvelope, wantsEpoch, wireEnvelope, wireFrame } from './wire-envelope.js';
import { REPLAY_GENERATION_CAP, withEnvelopeEpoch, readPublishEpoch, resolvePublishEpoch, resolveSendEpoch, isReplayGenerationEpoch } from '../replay-generation.js';
import { isClosePending } from '../utils/close-frame.js';
import { sendControl } from './control-egress.js';
import { WIRE_ID_BATCH_CAP, wireIdRetireFrame, evictUnsubscribedTopicWireIds, buildBinaryGenerationFrame, isWireVersion, WIRE_FLAG_NO_SEQ, WIRE_NO_SEQ_CAP, buildBinaryFrame } from '../wire.js';
import { capCounts, captureResumeFrame, counters, divergenceDiagnostics, envelopePrefixCacheVersion, hasRetiredRelaySequence, maxSeenSeq, originStreams, pressureListeners, pressureSnapshot, publishRateListeners, recordOriginStream, recordSeen, recordStampedSeen, relayAttach, resumeBuffers, sharedTopics, sharedTopicPrefixes, topicSubscriberCounts, streamTracking, subscribeAuth, topicSeqs, wsConnections, wsWrappers } from './state.js';
import { envelopePrefix } from './envelope-cache.js';
import { createSharedTopicEntry, registerSharedCodecPrefixes, matchSharedTopicPrefix, joinSharedCohort, leaveSharedCohort } from './cohort.js';
import { RELAY_CODEC_FAILED, encodeRelayWirePayload, createRelayWireEncoding } from './relay-wire-encoding.js';
import { batchEnvelopeFor } from './batch-envelope.js';
import { admitSharedTopic } from './shared-topic-admission.js';
import { sharedCohortRefs, sharedTopicAvailable, reportSharedTopicsFull, getSharedWireId, sharedWireIdRefs } from './shared-wire-id.js';
import { seqBound } from './seq-bound.js';
import { egressGate, resolvePublishTenant, admitPublishEgress, admitTopicEgress, admitTenantEgress, chargePublishEgress, chargeDirectEgress, excludedRecipient, binaryFrameChargeBytes, envelopeWireBytes, markAdmitted, rememberPreparedBody, preparedBatchBody, admittedByBatch } from './egress-budget.js';
import { ensureWireId, ensureWireState, wireStatePoisoned, poisonWireState, hasPoisonedWireCap } from './wire-state.js';
import { deliverStatelessWireFanout, deliverStatefulWireBatch, encodeStatelessWirePayload } from './wire-fanout.js';
import { registerWireCodec as _registerWireCodec, getWireCodec } from './codec-registry.js';
import { batchRelay, batchRelayCoalesced, relayBatched } from './relay.js';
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
const jsonSubscribers = (topic) => numSubscribers(topic + '\0json') + numSubscribers(topic + '\0json4');
const sharedSubscribers = { numSubscribers };

// An earlier uncohorted subscriber must still get first-publish migration.
export function resolveSharedTopicOnSubscribe(topic) {
	let entry = sharedTopics.get(topic);
	if (entry !== undefined) return entry;
	if (sharedTopicPrefixes.length === 0) return undefined;
	const capability = matchSharedTopicPrefix(sharedTopicPrefixes, topic);
	if (capability === null) return undefined;
	if ((topicSubscriberCounts.get(topic) || 0) !== 1) return undefined;
	if (!sharedTopicAvailable(sharedTopics, topic, sharedSubscribers, sharedCohortRefs)) return undefined;
	entry = createSharedTopicEntry(topic, capability);
	sharedTopics.set(topic, entry);
	return entry;
}
const PUBLISH_PREPARED = Symbol();
const WIRE_BATCH_PREPARED = Symbol();
import { GAME_FANOUT_CAP, GAME_FANOUT_SCHEMA_VERSION, encodeGameCompact, prepareGamePublish, assertGameLaneClusterSafe, gameRoomUsesJson, markGameRoomJson, gameDeliveryReceipt } from './game-ingress.js';
import { publishShared } from './ws-facade.js';
import { allSockets, numSubscribers, socketHolds, subscribersOf, topicRegistryVersion } from './topic-registry.js';
import { WS_COMPRESSION_ON, ALLOW_NON_ASCII_TOPICS, wsDebug } from './config.js';
import { bumpOut } from './conn-stats.js';
import { isWarmupRequest } from './warmup-registry.js';
import { runUnsubscribeHook } from '../utils/unsubscribe-hook.js';

function logWirePublish(topic, event, payloadBytes) {
	console.log('[svelte-adapter-ws/runtime.websocket] publishWire topicRef=%s eventRef=%s payloadBytes=%d',
		privateValueMetadata(topic, 'topic').ref,
		privateValueMetadata(event, 'event').ref, payloadBytes);
}

const OPEN = 1;

let lastPrefixTopic = '';
let lastPrefixEvent = '';
let lastPrefixValue = '';
let lastPrefixVersion = -1;

/**
 * Single-entry MRU front for `envelopePrefix` invalidated on any mutation to
 * `envelopePrefixCache`, avoiding key concatenation and Map hashing on repeated
 * publishes to the same topic and event.
 * @param {string} topic
 * @param {string} event
 * @returns {string}
 */
function cachedEnvelopePrefix(topic, event) {
	if (
		lastPrefixVersion === envelopePrefixCacheVersion &&
		topic === lastPrefixTopic &&
		event === lastPrefixEvent
	) {
		return lastPrefixValue;
	}
	const prefix = envelopePrefix(topic, event);
	if (typeof topic === 'string' && typeof event === 'string') {
		lastPrefixTopic = topic;
		lastPrefixEvent = event;
		lastPrefixValue = prefix;
		lastPrefixVersion = envelopePrefixCacheVersion;
	}
	return prefix;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 5000;

let sendToAsyncWarned = false;

/**
 * Whether the app ships its own subscribe authorization (a side-effect-only
 * plugin hook does not count).
 */
function hasUserSubscribeHook() {
	return isAuthorizationHook(wsModule.subscribe) || isAuthorizationHook(wsModule.subscribeBatch);
}

/** @param {unknown} err */
function reportSubscribeHookError(err) {
	emitOperationalEvent({
		source: 'svelte-adapter-ws',
		component: 'runtime.subscribe',
		event: 'subscribe.hook-failed',
		severity: 'error',
		dataClass: 'pseudonymous',
		message: 'The subscribe hook threw; the subscribe was denied INTERNAL_ERROR.',
		attributes: { error: diagnosticError(err) }
	});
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
async function runSubscribeHook(facade, topic, wireTopic = topic, authorizationOnly) {
	if (!wsModule.subscribe) return null;
	try {
		const result = await wsModule.subscribe(facade, topic, { platform: facade.getUserData()[WS_PLATFORM], wireTopic, authorizationOnly });
		if (result === false) return 'FORBIDDEN';
		if (typeof result === 'string') return result;
		return null;
	} catch (err) {
		// Fail closed: a hook that throws (or rejects) denies access rather
		// than falling through to allow. Surfaces as a canonical
		// 'INTERNAL_ERROR' reason on the wire so the client can distinguish it
		// from 'FORBIDDEN' / 'UNAUTHENTICATED' / etc.
		reportSubscribeHookError(err);
		return 'INTERNAL_ERROR';
	}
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
async function runUserSubscribeGate(facade, topic, lane = 'wire') {
	let hookTopic = topic;
	if (hasMatchingPrefixSubscribeGate(topic)) {
		const allowNonAscii = lane === 'platform' || lane === 'check' ? true : ALLOW_NON_ASCII_TOPICS;
		const prefixResult = await runPrefixSubscribeGate(facade, topic, lane, reportSubscribeHookError, allowNonAscii);
		if (prefixResult.denial !== null) return prefixResult.denial;
		if (isSubscriptionSettled(facade)) return 'FORBIDDEN';
		hookTopic = prefixResult.topic;
	}
	const authorizationOnly = lane === 'observer' ? true : undefined;
	if (wsModule.subscribeBatch) {
		let result;
		try {
			result = await wsModule.subscribeBatch(facade, [hookTopic], { platform: facade.getUserData()[WS_PLATFORM], wireTopics: hookTopic === topic ? undefined : [topic], authorizationOnly });
		} catch (err) {
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.subscribe',
				event: 'subscribe.batch-hook-failed',
				severity: 'error',
				dataClass: 'pseudonymous',
				message: 'The subscribeBatch hook threw; every topic in the batch was denied INTERNAL_ERROR.',
				attributes: { error: diagnosticError(err) }
			});
			return 'INTERNAL_ERROR';
		}
		try {
			if (result && typeof result === 'object') {
				const val = /** @type {Record<string, unknown>} */ (result)[hookTopic];
				if (val === false) return 'FORBIDDEN';
				if (typeof val === 'string') return val;
			}
			return null;
		} catch (err) {
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.subscribe',
				event: 'subscribe.batch-result-read-failed',
				severity: 'error',
				dataClass: 'pseudonymous',
				message: 'Reading the subscribeBatch result threw; every topic in the batch was denied INTERNAL_ERROR.',
				attributes: { error: diagnosticError(err) }
			});
			return 'INTERNAL_ERROR';
		}
	}
	return await runSubscribeHook(facade, hookTopic, topic, authorizationOnly);
}

/**
 * Deliver one prepared frame to every open member of a cohort topic. The
 * cohort walk sends the same bytes to every member: the shared id makes
 * the binary frame identical, and the envelope was identical already.
 * @param {string} cohort
 * @param {string | Uint8Array} frame
 * @param {boolean} binary
 * @param {boolean} compress
 * @returns {number} FANOUT_REACHED and FANOUT_SENT bits
 */
function fanOutCohort(cohort, frame, binary, compress, logicalTopic = null) {
	const subscribers = subscribersOf(cohort);
	if (!subscribers) return 0;
	let sent = false;
	let refused = false;
	let cache = null;
	const shared = subscribers.size > 1 ? { frame: null } : null;
	for (const rawWs of subscribers) {
		if (rawWs.readyState !== OPEN) continue;
		const facade = wsWrappers.get(rawWs);
		if (!facade) continue;
		try {
			const status = deliveryAuthorizationArmed
				? deliveryAuthorization.send(facade, frame, binary, compress, logicalTopic, cache ??= deliveryAuthorization.cache())
				: publishShared(facade, frame, binary, compress, shared);
			if (status !== 2) sent = true;
			else refused = true;
		} catch {
			counters.closedWsAborts++;
		}
	}
	return sent ? FANOUT_REACHED | FANOUT_SENT : refused ? FANOUT_REACHED : 0;
}

// What a fan-out walk reports, as bits. REACHED is what the family's native
// tier's publish returns - the topic had a live subscriber - and is what the
// outcome hook classifies; SENT is whether at least one send was accepted,
// which is what a publish call returns. Both come off the one walk, and
// neither walk charges a per-connection counter: `messagesOut` and
// `bytesOut` count direct sends only, as the family declares, so a
// subscriber's close context reads the same on every adapter for the same
// traffic.
// A subscriber whose send was shed past the backpressure ceiling was reached
// and not sent; one whose send threw counts as neither and is charged a
// closed-socket abort.
const FANOUT_REACHED = 1;
const FANOUT_SENT = 2;

/**
 * Deliver one text envelope to every live subscriber of `topic`, excluding at
 * most one connection (matched as facade or raw socket). Sheds per-socket past
 * the backpressure ceiling exactly like a direct send.
 *
 * @param {string} topic
 * @param {string} envelope
 * @param {object | null} excludeWs
 * @param {boolean} compress
 * @returns {number} FANOUT_REACHED and FANOUT_SENT bits
 */
function fanOut(topic, envelope, excludeWs, compress, epoch = null) {
	const subscribers = subscribersOf(topic);
	if (!subscribers) return 0;
	if (epoch !== null && capCounts.has(REPLAY_GENERATION_CAP)) return fanOutAuthorized(subscribers, envelope, excludeWs, compress, epoch);
	if (!deliveryAuthorizationArmed) {
		let sent = false;
		let refused = false;
		let cache = null;
		const shared = subscribers.size > 1 ? { frame: null } : null;
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== OPEN) continue;
			const facade = wsWrappers.get(rawWs);
			if (excludeWs !== null && (rawWs === excludeWs || facade === excludeWs)) continue;
			if (!facade) continue;
			try {
				const status = deliveryAuthorizationArmed
					? deliveryAuthorization.send(facade, envelope, false, compress, null, cache ??= deliveryAuthorization.cache())
					: publishShared(facade, envelope, false, compress, shared);
				if (status !== 2) sent = true;
				else refused = true;
			} catch {
				counters.closedWsAborts++;
			}
		}
		return sent ? FANOUT_REACHED | FANOUT_SENT : refused ? FANOUT_REACHED : 0;
	}
	return fanOutAuthorized(subscribers, envelope, excludeWs, compress);
}

function fanOutTopic(subscribers, envelope, compress) {
	if (!deliveryAuthorizationArmed) {
		let sent = false;
		let refused = false;
		let cache = null;
		const shared = subscribers.size > 1 ? { frame: null } : null;
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== OPEN) continue;
			const facade = wsWrappers.get(rawWs);
			if (!facade) continue;
			try {
				const status = deliveryAuthorizationArmed
					? deliveryAuthorization.send(facade, envelope, false, compress, null, cache ??= deliveryAuthorization.cache())
					: publishShared(facade, envelope, false, compress, shared);
				if (status !== 2) sent = true;
				else refused = true;
			} catch {
				counters.closedWsAborts++;
			}
		}
		return sent ? FANOUT_REACHED | FANOUT_SENT : refused ? FANOUT_REACHED : 0;
	}
	return fanOutAuthorized(subscribers, envelope, null, compress);
}

function fanOutAuthorized(subscribers, envelope, excludeWs, compress, epoch = null) {
	const operation = deliveryAuthorization.begin();
	try {
		let sent = false;
		let refused = false;
		let cache = null;
		let epochEnvelope = null;
		let epochCache = null;
		// Exact wire bytes include the optional epoch. Never reuse them across capabilities.
		const shared = !deliveryAuthorizationArmed && subscribers.size > 1 ? { frame: null } : null;
		const epochShared = shared && epoch !== null ? { frame: null } : null;
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== OPEN) continue;
			const facade = wsWrappers.get(rawWs);
			if (excludeWs !== null && (rawWs === excludeWs || facade === excludeWs)) continue;
			if (!facade) continue;
			try {
				const modern = epoch !== null && facade.getUserData()[WS_CAPS]?.has(REPLAY_GENERATION_CAP);
				const payload = modern ? epochEnvelope ??= withEnvelopeEpoch(envelope, epoch) : envelope;
				const status = deliveryAuthorizationArmed
					? deliveryAuthorization.send(facade, payload, false, compress, null, modern ? epochCache ??= deliveryAuthorization.cache() : cache ??= deliveryAuthorization.cache())
					: publishShared(facade, payload, false, compress, modern ? epochShared : shared);
				if (status !== 2) sent = true;
				else refused = true;
			} catch {
				counters.closedWsAborts++;
			}
		}
		return sent ? FANOUT_REACHED | FANOUT_SENT : refused ? FANOUT_REACHED : 0;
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
function sendDirectJson(ws, ud, topic, event, data, seq, compress, epoch, body = undefined) {
	const json = completeSerializedEnvelope(body ?? (envelopePrefix(topic, event) + envelopeData(data)), seq, null, wantsEpoch(ud[WS_CAPS], epoch) ? epoch : null);
	let result;
	try { result = deliveryAuthorization.send(ws, json, false, compress); } catch { counters.closedWsAborts++; return 2; }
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
 * @returns {boolean}
 */
function walkSend(facade, value, binary, compress, topic = null, cache = null) {
	try {
		deliveryAuthorization.send(facade, value, binary, compress, topic, cache);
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
 * the whole batch: a batch that delivered a prefix and refused the tail would
 * be the mid-batch shedding this budget forbids.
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
		epochOption = resolvePublishEpoch(options.epoch);
		relayOption = options.relay;
		compressOption = options.compress;
		jitterOption = options.jitterMs;
		onCommit = options.onCommit;
	}
	if (onCommit !== undefined && typeof onCommit !== 'function') {
		throw new TypeError('publish options.onCommit must be a function');
	}
	assertClusterSequenceAuthorityValues(seqOption, relayOption);
	// The VALUE, ahead of the ceiling below. Stamping is the last step on this
	// lane, so a seq the wire cannot carry used to be answered with a plain
	// `false` while the budget was armed - indistinguishable from the ordinary
	// shed - and with the TypeError only once load dropped. A programming error
	// must not surface on a schedule set by traffic.
	assertStampableSeq(seqOption);

	if (deliveryAuthorizationArmed) {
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
	let recipients = 0;
	if (subscribers !== null) {
		for (const rawWs of subscribers) if (rawWs.readyState === OPEN) recipients++;
	}
	let egressTenant = null;
	if (egressGate.armed) {
		egressTenant = resolvePublishTenant(topic);
		if (!admittedByBatch(options) &&
			!admitPublishEgress(topic, egressTenant, 1, recipients)) return false;
	}
	const body = (preparedToken === PUBLISH_PREPARED ? preparedBody : undefined) ??
		(cachedEnvelopePrefix(topic, event) + envelopeData(data));
	const seq = seqOption === false || seqOption === null
		? null
		: stampSeqValue(seqOption, topicSeqs, topic, seqBound);
	if (seq !== null) {
		if (typeof seqOption === 'number' || typeof seqOption === 'bigint') recordSeen(maxSeenSeq, topic, seq, seqBound);
		else recordStampedSeen(maxSeenSeq, topic, seq, seqBound);
	}
	const envelope = jitterOption == null
		? (seq === null ? body + '}' : body + ',"seq":' + seq + '}')
		: completeSerializedEnvelope(body, seq, jitterOption);
	fatal(envelope.length > 0, 'envelope.empty', null);
	counters.publishCountWindow++;
	chargePublishEgress(topic, egressTenant, 1, recipients, envelope.length, egressGate.bytesArmed ? chargeableBytes(envelope, recipients) : envelope.length * recipients);
	const compress = WS_COMPRESSION_ON && compressOption !== false;
	const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
	if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress, epoch);
	if (topicRegistryVersion !== subVersion) subscribers = subscribersOf(topic);
	const walked = subscribers === null ? 0
		: epoch !== null && capCounts.has(REPLAY_GENERATION_CAP)
			? fanOutAuthorized(subscribers, envelope, null, compress, epoch)
			: fanOutTopic(subscribers, envelope, compress);
	counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
	const sent = (walked & FANOUT_SENT) !== 0;
	if (onCommit === undefined && !parentPort && !wsDebug) return sent;
	const relayed = !!(parentPort && relayOption !== false);
	let result = sent;
	if (onCommit === undefined) {
		if (relayed) {
			batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, false, epoch);
			result = true;
		}
	} else if (!relayed) {
		onCommit({ relayed: false, seq });
	} else {
		const relayAdmitted = batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, true, epoch);
		onCommit({ relayed: relayAdmitted, seq });
		result = true;
	}
	if (wsDebug) {
		console.log('[svelte-adapter-ws/runtime.websocket] publish topicRef=%s eventRef=%s bytes=%d delivered=%s',
			privateValueMetadata(topic, 'topic').ref,
			privateValueMetadata(event, 'event').ref,
			envelope.length, sent || relayed);
	}
	return result;
}

function publishAuthorized(topic, event, data, options, seqOption, epochOption, relayOption, compressOption, jitterOption, onCommit, preparedToken, preparedBody) {
	const operation = deliveryAuthorization.begin();
	try {
		const recipients = numSubscribers(topic);
		let egressTenant = null;
		if (egressGate.armed) {
			egressTenant = resolvePublishTenant(topic);
			if (!admittedByBatch(options) &&
				!admitPublishEgress(topic, egressTenant, 1, recipients)) return false;
		}
		const body = (preparedToken === PUBLISH_PREPARED ? preparedBody : undefined) ??
			(envelopePrefix(topic, event) + envelopeData(data));
		const seq = stampSeqValue(seqOption, topicSeqs, topic, seqBound);
		if (seq !== null) {
			if (typeof seqOption === 'number' || typeof seqOption === 'bigint') recordSeen(maxSeenSeq, topic, seq, seqBound);
			else recordStampedSeen(maxSeenSeq, topic, seq, seqBound);
		}
		const envelope = completeSerializedEnvelope(body, seq, jitterOption);
		fatal(envelope.length > 0, 'envelope.empty', null);
		counters.publishCountWindow++;
		chargePublishEgress(topic, egressTenant, 1, recipients, envelope.length, chargeableBytes(envelope, recipients));
		const compress = WS_COMPRESSION_ON && compressOption !== false;
		const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
		if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress, epoch);
		const walked = fanOut(topic, envelope, null, compress, epoch);
		counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
		const sent = (walked & FANOUT_SENT) !== 0;
		const relayed = !!(parentPort && relayOption !== false);
		let result = sent;
		if (onCommit === undefined) {
			if (relayed) {
				batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, false, epoch);
				result = true;
			}
		} else if (!relayed) {
			onCommit({ relayed: false, seq });
		} else {
			const relayAdmitted = batchRelay(topic, envelope, compress, seq, undefined, undefined, undefined, true, epoch);
			onCommit({ relayed: relayAdmitted, seq });
			result = true;
		}
		if (wsDebug) {
			console.log('[svelte-adapter-ws/runtime.websocket] publish topicRef=%s eventRef=%s bytes=%d delivered=%s',
				privateValueMetadata(topic, 'topic').ref,
				privateValueMetadata(event, 'event').ref,
				envelope.length, sent || relayed);
		}
		return result;
	} finally {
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
 *   sees it when the relay dispatches, which is a caller that already owns
 *   the lane it would be forging.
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
	// out. A marker read as a property is unspellable but not unforgeable:
	// a caller does not have to name the key, only to pass an object that
	// answers for every key - `new Proxy({}, { get: () => null })`, or a
	// getter on a prototype - and it would then take the arm that skips the
	// authority check, the value check, the egress decision and the publish
	// counter. There is no property lookup here for such an object to
	// answer, and the origin path pays one comparison rather than a read.
	const isRelay = relayToken === RELAY_RECEIVE;
	const prepared = relayToken === WIRE_BATCH_PREPARED ? relaySeq : undefined;
	const onCommit = isRelay ? undefined : readCommitHook(options, 'publishWire');
	if (!isRelay) assertClusterSequenceAuthorityValues(seqOption, relayOption);
	// And the value, before the admission below (see publish()). A relayed
	// frame carries its origin's seq, not this option, and that origin
	// already validated it.
	if (!isRelay) assertStampableSeq(seqOption);
	if (!deliveryAuthorizationArmed) {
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
	const operation = deliveryAuthorization.begin();
	try {
		return publishWireNow(topic, event, data, wire, options, relaySeq, seqOption, relayOption, compressOption, excludeOption, isRelay, onCommit, prepared);
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

function publishWireNow(topic, event, data, wire, options, relaySeq, seqOption, relayOption, compressOption, excludeOption, isRelay, onCommit, prepared) {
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
	}
	// Serialize before stamping so a non-JSON payload throws without consuming a seq.
	const excludeWs = excludeOption || null;
	const relayed = !isRelay && !!(parentPort && relayOption !== false);
	const prefix = envelopePrefix(topic, event);
	const capable = capCounts.has(wire?.capability);
	const version = prepared?.version ?? wire?.schemaVersion;
	const encodes = wire && !wire.state && isWireVersion(version) && (capable || excludeWs !== null);
	let payload = !encodes ? null : isRelay ? relayEncoding.stateless(wire, event, data, topic)
		: prepared?.encoded ? prepared.payload : encodeStatelessWirePayload(wire, event, data);
	const capturedBody = prepared ? prepared.body :
		deliveryAuthorizationArmed || isRelay ? preparedBatchBody(options) : undefined;
	const lazy = prepared ? capturedBody === null
		: capturedBody == null && !relayed && resumeBuffers.size === 0 && capable &&
			(wire.state ? isRelay && !hasPoisonedWireCap(wire.capability) && capCounts.count(wire.capability) >= wsConnections.size
				: binaryOnly(wire, payload, wire.shared && !excludeWs, topic, sharedTopics, jsonSubscribers, wsConnections, capCounts, hasPoisonedWireCap));
	const body = lazy ? null : capturedBody ?? (prefix + envelopeData(data));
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
	let envelope = body === null ? null : completeSerializedEnvelope(body, seq, null);
	const missed = lazy ? prepared?.missed ?? { count: 0 } : null;
	const fallback = lazy ? lateWireEnvelope(prefix, data, seq, missed) : null;
	if (!isRelay) counters.publishCountWindow++;
	const compressIntent = compressOption === true;
	const compress = WS_COMPRESSION_ON && compressIntent;
	// A connection still gap-filling this topic (resume cutover in flight) is not
	// yet subscribed to live, so hold the JSON envelope it would receive as a
	// caps-less subscriber; it flushes on subscribe. One guarded size check.
	if (resumeBuffers.size > 0) {
		if (envelope === null) envelope = fallback();
		if (envelope !== null) captureResumeFrame(topic, seq, envelope, compress, epoch);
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
	// cannot be relayed onward whatever else the options say. Two settings
	// that have to agree are one that can be forgotten.
	const relayCap = relayed && wire && typeof wire.capability === 'string' && getWireCodec(wire.capability)
		? wire.capability
		: undefined;
	const relayEvent = relayCap !== undefined ? event : undefined;
	const relayData = relayCap !== undefined ? data : undefined;
	// JSON fast path: nobody on this worker advertised the capability.
	// Cross-worker subscribers that did still re-encode binary on their
	// own worker, so the codec carry rides the relay regardless.
	if (!wire || typeof wire.capability !== 'string' || !capCounts.has(wire.capability)) {
		if (envelope === null && (envelope = fallback(numSubscribers(topic))) === null) {
			counters.publishOutcomeHook?.(false);
			if (!prepared && missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
			onCommit?.({ relayed: false, seq });
			return false;
		}
		// Every local recipient gets the JSON envelope on this exit, so the
		// charge is the envelope's UTF-8 bytes times the recipient set.
		if (!isRelay) chargePublishEgress(topic, egressTenant, 1, recipients, envelope?.length ?? 0, chargeableBytes(envelope, recipients));
		const walked = fanOut(topic, envelope, excludeWs, compress, epoch);
		// The outcome family counts the fan-outs the family's native tier
		// hands to one publish call; an excluding publish is a per-socket
		// walk there that the family never sees, so it reports none here.
		if (excludeWs === null) counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
		let relayAdmitted = false;
		if (relayed) {
			relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, relayCap, relayEvent, relayData, onCommit !== undefined, epoch);
		}
		if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
		if (onCommit !== undefined) onCommit({ relayed: relayAdmitted, seq });
		return (walked & FANOUT_SENT) !== 0 || relayed;
	}
	if (!wire.state) {
		const cohortFallback = wire.shared && excludeWs === null && payload != null &&
			!admitSharedTopic(sharedTopics, topic, sharedSubscribers, sharedCohortRefs, reportSharedTopicsFull);
		if (cohortFallback) {
			payload = null;
			if (envelope === null && (envelope = fallback(numSubscribers(topic))) === null) {
				counters.publishOutcomeHook?.(false);
				if (!prepared && missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
				onCommit?.({ relayed: false, seq });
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
			let entry = sharedTopics.get(topic);
			if (!entry) {
				entry = createSharedTopicEntry(topic, wire.capability);
				for (const ws of wsConnections) {
					let ud;
					try { ud = /** @type {any} */ (ws).getUserData(); } catch { continue; }
					const subs = ud[WS_SUBSCRIPTIONS];
					if (!subs || !subs.has(topic)) continue;
					joinSharedCohort(ws, ud, topic, entry);
				}
				sharedTopics.set(topic, entry);
			}
			const { bin, binEpoch, json, jsonEpoch } = entry;
			const splitGeneration = epoch !== null && capCounts.has(REPLAY_GENERATION_CAP);
			if (envelope === null) {
				const readers = jsonSubscribers(topic);
				if (readers) envelope = fallback(readers);
			}
			const cohortNoSeq = (seq ?? 0) === 0 && capCounts.count(WIRE_NO_SEQ_CAP) >= wsConnections.size;
			// The one egress charge for this logical publish, split by
			// cohort: the binary cohort is charged its 0x03 frame, everyone
			// else the envelope. The binary-cohort size is the shared wire-id
			// refcount (one reference per cohorted socket), so the split is
			// exact without a walk.
			if (!isRelay) {
				const binCount = Math.min(sharedWireIdRefs(topic), recipients);
				const frameBytes = binaryFrameChargeBytes(payload.length, seq ?? 0, cohortNoSeq);
				chargePublishEgress(topic, egressTenant, 1, recipients, envelope?.length ?? frameBytes,
					frameBytes * binCount + (envelope === null ? 0 : chargeableBytes(envelope, recipients - binCount)));
			}
			// The binary cohort exists only if a capable client joined it (its
			// announce succeeded); otherwise this shared topic currently has
			// only JSON subscribers and skips the binary fan-out entirely.
			const id = getSharedWireId(topic);
			// ONE OUTCOME PER COHORT FAN-OUT, so a publish that reaches this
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
			let binSent = false;
			if (id !== undefined) {
				const frame = buildBinaryFrame(cohortNoSeq ? version | WIRE_FLAG_NO_SEQ : version, id, seq ?? 0, payload);
				const generation = splitGeneration ? buildBinaryGenerationFrame(version, id, seq, epoch, payload) : null;
				const walkedBin = fanOutCohort(bin, frame, true, compress, topic) |
					fanOutCohort(binEpoch, generation ?? frame, true, compress, topic);
				binSent = (walkedBin & FANOUT_SENT) !== 0;
				counters.publishOutcomeHook?.((walkedBin & FANOUT_REACHED) !== 0);
			}
			const walkedJson = envelope === null ? 0 : fanOutCohort(json, envelope, false, compress) |
				fanOutCohort(jsonEpoch, splitGeneration ? withEnvelopeEpoch(envelope, epoch) : envelope, false, compress);
			const jsonSent = (walkedJson & FANOUT_SENT) !== 0;
			counters.publishOutcomeHook?.((walkedJson & FANOUT_REACHED) !== 0);
			// Cross-worker subscribers: each receiving worker re-derives the
			// shared codec from its registry (relayPublishWire) and runs ITS
			// OWN cohort split with its own server-wide id, so the
			// single-instance path needs no cross-worker id sharing.
			let relayAdmitted = false;
			if (relayed) {
				relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, relayCap, relayEvent, relayData, onCommit !== undefined, epoch);
			}
			if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
			if (onCommit !== undefined) onCommit({ relayed: relayAdmitted, seq });
			return isRelay ? (binSent || jsonSent) : true;
		}
		// The one egress charge for this logical publish. With a capable
		// connection live and a payload the codec accepted, the walk's
		// encoded form is the binary frame and the charge reflects it for
		// every recipient (a mixed room's JSON-degraded members ride at the
		// same charged size - the documented approximation that keeps the
		// charge O(1)); a declined frame delivers the envelope everywhere.
		if (!isRelay) {
			const frameBytes = payload != null
				? binaryFrameChargeBytes(payload.length, seq ?? 0, (seq ?? 0) === 0 && capCounts.count(WIRE_NO_SEQ_CAP) >= wsConnections.size)
				: 0;
			const wireBytes = payload != null ? frameBytes * recipients : chargeableBytes(envelope, recipients);
			chargePublishEgress(topic, egressTenant, 1, recipients, envelope?.length ?? frameBytes, wireBytes);
		}
		// A declined frame with no exclusion is the envelope to everyone:
		// the fan-out platform.publish runs, on the same primitive, with
		// one outcome read off its walk - on the relay path too, which took
		// no admission read. Every exit below this one is a per-connection
		// walk, which the family does not count.
		if (payload == null && excludeWs === null) {
			const walked = fanOut(topic, envelope, null, compress, epoch);
			counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
			let relayAdmitted = false;
			if (relayed) {
				relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, cohortFallback ? relayCap : undefined, cohortFallback ? relayEvent : undefined, cohortFallback ? relayData : undefined, onCommit !== undefined, epoch);
			}
			if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
			if (onCommit !== undefined) onCommit({ relayed: relayAdmitted, seq });
			return (walked & FANOUT_SENT) !== 0 || relayed;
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
			delivered = deliverStatelessWireFanout(wire, payload, {
				version,
				topic,
				envelope, getEnvelope: fallback, epoch,
				seq: seq ?? 0,
				excludeWs: undefined,
				connections: targets,
				cache: deliveryAuthorizationArmed ? deliveryAuthorization.cache() : null,
				ensureId: ensureWireId,
				isPoisoned: wireStatePoisoned,
				poison: poisonWireState,
				compress,
				counters
			});
		}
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
		if (onCommit !== undefined) onCommit({ relayed: relayAdmitted, seq });
		if (wsDebug && payload != null) logWirePublish(topic, event, payload.length);
		return delivered || relayed;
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
		const relayReport = isRelay ? { failure: null, connections: 0 } : null;
		let envelopeCache = null;
		const sendFallback = (facade, caps) => {
			const value = envelope ?? fallback();
			return value !== null && walkSend(facade, wireEnvelope(value, caps, epoch), false, compress, null,
				wantsEpoch(caps, epoch) ? null : envelopeCache ??= deliveryAuthorization.cache());
		};
		/** @type {Map<number, Uint8Array> | null} */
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
				if (!isWireVersion(version) || wireStatePoisoned(ud, wire.capability)) {
					if (sendFallback(facade, caps)) delivered = true;
					continue;
				}
				// Shared encode-once at the codec's baseline schema version.
				if (!sharedEncoded) {
					sharedPayload = relayReport ? encodeRelayWirePayload(wire, event, data, null, relayReport) : wire.encode(event, data, null);
					sharedEncoded = true;
				}
				if (sharedPayload === RELAY_CODEC_FAILED) {
					relayReport.connections++;
				}
				if (sharedPayload == null || sharedPayload === RELAY_CODEC_FAILED) {
					if (sendFallback(facade, caps)) delivered = true;
					continue;
				}
				if (!isUint8Array(sharedPayload)) throw new TypeError('wire.encode must return Uint8Array or null');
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
				const key = noSeq || wantsEpoch(caps, epoch) ? -id : id;
				let frame = sharedFrameById.get(key);
				if (!frame) { frame = wireFrame(version, id, seqOnWire, sharedPayload, caps, epoch); sharedFrameById.set(key, frame); }
				// A dropped shared frame needs no poisoning: the payload was
				// encoded against no per-connection state, so the client's
				// decoder stays in sync and the next frame is independent.
				if (walkSend(facade, frame, true, compress, topic)) delivered = true;
				continue;
			}
			// Per-connection encode against this connection's state, stamped
			// with the schema version that state negotiated.
			const override = state.schemaVersion;
			const sv = typeof override === 'number' ? override : version;
			const payload = !isWireVersion(sv) ? null : relayReport ? encodeRelayWirePayload(wire, event, data, state, relayReport) : wire.encode(event, data, state);
			if (payload === RELAY_CODEC_FAILED) {
				poisonWireState(facade, ud, wire.capability);
				relayReport.connections++;
			}
			if (payload == null || payload === RELAY_CODEC_FAILED) {
				if (sendFallback(facade, caps)) delivered = true;
				continue;
			}
			if (!isUint8Array(payload)) throw new TypeError('wire.encode must return Uint8Array or null');
			const id = ensureWireId(facade, ud, topic);
			if (id === -1) {
				// Dropped wire-id announce (see the shared branch above). The
				// encode already advanced this connection's codec state for a
				// frame that will never be sent, which is exactly the desync
				// poisoning exists for.
				poisonWireState(facade, ud, wire.capability);
				if (sendFallback(facade, caps)) delivered = true;
				continue;
			}
			let result;
			try {
				result = deliveryAuthorization.send(facade, wireFrame(sv, id, seqOnWire, payload, caps, epoch), true, compress, topic);
			} catch {
				counters.closedWsAborts++;
				continue;
			}
			delivered = true;
			// A dropped stateful frame desyncs the decoder forever (the encode
			// above already mutated this connection's dictionary); degrade the
			// capability to JSON until reconnect.
			if (result === 2) poisonWireState(facade, ud, wire.capability);
		}
		if (relayReport?.failure) relayEncoding.report(wire, topic, relayReport);
	}
	let relayAdmitted = false;
	if (relayed) {
		relayAdmitted = batchRelay(topic, envelope, compressIntent, seq, relayCap, relayEvent, relayData, onCommit !== undefined, epoch);
	}
	if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
	if (onCommit !== undefined) onCommit({ relayed: relayAdmitted, seq });
	return delivered || relayed;
}

/**
 * Send one envelope to one connection, optionally carrying an explicit
 * replay `seq`.
 *
 * The seq is a REPLAY AUTHORITY'S value - the channel a resume hook gap-fills
 * history through - so it is stamped and nothing else happens: no counter
 * advance, no max-seen record, no resume capture. That invariant is
 * load-bearing rather than incidental, because gap-fill replays history that
 * is ALREADY accounted, and a second accounting would move the very
 * watermarks the replay is reconstructing. Number and bigint only; `false`,
 * `null` and absent mean no seq and emit today's frame byte-identically.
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
function send(facade, topic, event, data, options) {
	// Resolved BEFORE the try below, so an invalid spelling throws to the
	// caller regardless of socket state rather than being collapsed into the
	// DROPPED sentinel by the catch.
	const seq = resolveSendSeq(options != null ? options.seq : undefined);
	const epochOption = resolveSendEpoch(options?.epoch);
	const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
	const envelope = completeEnvelope(envelopePrefix(topic, event), data, seq, null);
	let payload = envelope;
	if (epoch !== null) {
		try { payload = wireEnvelope(envelope, facade.getUserData()[WS_CAPS], epoch); }
		catch { counters.closedWsAborts++; return 2; }
	}
	assert(payload.length > 0, 'envelope.send-empty', null);
	const compress = WS_COMPRESSION_ON && (!options || options.compress !== false);
	try {
		const result = deliveryAuthorization.send(facade, payload, false, compress);
		if (result !== 2) bumpOut(/** @type {any} */ (facade).getUserData(), payload);
		return result;
	} catch {
		// The documented tri-state collapse: a freed handle reports DROPPED so
		// callers can pattern-match without distinguishing closed from
		// backpressure-dropped.
		counters.closedWsAborts++;
		return 2;
	}
}

/**
 * @param {object} facade
 * @param {string} event
 * @param {unknown} [data]
 * @param {{ timeoutMs?: number } | undefined} [options]
 * @param {string | null} topic
 * @returns {Promise<unknown>}
 */
function requestSocket(facade, event, data, options, topic) {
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
	const ref = counters.nextRequestRef++;
	const timeoutMs = (options && options.timeoutMs) || DEFAULT_REQUEST_TIMEOUT_MS;
	return new Promise((resolve, reject) => {
		const timer = setTimer(() => {
			if (pending.delete(ref)) reject(new Error(adapterErrorMessage(ADAPTER_ERROR_IDS.REQUEST_TIMEOUT)));
		}, timeoutMs);
		const entry = { resolve, reject, timer, status: 2, held: false };
		pending.set(ref, entry);
		const payload = JSON.stringify({ type: 'request', ref, event, data: data ?? null });
		// The send outcome is recorded so the close sweep can say which side
		// of transmission the close landed on: 2 (DROPPED) means the frame
		// never reached the transport even though the call returned. A throw
		// is a closed socket: the request is settled here, at once, with the
		// detail that says nothing was sent, rather than left to its timer.
		try {
			entry.status = deliveryAuthorization.send(facade, payload, false, false, topic, null, entry);
		} catch {
			counters.closedWsAborts++;
			clearTimer(timer);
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
	for (const [rawWs, topics] of allSockets()) {
		if (rawWs.readyState !== OPEN || topics.size === 0) continue;
		let touchesAny = false;
		if (batchTopics === null) {
			touchesAny = topics.has(firstTopic);
		} else {
			let touchesAll = true;
			for (const t of batchTopics) {
				if (topics.has(t)) touchesAny = true;
				else touchesAll = false;
			}
			if (touchesAny && !touchesAll) return false;
		}
		if (!touchesAny) continue;
		// A socket is registered and wrapped in one synchronous block, so one
		// without a facade is not a live connection; the walk that delivers
		// skips it, and so does this.
		const facade = wsWrappers.get(rawWs);
		if (!facade) continue;
		const caps = /** @type {any} */ (facade).getUserData()[WS_CAPS];
		if (!caps || !caps.has('batch')) return false;
	}
	return true;
}

/**
 * Deliver a batch of pre-built per-event envelopes to this worker's local
 * subscribers as ONE shared batch frame each. The caller has already decided
 * the fast path is eligible (batchFastPathEligible), so every receiving
 * connection advertised the batch capability and holds every batch topic;
 * this is the one walk the local fast path and the cross-worker receive path
 * share, so the two cannot drift in what a subscriber sees.
 *
 * @param {Array<{ topic: string, env: string }>} events
 * @param {string} firstTopic
 * @param {Set<string> | null} batchTopics - the distinct topics when the batch spans more than one, else null
 * @param {boolean} compress
 * @returns {boolean} whether the walk reached a live subscriber
 */
function deliverBatchedEnvelopes(events, firstTopic, batchTopics, compress) {
	const envelopeFor = batchEnvelopeFor(events, batchTopics === null, () => deliveryAuthorization.cache());
	let reached = false;
	for (const [rawWs, topics] of allSockets()) {
		if (rawWs.readyState !== OPEN) continue;
		let receives = false;
		if (batchTopics === null) {
			receives = topics.has(firstTopic);
		} else {
			for (const t of batchTopics) {
				if (topics.has(t)) { receives = true; break; }
			}
		}
		if (!receives) continue;
		const facade = wsWrappers.get(rawWs);
		if (!facade) continue;
		try {
			const { frame, cache } = envelopeFor(facade.getUserData()[WS_CAPS]);
			deliveryAuthorization.send(facade, frame, false, compress, null, cache);
			reached = true;
		} catch {
			counters.closedWsAborts++;
		}
	}
	return reached;
}

/** @type {string | null} */
let processIdValue = null;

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
		const captured = prepared ?? captureGamePublish(senderWs, topic, event, data, id);
		const epoch = captured.epoch ?? readPublishEpoch(platform, topic, topicEpochValue);
		counters.publishCountWindow++;
		const seq = stampSeqValue(undefined, topicSeqs, topic, seqBound);
		if (seq !== null) recordStampedSeen(maxSeenSeq, topic, seq, seqBound);
		const env = finishGameEnvelope(captured.body, seq, captured.idTail);
		const seqOnWire = seq ?? 0;
		chargePublishEgress(topic, egressTenant, 1, recipients, env.length, chargeableBytes(env, recipients));
		if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, env, false, epoch);
		const subscribers = subscribersOf(topic);
		let delivered = 0;
		const cache = deliveryAuthorization.cache();
		// A room with only JSON readers already supplied its live targets while
		// checking for a compact subscriber. Deferred publishes must walk fresh.
		if (subscribers && captured.jsonTargets !== null) {
			for (const { raw, ws, ud } of captured.jsonTargets) {
				if (raw.readyState !== OPEN || !subscribers.has(raw)) continue;
				try {
					const payload = wireEnvelope(env, ud[WS_CAPS], epoch);
					const result = deliveryAuthorization.send(ws, payload, false, false, null, payload === env ? cache : null);
					if (result !== 2) bumpOut(ud, payload);
					delivered++;
				} catch { counters.closedWsAborts++; }
			}
			return { seq, delivered };
		}
		// The compact fan-out payload is shared by every capable recipient.
		/** @type {Uint8Array | null} */
		const fanoutPayload = captured.payload;
		let firstFrameId = -1;
		/** @type {Uint8Array | null} */
		let firstFrame = null;
		/** @type {Map<number, Uint8Array> | null} */
		let framesById = null;
		if (subscribers) {
			for (const rawWs of subscribers) {
				const facade = wsWrappers.get(rawWs);
				if (rawWs === senderWs || facade === senderWs) continue;
				if (rawWs.readyState !== OPEN || !facade) continue;
				try {
					const ud = /** @type {any} */ (facade).getUserData();
					const caps = ud[WS_CAPS];
					const payload = wireEnvelope(env, caps, epoch);
					if (fanoutPayload !== null && caps?.has(GAME_FANOUT_CAP) && !wireStatePoisoned(ud, GAME_FANOUT_CAP) && !gameRoomUsesJson(ud, topic)) {
						const wid = ensureWireId(facade, ud, topic);
						if (wid !== -1) {
							const key = wantsEpoch(caps, epoch) ? -wid : wid;
							let frame;
							if (firstFrame === null) {
								firstFrameId = key;
								firstFrame = wireFrame(GAME_FANOUT_SCHEMA_VERSION, wid, seqOnWire, fanoutPayload, caps, epoch);
								frame = firstFrame;
							} else if (key === firstFrameId) {
								frame = firstFrame;
							} else {
								framesById ??= new Map();
								frame = framesById.get(key);
								if (frame === undefined) {
									frame = wireFrame(GAME_FANOUT_SCHEMA_VERSION, wid, seqOnWire, fanoutPayload, caps, epoch);
									framesById.set(key, frame);
								}
							}
							const receipt = deliveryAuthorization.armed ? gameDeliveryReceipt(ud, topic, seqOnWire, payload) : null;
							const result = deliveryAuthorization.send(facade, frame, true, false, topic, null, receipt);
							if (result === 2) markGameRoomJson(ud, topic, seqOnWire);
							else bumpOut(ud, frame);
							delivered++;
							continue;
						}
						markGameRoomJson(ud, topic, seqOnWire);
					}
					const result = deliveryAuthorization.send(facade, payload, false, false, null, payload === env ? cache : null);
					if (result !== 2) bumpOut(ud, payload);
					delivered++;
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

export const platform = {
	authorizeDelivery(callback, options) { deliveryAuthorization.configure(callback, options); },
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
		try { ws.unsubscribe(topic); } catch { return null; }
		return removeLogicalSubscription(ud[WS_SUBSCRIPTIONS], topic);
	},
	[WS_COHORT_JOIN](ws, ud, topic) {
		const sharedEntry = resolveSharedTopicOnSubscribe(topic);
		if (sharedEntry !== undefined) joinSharedCohort(ws, ud, topic, sharedEntry);
	},
	[WS_COHORT_LEAVE](ws, ud, topic) {
		if (sharedTopics.has(topic)) leaveSharedCohort(ws, ud, topic);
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
		const seq = resolveReceivedSeq(seqOption);
		const epochOption = resolvePublishEpoch(options?.epoch);
		const body = preparedBatchBody(options) ?? (envelopePrefix(topic, event) + envelopeData(data));
		if (deliveryAuthorization.deciding) {
			const captured = { seq: seqOption, compress: compressOption, jitterMs: jitterOption, wire: wireOption,
				epoch: seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue) };
			rememberPreparedBody(captured, body);
			deliveryAuthorization.deferOperation(() => builtinDeliverReceived.call(platform, topic, event, data, captured));
			return numSubscribers(topic) > 0;
		}
		const operation = deliveryAuthorization.begin();
		try {
			if (wireOption != null) {
				if (seq !== null) recordSeen(maxSeenSeq, topic, seq, seqBound);
				const wireOpts = { compress: compressOption === true, epoch: seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue) };
				rememberPreparedBody(wireOpts, body);
				return builtinPublishWire.call(platform, topic, event, data, wireOption, wireOpts, RELAY_RECEIVE, seq);
			}
			if (seq !== null) recordSeen(maxSeenSeq, topic, seq, seqBound);
			const envelope = completeSerializedEnvelope(body, seq, jitterOption);
			fatal(envelope.length > 0, 'envelope.empty', null);
			const compress = WS_COMPRESSION_ON && compressOption !== false;
			const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
			if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress, epoch);
			const walked = fanOut(topic, envelope, null, compress, epoch);
			counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
			const sent = (walked & FANOUT_SENT) !== 0;
			if (wsDebug) {
				console.log('[svelte-adapter-ws/runtime.websocket] deliverReceived topicRef=%s eventRef=%s bytes=%d delivered=%s',
					privateValueMetadata(topic, 'topic').ref,
					privateValueMetadata(event, 'event').ref,
					envelope.length, sent);
			}
			return sent;
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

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
		if (deliveryAuthorization.deciding) {
			const captured = messages.map(({ topic, event, data }, i) => ({
				topic, event, data,
				options: { seq: msgSeqs[i], epoch: msgSeqs[i] === false || msgSeqs[i] === null ? null : msgEpochs[i] ?? readPublishEpoch(platform, topic, topicEpochValue), relay: msgRelays[i], jitterMs: msgJitters[i], onCommit: msgOnCommits?.[i] }
			}));
			captureDeferredBodies(captured, ({ topic, event, data }) => envelopePrefix(topic, event) + envelopeData(data));
			deliveryAuthorization.deferOperation(() =>
				builtinPublishBatched.call(platform, captured, { compress: compressOptIn, onCommit }));
			return;
		}
		const operation = deliveryAuthorization.begin();
		try {
			const firstTopic = messages[0].topic;
			const bodies = operation ? deferredBodies(messages) : undefined;
			let allSameTopic = true;
			for (let i = 1; i < messages.length; i++) {
				if (messages[i].topic !== firstTopic) { allSameTopic = false; break; }
			}
			/** @type {Set<string> | null} */
			let batchTopics = null;
			if (!allSameTopic) {
				batchTopics = new Set();
				for (let i = 0; i < messages.length; i++) batchTopics.add(messages[i].topic);
			}
			if (!batchFastPathEligible(firstTopic, batchTopics)) {
				// The batch is atomic on this path too: admitting per event would
				// deliver a prefix and refuse the tail, which is the mid-batch
				// shedding the budget forbids. Each topic carries its own
				// recipient count here (the paths differ only in dispatch), and a
				// tenant decides once on everything it owns in the batch.
				if (egressGate.armed && !admitBatchEgress(messages, null)) return;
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
			const recipients = numSubscribers(messages[0].topic);
			const gateArmed = egressGate.armed;
			let egressTenant = null;
			if (gateArmed) {
				if (allSameTopic) {
					egressTenant = resolvePublishTenant(firstTopic);
					if (!admitPublishEgress(firstTopic, egressTenant, messages.length, messages.length * recipients)) return;
				} else if (!admitBatchEgress(messages, recipients)) return;
			}
			// Fast path: build per-event envelopes (each stamped with its topic's
			// seq) and a shared batch frame for cap-able subscribers.
			/** @type {Array<{ topic: string, env: string, seq: number | null }>} */
			const events = new Array(messages.length);
			// A later serialization failure refuses the whole shared frame. Prepare
			// every body before any entry advances its topic's sequence or seen mark.
			for (let i = 0; i < messages.length; i++) {
				const m = messages[i];
				const topic = m.topic;
				const event = m.event;
				events[i] = { topic, event, env: bodies ? bodies[i] : envelopePrefix(topic, event) + envelopeData(m.data), seq: null };
			}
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
				const env = completeSerializedEnvelope(entry.env, seq, msgJitters[i]);
				entry.env = env;
				entry.seq = seq;
				entry.epoch = seq === null ? null : msgEpochs[i] ?? readPublishEpoch(platform, entry.topic, topicEpochValue);
				// One egress charge per logical publish: each batched event is one,
				// priced at its own envelope's UTF-8 bytes times the shared
				// recipient set. The batch frame's wrapper bytes are uncharged
				// overhead, so a tenant pays the same for N events whether the
				// runtime batches them or not.
				chargePublishEgress(entry.topic,
					gateArmed ? (allSameTopic ? egressTenant : resolvePublishTenant(entry.topic)) : null,
					1, recipients, env.length, chargeableBytes(env, recipients));
			}
			// Cross-worker relay: one frame carrying the pre-built per-event
			// envelopes. The receiving worker re-runs the fast/slow detection
			// against ITS OWN subscriber set and dispatches accordingly, so the
			// wire-batching win survives worker boundaries instead of degrading
			// to per-event relays. Each event's stamped seq rides along.
			let relayedBatch = false;
			if (parentPort) {
				/** @type {Array<import('./relay.js').RelayBatchedEntry>} */
				const relayed = [];
				for (let i = 0; i < messages.length; i++) {
					if (msgRelays[i] !== false) {
						relayed.push({ topic: events[i].topic, env: events[i].env, seq: events[i].seq, epoch: events[i].epoch });
					}
				}
				if (relayed.length > 0) relayedBatch = relayBatched(relayed, compressOptIn);
			}
			if (resumeBuffers.size > 0) {
				for (let i = 0; i < events.length; i++) captureResumeFrame(events[i].topic, events[i].seq, events[i].env, compressOptIn, events[i].epoch);
			}
			const reached = deliverBatchedEnvelopes(events, firstTopic, batchTopics, compressOptIn);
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
						perCommit !== undefined ? { relayed: entryRelayed, seq } : undefined,
						onCommit !== undefined ? { index: i, topic: events[i].topic, event: messages[i].event, data: messages[i].data, relayed: entryRelayed, seq } : undefined,
						commitErrors
					);
				}
			}
			if (wsDebug) {
				const fanoutTopic = allSameTopic ? firstTopic : messages[0].topic;
				console.log('[svelte-adapter-ws/runtime.websocket] publishBatched events=%d single-topic=%s fanoutTopicRef=%s delivered=%s',
					events.length, allSameTopic,
					fanoutTopic === null ? 'mixed' : privateValueMetadata(fanoutTopic, 'topic').ref, reached);
			}
			throwCommitErrors(commitErrors);
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

	/**
	 * @param {Array<{ topic: string, event: string, data?: unknown, options?: object }>} messages
	 * @param {{ onCommit?: Function } | undefined} [options]
	 * @returns {boolean[]}
	 */
	batch(messages, options) {
		const onCommit = readCommitHook(options, 'batch');
		// Snapshot every message's option fields once and vet each snapshot
		// BEFORE the first publish: a mixed safe/unsafe batch fails atomically
		// instead of delivering a prefix, and the snapshot handed to publish()
		// is the same read the check judged - a stateful accessor cannot pass
		// the pre-pass and stamp under different values.
		const snapshots = new Array(messages.length);
		for (let i = 0; i < messages.length; i++) {
			const o = /** @type {any} */ (messages[i].options);
			const snap = o == null
				? o
				: { seq: o.seq, epoch: resolvePublishEpoch(o.epoch), relay: o.relay, compress: o.compress, jitterMs: o.jitterMs, onCommit: readCommitHook(o, 'batch') };
			assertClusterSequenceAuthority(snap);
			// And the VALUE, on the same snapshot the authority check just
			// read. The authority question is answered for the whole batch up
			// here, but the value question used to happen inside each
			// per-message publish() below - so a batch whose third entry
			// carried an unstampable seq delivered its first two and then
			// threw. Independent of topology, which is the point:
			// clusterSequenceValuesAccepted returns accepted without reading
			// the value whenever the runtime is not multi-worker, so on the
			// default deployment the pre-pass vetted nothing the caller wrote.
			assertStampableSeq(snap?.seq);
			snapshots[i] = snap;
		}
		if (deliveryAuthorization.deciding) {
			const captured = messages.map(({ topic, event, data }, i) => {
				const snap = snapshots[i];
				const options = snap?.seq === false || snap?.seq === null || snap?.epoch != null
					? snap : { ...snap, epoch: readPublishEpoch(platform, topic, topicEpochValue) };
				return { topic, event, data, options };
			});
			captureDeferredBodies(captured, ({ topic, event, data }) => envelopePrefix(topic, event) + envelopeData(data));
			deliveryAuthorization.deferOperation(() => builtinBatch.call(platform, captured, { onCommit }));
			return captured.map((message) =>
				numSubscribers(message.topic) > 0 || !!(parentPort && message.options?.relay !== false));
		}
		const operation = deliveryAuthorization.begin();
		try {
			const bodies = operation ? deferredBodies(messages) : undefined;
			const results = [];
			/** @type {unknown[] | null} */
			let commitErrors = null;
			for (let i = 0; i < messages.length; i++) {
				const { topic, event, data } = messages[i];
				let snap = snapshots[i];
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
				results.push(builtinPublish.call(platform, topic, event, data, snap, PUBLISH_PREPARED, bodies?.[i]));
			}
			throwCommitErrors(commitErrors);
			return results;
		} finally {
			deliveryAuthorization.finish(operation);
		}
	},

	publishWire,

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
	sendWire(ws, topic, event, data, wire, options) {
		const seq = resolveSendSeq(options != null ? options.seq : undefined);
		const epochOption = resolveSendEpoch(options?.epoch);
		const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
		if (deliveryAuthorization.deciding) {
			const captured = { seq: seq ?? false, epoch, compress: options?.compress };
			let ud;
			try { ud = /** @type {any} */ (ws).getUserData(); } catch { counters.closedWsAborts++; return 2; }
			if (!ud[WS_CAPS]?.has(wire.capability) || wireStatePoisoned(ud, wire.capability)) {
				rememberPreparedBody(captured, envelopePrefix(topic, event) + envelopeData(data));
			}
			deliveryAuthorization.deferOperation(() => builtinSendWire.call(platform, ws, topic, event, data, wire, captured));
			return 0;
		}
		const operation = deliveryAuthorization.begin();
		try {
			let ud;
			try { ud = /** @type {any} */ (ws).getUserData(); } catch { counters.closedWsAborts++; return 2; }
			const caps = ud[WS_CAPS];
			const compress = WS_COMPRESSION_ON && Boolean(options && options.compress === true);
			let payload = null;
			let schemaVersion = wire.schemaVersion;
			// A poisoned capability is served exactly like a caps-less connection:
			// the JSON envelope, never binary (see poisonWireState).
			if (caps && caps.has(wire.capability) && !wireStatePoisoned(ud, wire.capability)) {
				if (wire.state) {
					// Share the connection's codec state with publishWire so a
					// snapshot catalog interns ids the following frames reference
					// against the same dictionary.
					const state = ensureWireState(ws, ud, wire);
					const override = state?.schemaVersion;
					if (typeof override === 'number') schemaVersion = override;
					if (isWireVersion(schemaVersion)) payload = wire.encode(event, data, state);
				} else if (isWireVersion(schemaVersion)) {
					payload = wire.encode(event, data);
				}
			}
			if (payload == null) return sendDirectJson(ws, ud, topic, event, data, seq, compress, epoch, operation ? preparedBatchBody(options) : undefined);
			if (!isUint8Array(payload)) throw new TypeError('wire.encode must return Uint8Array or null');
			const id = ensureWireId(ws, ud, topic);
			if (id === -1) {
				// Dropped wire-id announce: the client can never resolve this
				// topic's numeric id, so binary for this capability is permanently
				// undecodable here. JSON for this frame + poison.
				poisonWireState(ws, ud, wire.capability);
				return sendDirectJson(ws, ud, topic, event, data, seq, compress, epoch, operation ? preparedBatchBody(options) : undefined);
			}
			// The frame slot carries 0 for "no seq", which is the wire's own
			// spelling for absent - not a stamped zero.
			const frame = wireFrame(schemaVersion, id, seq ?? 0, payload, caps, epoch);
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
				let entrySeqs = null;
				let sawExplicitEntrySeq = false;
				for (let i = 0; i < count; i++) {
					const entry = entries[i];
					datas[i] = entry.data;
					excludes[i] = entry.excludeWs;
					// The entry lane speaks the same table as the options lane -
					// resolveEntrySeq is the ONE spelling of it for every surface:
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
				// deliver a prefix of the batch under a ceiling, which is both the
				// mid-batch shedding this budget forbids and a partial delivery
				// reported to the caller as success. Recipients are read once here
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
					const version = wire?.schemaVersion;
					const encoded = wire != null && isWireVersion(version) && (capCounts.has(wire.capability) || excluded != null);
					const payload = encoded ? encodeStatelessWirePayload(wire, event, datas[i]) : undefined;
					const skip = canSkip && encoded && binaryOnly(wire, payload, wire.shared && !excluded,
						topic, sharedTopics, jsonSubscribers, wsConnections, capCounts, hasPoisonedWireCap);
					prepared[i] = {
						body: skip ? null : bodies ? bodies[i] : prefix + envelopeData(datas[i]),
						encoded, version,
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
							if (entryRelayed !== null) per.onCommit = (c) => { entryRelayed[i] = c.relayed; };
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
				if (entry.excludeWs != null) anyExclude = true;
				// The entry lane speaks the same table as the options lane, and
				// resolveEntrySeq is the ONE spelling of it for every surface:
				// number and bigint are the explicit authority, true is the
				// counter, false and null are no-seq - each an OVERRIDE of the
				// shared options for this entry - undefined inherits, and anything
				// else refuses the whole batch HERE, in the pre-pass, before the
				// egress ceiling has answered and before a single entry is stamped.
				// Hand-rolling the number arm here is what let an over-range value
				// through this pass and into the stamping loop, where the throw
				// landed after earlier entries had already been stamped.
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
			const seqs = new Array(count);
			const envelopes = new Array(count);
			const batchEpoch = opts?.epoch ?? readPublishEpoch(platform, topic, topicEpochValue);
			const prefix = envelopePrefix(topic, event);
			for (let i = 0; i < count; i++) {
				envelopes[i] = bodies ? bodies[i] : prefix + envelopeData(datas[i]);
			}
			let batchBytes = 0;
			let batchWireBytes = 0;
			// The batch records ONE watermark when every entry drew the counter -
			// they are monotone, so the highest is the only one that moves it - and
			// falls back to a per-entry pass when an explicit authority is mixed in.
			let highestSeq = null;
			for (let i = 0; i < count; i++) {
				// An explicit entry seq is authoritative for its entry; every other
				// entry draws from the batch options, so `{ seq: false }` - the one
				// spelling a clustered batch may carry - really stamps nothing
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
				envelopes[i] = completeSerializedEnvelope(envelopes[i], seqs[i] || null, null);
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
				for (let i = 0; i < count; i++) captureResumeFrame(topic, seqs[i] === 0 ? null : seqs[i], envelopes[i], compress, seqs[i] === 0 ? null : batchEpoch);
			}
			// JSON fast path: no live connection wants binary for this codec and
			// no entry excludes a socket - N fan-outs, byte-identical to N
			// publishWire calls, each reporting its own outcome off its walk. A
			// batch into an empty topic is N fan-outs that reached nobody. The
			// per-connection walk below reports none, as the family's walk
			// reports none.
			if (!anyExclude && !capCounts.has(wire?.capability)) {
				let sent = false;
				for (let i = 0; i < count; i++) {
					const walked = fanOut(topic, envelopes[i], null, compress, seqs[i] === 0 ? null : batchEpoch);
					counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
					if ((walked & FANOUT_SENT) !== 0) sent = true;
				}
				finishStatefulWireBatch(relayed, onCommit, topic, event, wire, envelopes, datas, seqs, entrySeqs, compressIntent, batchEpoch);
				return sent || relayed;
			}
			const subscribers = subscribersOf(topic);
			if (!subscribers) {
				finishStatefulWireBatch(relayed, onCommit, topic, event, wire, envelopes, datas, seqs, entrySeqs, compressIntent, batchEpoch);
				return relayed;
			}
			const capable = capCounts.has(wire?.capability);
			const caches = deliveryAuthorization.armed
				? envelopes.map(() => deliveryAuthorization.cache())
				: null;
			let delivered = false;
			for (const rawWs of subscribers) {
				if (rawWs.readyState !== 1) continue;
				const facade = wsWrappers.get(rawWs);
				if (!facade) continue;
				// Per-entry exclusion: the call-level socket is the DEFAULT for
				// every entry and an entry carrying its own overrides it, so a
				// connection excluded from some entries gets its own filtered
				// batch. A null entry value is absent, not an override to nothing.
				/** @type {number[] | null} */
				let keep = null;
				for (let i = 0; i < count; i++) {
					const ex = excludes[i] != null ? excludes[i] : sharedExclude;
					if (ex !== null && (ex === facade || ex === rawWs)) {
						if (keep === null) {
							keep = [];
							for (let j = 0; j < i; j++) keep.push(j);
						}
					} else if (keep !== null) {
						keep.push(i);
					}
				}
				const idx = keep === null ? null : keep;
				const connDatas = idx === null ? datas : idx.map((i) => datas[i]);
				if (connDatas.length === 0) continue;
				const connSeqs = idx === null ? seqs : idx.map((i) => seqs[i]);
				const connEnvelopes = idx === null ? envelopes : idx.map((i) => envelopes[i]);
				const connCaches = caches === null || idx === null ? caches : idx.map((i) => caches[i]);
				let ud = null;
				try { ud = /** @type {any} */ (facade).getUserData(); } catch { counters.closedWsAborts++; continue; }
				const caps = ud[WS_CAPS];
				if (!capable || !caps || !caps.has(wire.capability) || wireStatePoisoned(ud, wire.capability)) {
					let ok = false;
					try {
						for (let i = 0; i < connEnvelopes.length; i++) {
							const payload = wireEnvelope(connEnvelopes[i], caps, connSeqs[i] === 0 ? null : batchEpoch);
							if (deliveryAuthorization.send(facade, payload, false, compress, null, payload === connEnvelopes[i] ? connCaches?.[i] : null) !== 2) ok = true;
						}
					} catch { counters.closedWsAborts++; continue; }
					if (ok) delivered = true;
					continue;
				}
				const state = ensureWireState(facade, ud, wire);
				const result = deliverStatefulWireBatch({
					epoch: batchEpoch,
					wire,
					event,
					datas: connDatas,
					envelopes: connEnvelopes,
					seqs: connSeqs,
					state: state ?? {},
					ws: facade,
					ud,
					topic,
					ensureId: ensureWireId,
					poison: poisonWireState,
					compress,
					counters,
					caches: connCaches
				});
				if (result !== 3) delivered = true;
			}
			finishStatefulWireBatch(relayed, onCommit, topic, event, wire, envelopes, datas, seqs, entrySeqs, compressIntent, batchEpoch);
			return delivered || relayed;
		} finally {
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
		if (!Array.isArray(entries) || entries.length === 0) return 1;
		if (deliveryAuthorization.deciding) {
			const captured = entries.map(({ data }) => ({ data }));
			const capturedOptions = { compress: options?.compress };
			let ud;
			try { ud = /** @type {any} */ (ws).getUserData(); } catch { counters.closedWsAborts++; return 2; }
			if (!wire.state || !ud[WS_CAPS]?.has(wire.capability) || wireStatePoisoned(ud, wire.capability)) {
				captureDeferredBodies(captured, ({ data }) => envelopePrefix(topic, event) + envelopeData(data));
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
					const json = (bodies ? bodies[i] : envelopePrefix(topic, event) + envelopeData(d)) + '}';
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
			const override = state.schemaVersion;
			const version = typeof override === 'number' ? override : wire.schemaVersion;
			if (!isWireVersion(version)) return sendJsonFrom(0, datas);
			const schemaVersion = caps.has(WIRE_NO_SEQ_CAP) ? version | WIRE_FLAG_NO_SEQ : version;
			const payload = wire.encode(event + '-batch', { updates: datas }, state);
			if (payload == null) {
				// The codec declined the batch (older codec, unrepresentable entry):
				// the N sendWire bodies this call replaces.
				let result = 1;
				for (let i = 0; i < count; i++) {
					const p = wire.encode(event, datas[i], state);
					if (p == null) {
						const json = (bodies ? bodies[i] : envelopePrefix(topic, event) + envelopeData(datas[i])) + '}';
						try { result = deliveryAuthorization.send(ws, json, false, compress); } catch { counters.closedWsAborts++; return 2; }
						if (result !== 2) bumpOut(ud, json);
						continue;
					}
					if (!isUint8Array(p)) throw new TypeError('sendWireBatch: wire.encode must return Uint8Array or null');
					const id = ensureWireId(ws, ud, topic);
					if (id === -1) {
						poisonWireState(ws, ud, wire.capability);
						return sendJsonFrom(i, datas);
					}
					const frame = buildBinaryFrame(schemaVersion, id, 0, p);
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
			const id = ensureWireId(ws, ud, topic);
			if (id === -1) {
				// Dropped wire-id announce; the batch encode already advanced this
				// connection's dictionaries - the desync poisoning exists for.
				poisonWireState(ws, ud, wire.capability);
				return sendJsonFrom(0, datas);
			}
			const frame = buildBinaryFrame(schemaVersion, id, 0, payload);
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
		const envelope = envelopePrefix(topic, event) + envelopeData(data) + '}';
		const operation = deliveryAuthorization.begin();
		try {
			const compress = WS_COMPRESSION_ON && Boolean(options && options.compress === true);
			const targets = [];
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
					// Fail-closed: an async filter cannot gate a synchronous walk.
					if (!sendToAsyncWarned) {
						sendToAsyncWarned = true;
						console.error(adapterConsoleLine(ADAPTER_ERROR_IDS.SENDTO_ASYNC_FILTER));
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
			const cache = deliveryAuthorization.cache();
			for (const facade of targets) {
				let result;
				try { result = deliveryAuthorization.send(facade, envelope, false, compress, null, cache); }
				catch { counters.closedWsAborts++; continue; }
				if (result !== 2) bumpOut(/** @type {any} */ (facade).getUserData(), envelope);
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
	sendCoalesced(facade, { key, topic, event, data }) {
		let userData;
		try {
			userData = /** @type {any} */ (facade).getUserData();
		} catch {
			counters.closedWsAborts++;
			return;
		}
		const prefix = envelopePrefix(topic, event);
		let pending = userData[WS_COALESCED];
		if (!pending) {
			pending = new Map();
			userData[WS_COALESCED] = pending;
		}
		assert(pending instanceof Map, 'coalesce.userdata-pending-type', null);
		// At cap with a brand-new key: drop the oldest insertion-order
		// entry. sendCoalesced is latest-value-wins by contract, so an
		// evicted oldest is simply a value the caller already replaced
		// with a fresher write under the same key (or, with unbounded
		// distinct keys, the caller is leaking and the oldest-pending
		// is the most stale value to lose).
		if (pending.size >= MAX_COALESCED_KEYS_PER_CONNECTION && !pending.has(key)) {
			const oldest = pending.keys().next().value;
			if (oldest !== undefined) {
				pending.delete(oldest);
				if (pending === singleFlushPending) { singleFlushEvicted = true; singleFlushTouched = true; }
			}
		}
		const entry = { topic, event, data, prefix };
		pending.set(key, entry);
		if (pending.size === 1 && singleFlushPending === null && coalescedDrainDepth === 0) {
			flushSingleCoalesced(facade, userData, pending, key, entry);
		} else {
			flushCoalescedFor(facade, entry);
		}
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
			for (const facade of wsConnections) {
				try {
					const userData = /** @type {any} */ (facade).getUserData();
					if (filter) {
						const decision = filter(userData);
						if (decision && typeof (/** @type {any} */ (decision).then) === 'function') continue;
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
		return requestSocket(ws, event, data, options, null);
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
			const timeoutMs = (options && options.timeoutMs) || DEFAULT_REQUEST_TIMEOUT_MS;
			const subscribers = subscribersOf(topic);
			const targets = [];
			if (subscribers) {
				for (const rawWs of subscribers) {
					const facade = wsWrappers.get(rawWs);
					if (facade) targets.push(facade);
				}
			}
			return Promise.all(targets.map((facade) =>
				requestSocket(facade, event, data, { timeoutMs }, topic)
					.then((reply) => ({ ok: true, reply }))
					.catch((err) => ({ ok: false, error: (err && err.message) ? err.message : String(err) }))
			));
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
	 * The registry the build resolved from `websocket.metrics`, or null when
	 * the option is unset. The operator's own object, not the mirroring
	 * wrapper the runtime registers through, so an app's scrape route reads
	 * exactly what it configured.
	 */
	get metrics() { return counters.activeMetricsRegistry ?? metricsRegistry; },

	/**
	 * Attach a live metrics registry at runtime (typically inside `init({ platform })`)
	 * so the adapter registers its own instruments - including pre-hook upgrade
	 * refusal counters (`upgrade_rejected_total{reason}`) - directly onto the
	 * application's single shared registry without setting `websocket.metrics` or
	 * bundling a duplicate copy of the metrics module.
	 *
	 * Idempotent when called again with the same registry reference; throws if a
	 * different registry is already configured (statically or via an earlier call).
	 *
	 * @param {any} registry
	 */
	setMetrics(registry) {
		validateMetricsRegistry(registry);
		const current = counters.activeMetricsRegistry ?? metricsRegistry;
		if (current === registry) return;
		if (current != null) throw new Error('Metrics registry is already configured');
		if (counters.setMetricsHandler !== null) {
			counters.setMetricsHandler(registry);
		}
		counters.activeMetricsRegistry = registry;
	},

	/**
	 * The merged cluster metrics document as Prometheus text, or null when no
	 * registry is configured. Single-process deployments take the same merge
	 * minus the round trip, so the shape a scrape route parses does not depend
	 * on the deployment mode.
	 * @param {{ timeoutMs?: number }} [options]
	 */
	metricsSnapshot(options) { return metricsSnapshot(options); },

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
		if (held && !membershipUnconfirmed(ud, topic)) return null;
		if (exceedsSubscriptionCap({ held, size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) return 'RATE_LIMITED';
		if (exceedsPendingSubscribeCap({ pending: pendingSubscribeTotal(ud), max: MAX_PENDING_SUBSCRIBES_PER_CONNECTION })) return 'RATE_LIMITED';
		// Track the in-flight subscribe so a revocation landing during the
		// hook await can cancel it: platform.unsubscribe tombstones the topic
		// in the pending set and the landing below discards the grant instead
		// of subscribing.
		const pendingToken = beginPendingSubscribe(ud, topic, held);
		const denial = await runUserSubscribeGate(facade, topic, 'platform');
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
			if (heldVerdict === 'ack') return null;
			if (heldVerdict === 'deny-unwind') {
				unwindRevokedMembership(facade, topic);
				runUnsubscribeHook(wsModule.unsubscribe, facade, topic, { platform: ud[WS_PLATFORM] });
			}
			return 'FORBIDDEN';
		}
		if (exceedsSubscriptionCap({ held: heldAfter, size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
			settlePendingSubscribe(ud, topic, pendingToken);
			return 'RATE_LIMITED';
		}
		if (!settlePendingSubscribe(ud, topic, pendingToken, true)) return 'FORBIDDEN';
		try {
			/** @type {any} */ (facade).subscribe(topic);
		} catch {
			counters.closedWsAborts++;
			return null;
		}
		addLogicalSubscription(subs, topic);
		// Programmatic join of an already-shared topic cohorts the socket too.
		const sharedEntry = resolveSharedTopicOnSubscribe(topic);
		if (sharedEntry !== undefined) joinSharedCohort(facade, /** @type {any} */ (facade).getUserData(), topic, sharedEntry);
		return null;
	},

	/**
	 * Pure gate: consult the hook chain without subscribing.
	 * @param {object} facade
	 * @param {string} topic
	 * @param {{ requireGrant?: boolean } | undefined} [options]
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
			let granted;
			try { const ud = /** @type {any} */ (facade).getUserData(); granted = membershipUnconfirmed(ud, topic) ? null : ud[WS_SUBSCRIPTIONS]; }
			catch { counters.closedWsAborts++; return 'FORBIDDEN'; }
			if (deniesUngrantedObserve(subscribeAuth.enabled, observerRequiresMembership, granted, topic)) {
				return 'FORBIDDEN';
			}
		}
		const denial = await runUserSubscribeGate(facade, topic, requireGrant ? 'observer' : 'check');
		if (denial !== null) return denial;
		if (requireGrant) {
			// Re-read after the async hook: a grant revoked inside that await
			// must not produce an allow answer after it is gone.
			let granted;
			try { const ud = /** @type {any} */ (facade).getUserData(); granted = membershipUnconfirmed(ud, topic) ? null : ud[WS_SUBSCRIPTIONS]; }
			catch { counters.closedWsAborts++; return 'FORBIDDEN'; }
			if (deniesUngrantedObserve(subscribeAuth.enabled, observerRequiresMembership, granted, topic)) {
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
		subscribeAuth.enabled = true;
		if (mode === 'strict') subscribeAuth.strict = true;
		return subscribeAuth.strict ? 'strict' : 'legacy';
	},

	/**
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
		if (!subs.has(topic)) return cancelledPending;
		try {
			/** @type {any} */ (facade).unsubscribe(topic);
		} catch {
			counters.closedWsAborts++;
			return false;
		}
		removeLogicalSubscription(subs, topic);
		if (sharedTopics.has(topic)) leaveSharedCohort(facade, /** @type {any} */ (facade).getUserData(), topic);
		const evictedTopicIds = evictUnsubscribedTopicWireIds(ud, WS_TOPIC_IDS, WS_SUBSCRIPTIONS);
		if (evictedTopicIds.length > 0 && !isClosePending(facade) && ud[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
			sendControl(facade, wireIdRetireFrame(evictedTopicIds));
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
		let ud;
		try {
			ud = /** @type {any} */ (facade).getUserData();
		} catch {
			counters.closedWsAborts++;
			return false;
		}
		if (!ud) return false;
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
			deliveryAuthorization.deferOperation(() => publishGameToRoom(senderWs, topic, event, data, id, captured));
			return { seq: null, delivered: 0 };
		}
		return publishGameToRoom(senderWs, topic, event, data, id, null);
	},

	get assertions() { return readAssertionCounts(); },

	get closedWsAborts() { return counters.closedWsAborts; },

	introspect() {
		const p = /** @type {any} */ (this).pressure;
		return {
			connections: wsConnections.size,
			closedWsAborts: counters.closedWsAborts,
			protection: /** @type {any} */ (this).protection,
			maxPayloadLength: /** @type {any} */ (this).maxPayloadLength,
			pressure: {
				sampledAt: p.sampledAt ?? null,
				stale: p.stale === true,
				active: p.active,
				reason: p.reason,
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
			assertions: Object.fromEntries(readAssertionCounts())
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
		for (const [rawWs, topics] of allSockets()) {
			if (!topics.has(topic)) continue;
			const facade = wsWrappers.get(rawWs);
			if (!facade) continue;
			try {
				fn(facade, /** @type {any} */ (facade).getUserData());
			} catch {
				counters.closedWsAborts++;
			}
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
	topic(name) {
		if (!_topicHelperCache) _topicHelperCache = createTopicHelperCache(publish);
		return _topicHelperCache(name);
	},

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
	 * @param {string} name
	 * @returns {number} the minted epoch, as topicEpoch(name) now answers
	 */
	bumpTopicEpoch(name) {
		return mintTopicEpoch(name);
	},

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

// Captured at platform construction so internal delegation, relay, and
// deliverReceived invoke the built-in methods directly, never a
// caller-installed external-bus wrapper on `platform` (which would otherwise
// double-intercept batch/slow-path calls, loop back onto the bus, or receive
// private RELAY_RECEIVE symbols).
const builtinPublish = platform.publish;
const builtinPublishWire = platform.publishWire;
const builtinPublishWireBatch = platform.publishWireBatch;
const builtinSendWire = platform.sendWire;
const builtinSendWireBatch = platform.sendWireBatch;
const builtinBatch = platform.batch;
const builtinPublishBatched = platform.publishBatched;
const builtinDeliverReceived = platform.deliverReceived;
const builtinSendCoalesced = platform.sendCoalesced;

/** @type {((name: string) => object) | null} */
let _topicHelperCache = null;

const coalescedContinuations = new WeakSet();

/**
 * The queue a single-entry flush is draining without drainCoalesced, or null.
 * A flush reached for it from inside its own serializer only enqueues, as a
 * nested drainCoalesced of an active queue does.
 */
let singleFlushPending = null;

/**
 * drainCoalesced calls in progress. While any runs, sendCoalesced takes the
 * drainCoalesced flush, so a drain of the same queue further up the stack is
 * seen there and a nested call only enqueues.
 */
let coalescedDrainDepth = 0;

/** Set when sendCoalesced evicts from the queue the single-entry flush is draining. */
let singleFlushEvicted = false;

/**
 * Set when anything queues into, or evicts from, the queue the single-entry
 * flush is draining. Every such change goes through sendCoalesced, which
 * ends in flushCoalescedFor, so while this is clear the queue holds exactly
 * what the flush last saw and the lookups that detect a replacement can be
 * skipped.
 */
let singleFlushTouched = false;

/** writeCoalesced's result when the socket threw on send. */
const COALESCED_ABORTED = -1;

/** Report a dropped entry with private identifier fields and bounded application error text. */
function reportCoalescedFailure(userData, msg, key, err) {
	try {
		emitOperationalEvent({
			source: 'svelte-adapter-ws',
			component: 'runtime.websocket',
			event: 'ws.send-coalesced.unserializable',
			severity: 'error',
			dataClass: 'pseudonymous',
			message: 'A queued sendCoalesced value has no JSON form and was dropped.',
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
 * Serialize one queued entry and write it. Returns the transport's send
 * status, 1 for a value a serializer superseded or a reported failure,
 * COALESCED_ABORTED when the socket threw, or the error to throw to the
 * caller whose own value failed.
 * @returns {number | Error}
 */
function writeCoalesced(facade, ud, pending, msg, key, callerEntry) {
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
	if ((pending !== singleFlushPending || singleFlushTouched) && pending.get(key) !== msg) return 1;
	if (payload === undefined) {
		const err = isNativeError(failure) ? failure : new TypeError('sendCoalesced data has no JSON form');
		if (msg === callerEntry) return err;
		reportCoalescedFailure(ud, msg, key, err);
		return 1;
	}
	let result;
	try { result = deliveryAuthorization.sendReplaceable(facade, payload); }
	catch {
		// Socket closed mid-drain. There will be no further drain to retry
		// on, so the rest of the buffer is dropped: the drain treats this as
		// enqueued (0), which removes the entry and halts, and the flush then
		// clears the rest.
		counters.closedWsAborts++;
		return COALESCED_ABORTED;
	}
	if (result !== 2) bumpOut(ud, payload);
	return result;
}

/**
 * Flush a connection's coalesced entries through the drain-aware pump.
 * Exported for the facade's drain callback.
 *
 * A value JSON cannot carry (a BigInt, a cycle, a throwing `toJSON`, a
 * function) is dropped here and the rest of the queue still goes out. When
 * the value is the one the caller of `sendCoalesced` just set, the flush is
 * running inside that call, so the caller gets the serializer's native error,
 * or a TypeError for any other thrown value, exactly as `send` would. Any
 * other failing entry was set while the socket was backpressured and is being
 * flushed from the drain callback, where a throw would end the process, so it
 * is reported through the operational sink instead.
 *
 * A serializer that queues again only enqueues: the active drain sends the
 * newer value for the key and never the superseded one. Repeated requeues
 * yield after bounded work and continue on a timer while the connection
 * stays open.
 *
 * @param {object} facade
 * @param {object} [callerEntry] the entry the calling `sendCoalesced` just set
 */
export function flushCoalescedFor(facade, callerEntry) {
	const operation = deliveryAuthorization.begin();
	try {
		let ud;
		try { ud = /** @type {any} */ (facade).getUserData(); }
		catch { counters.closedWsAborts++; return; }
		const pending = ud[WS_COALESCED];
		if (!pending || pending.size === 0) return;
		assert(pending instanceof Map, 'coalesce.pending-type', null);
		if (pending === singleFlushPending) { singleFlushTouched = true; return; }
		let aborted = false;
		let callerError = null;
		let yielded;
		coalescedDrainDepth++;
		try {
			yielded = drainCoalesced(pending, (msg, key) => {
				if (aborted) return 2;
				const outcome = writeCoalesced(facade, ud, pending, msg, key, callerEntry);
				if (typeof outcome !== 'number') { callerError = outcome; return 1; }
				if (outcome !== COALESCED_ABORTED) return outcome;
				aborted = true;
				return 0;
			});
		} finally {
			coalescedDrainDepth--;
		}
		settleCoalescedFlush(facade, pending, aborted, yielded, callerError);
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

/**
 * The flush for the common `sendCoalesced` call: the queue holds only the
 * entry that call just set, and no flush of any queue is running. It applies
 * drainCoalesced's rules without its iterator: the same send statuses, the
 * same handling of a serializer that replaces or adds entries, and the same
 * bound of two sends per queued entry. Entries a serializer adds are then
 * visited in queue order, past the first entry's own slot, exactly as
 * drainCoalesced's iteration reaches them.
 */
function flushSingleCoalesced(facade, ud, pending, firstKey, firstEntry) {
	const operation = deliveryAuthorization.begin();
	try {
		singleFlushPending = pending;
		singleFlushEvicted = false;
		singleFlushTouched = false;
		let aborted = false;
		let callerError = null;
		let yielded = false;
		try {
			let remaining = 2;
			let key = firstKey;
			let first = firstEntry;
			/** @type {IterableIterator<[any, any]> | null} */
			let rest = null;
			drain: for (;;) {
				let value = first;
				let retried = false;
				for (;;) {
					if (remaining-- === 0) { yielded = true; break drain; }
					let result;
					if (aborted) result = 2;
					else {
						const outcome = writeCoalesced(facade, ud, pending, value, key, firstEntry);
						if (typeof outcome !== 'number') { callerError = outcome; result = 1; }
						else if (outcome === COALESCED_ABORTED) { aborted = true; result = 0; }
						else result = outcome;
					}
					if (result === 2) { yielded = false; break drain; }
					if (!singleFlushTouched || Object.is(pending.get(key), value)) {
						pending.delete(key);
						if (result === 0) { yielded = false; break drain; }
						break;
					}
					if (result === 0) { yielded = false; break drain; }
					if (!pending.has(key)) break;
					if (retried) { yielded = true; break; }
					retried = true;
					value = pending.get(key);
				}
				if (rest === null) {
					if (pending.size === 0) break;
					// Continue past the first entry's slot. That slot is still
					// live only if the first key is present and was never removed
					// - the drain's own delete is followed by nothing that could
					// add it back, and an eviction takes the oldest entry, which
					// is this one while it is live.
					rest = pending.entries();
					if (!singleFlushEvicted && pending.has(firstKey)) rest.next();
				}
				const step = rest.next();
				if (step.done) break;
				key = step.value[0];
				first = step.value[1];
			}
		} finally {
			singleFlushPending = null;
		}
		settleCoalescedFlush(facade, pending, aborted, yielded, callerError);
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

/** Drop an aborted queue, schedule a yielded one's continuation, throw the caller's own failure. */
function settleCoalescedFlush(facade, pending, aborted, yielded, callerError) {
	if (aborted) pending.clear();
	else if (yielded && !coalescedContinuations.has(pending)) {
		coalescedContinuations.add(pending);
		setTimer(() => {
			coalescedContinuations.delete(pending);
			if (!wsConnections.has(facade)) { pending.clear(); return; }
			flushCoalescedFor(facade);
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
			if (!subs || subs.size === 0) continue;
			let gone = false;
			for (const [topic, entry] of byTopic) {
				if (gone || !subs.has(topic)) continue;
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
		// the dying frame would still hand the garbage to every local subscriber -
		// the one outcome the escalation exists to prevent.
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
		// Codec-aware relay: a set `capability` always travels with its payload
		// and only for a codec the origin found in its registry; the gate keys on
		// `capability` alone, not on `data`, because a codec may legitimately
		// encode an undefined payload (an event-only or tick frame). The local
		// re-encode carries the relay marker, so it never re-relays and cannot loop.
		if (capability !== undefined &&
			relayPublishWire(topic, event, data, capability, seq ?? null, compress, epoch)) {
			return;
		}
		// Resume cutover in flight on this worker: hold the JSON envelope a
		// resuming subscriber would receive from this cross-worker frame. The
		// codec re-encode path above captures inside publishWire.
		if (resumeBuffers.size > 0) captureResumeFrame(topic, seq, envelope, compress === true, epoch);
		const walked = fanOut(topic, envelope, null, WS_COMPRESSION_ON && compress === true, epoch);
		// The receiving worker's fan-out is its own outcome, as on the family's
		// native tier: the origin reported its local fan-out, this reports ours.
		counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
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

		const firstTopic = events[0].topic;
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
		// A resuming connection receives these events as per-event JSON on either
		// path, so hold each per-event envelope - never the wrapped batch frame.
		if (resumeBuffers.size > 0) {
			for (let i = 0; i < events.length; i++) captureResumeFrame(events[i].topic, events[i].seq, events[i].env, compress === true, events[i].epoch);
		}
		if (!batchFastPathEligible(firstTopic, batchTopics)) {
			// Slow path: per-event fan-out, mirroring the local fallback and the
			// receive-side shape cap-less subscribers on this worker would have
			// seen if the originator had taken its slow path too. Each fan-out is
			// its own outcome, as on the family's native tier.
			for (let i = 0; i < events.length; i++) {
				const walked = fanOut(events[i].topic, events[i].env, null, compressGated, events[i].epoch);
				counters.publishOutcomeHook?.((walked & FANOUT_REACHED) !== 0);
			}
			return;
		}
		// Fast path: the same shared-frame walk the local fast path takes - one
		// fan-out, one outcome.
		const reached = deliverBatchedEnvelopes(events, firstTopic, batchTopics, compressGated);
		counters.publishOutcomeHook?.(reached);
	} finally {
		deliveryAuthorization.finish(operation);
	}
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
		const subscribers = subscribersOf(topic);
		if (!subscribers || subscribers.size === 0) return;
		const data = JSON.parse(json);
		for (const rawWs of subscribers) {
			if (rawWs.readyState !== OPEN) continue;
			const facade = wsWrappers.get(rawWs);
			if (!facade) continue;
			builtinSendCoalesced.call(platform, facade, { key: topic + '\0' + key, topic, event, data });
		}
	} finally {
		deliveryAuthorization.finish(operation);
	}
}

export { hasUserSubscribeHook, runSubscribeHook, runUserSubscribeGate, reportSubscribeHookError, WS_COMPRESSION_ON, ALLOW_NON_ASCII_TOPICS };
