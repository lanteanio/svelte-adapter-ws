import { beginFragments, sendFragment, sendLastFragment, pingPayload, socketPayload, socketTopic } from './runtime/handler/socket-payload.js';
import { isSet, isUint8Array, isNativeError } from 'node:util/types';
import { createHlc, completeSerializedEnvelope, finishGameEnvelope, envelopeData, prepareBatchPublications, captureDeferredBodies, deferredBodies, readCommitHook, readBatchCommitHook, runBatchEntryCommits, throwCommitErrors, reportBatchCommits, settleBatchCommits, resolveReceivedSeq, stampSeqValue, WS_REPLAY_AUTHORITY, replayAuthority, advertiseReplayAuthority, releaseAdvertisedReplayAuthority } from './runtime/utils/epoch.js';
import { hasSendMethod, checkSendFilter, snapshotBatchEntries, snapshotBatchOptions } from './runtime/utils/publish-options.js';
import { createUnaccountedSubscriptionRegistry, confirmServerGrant, recheckWireSubscriptions, addLogicalSubscription, addWireSubscription, removeLogicalSubscription, accountClosedLogicalSubscriptions } from './runtime/utils/ws-symbols.js';
import { activeTraceContext, trace } from './runtime/tracing.js';
import { installHttpReads } from './runtime/handler/proxy-protocol.js';
import { now, monotonicNow, wallEpoch, setTimer, clearTimer, randomFloat, randomU32, randomBytes, randomUuid } from './runtime/runtime.js';
import { readTestServerOptions, testServerListenError, warnUnknownTestServerOptions } from './internal/test-server-options.js';
import { assertMountPath, assertDistinctMounts } from './runtime/utils/mount-path.js';
import { NO_SAMPLER_PUBLISH_RATE } from './runtime/utils/pressure.js';
import { parseCookies } from './runtime/cookies.js';
import { collectRequestHeaders, isFramingHeader } from './runtime/utils/request-headers.js';
import { runUnsubscribeHook } from './runtime/utils/unsubscribe-hook.js';
import { resumedFrame, authorizeResumeTopics, replayDeniedFrame, takeDeferredRecover, takeDeferredRecovers, returnDeferredRecover } from './runtime/utils/resume-authorization.js';
import { createOpenContext, getMountedMessageHook, runOpenHook, runDrainHook, runCloseHook } from './runtime/utils/hook-boundary.js';
import { registerSharedCodecPrefixes, matchSharedTopicPrefix } from './runtime/handler/state.js';
import { isClosePending, applicationCloseReason, closeFrameReason } from './runtime/utils/close-frame.js';
import { guardSocketTopics, subscribeToCohort } from './runtime/utils/subscription-topics.js';
import { createDeliveryAuthorization } from './runtime/utils/delivery-authorization.js';
import { transportDrained } from './runtime/handler/ws-drain-observer.js';
import { registerRequest, requestSendFailureDetail, reserveRequestRef } from './runtime/utils/request-outcome.js';
import { LEAVE_CLOSE_CODE } from './runtime/utils/close-contract.js';
import { LIVENESS_CAP, LIVENESS_FRAME, isLivenessProbe, livenessReply, clockReply } from './runtime/handler/liveness.js';
import { webSocketHandshakeRefusal, isWebSocketUpgradeAttempt, readRawHandshake, WEBSOCKET_VERSION } from './runtime/utils/ws-handshake.js';
import { canonicalizeAddress } from './runtime/utils/address.js';
import { invalidRequestTarget, invalidHost } from './runtime/utils/request-target.js';
import { discardResponseBody, readResponseBytes } from './runtime/handler/response-body.js';
import { responseConnectionHeaders, responseContentLength, isResponseHopHeader } from './runtime/utils/response-headers.js';
import { countHttpRequest, ALLOW_HEADER, FORBIDDEN_METHODS, upgradeTurn, endOpenTurns, applyShouldUpgradeCallback, missesHost, sendHost400, answerExpectations, refuseUnparsedForbiddenMethods, bodylessLength, resumeAfterDeclinedUpgrade, send400, sendRequestLine400, servePipelined, acceptsRequestLine, stageHeaders, assertWritableStatus, assertResponseStatus, takesWebSocketRoute, scanRawFraming } from './runtime/handler/http-helpers.js';
import { stampSeq, resolveEntrySeq, resolveSendSeq, assertStampableSeq, processEpoch, WS_SYNC_TOPIC_EPOCH, overrideTopicEpoch, topicEpochValue, mintTopicEpoch, completeEnvelope, wrapBatchEnvelope, collapseByCoalesceKey, CoalescedQueue, drainCoalesced, drainCoalescedEntry, supersededCoalesced, esc, isValidWireTopic, createScopedTopic, createTopicHelperCache, resolveRequestId, WS_REQUEST_ID_KEY, createChaosState, createUpgradeAdmission, negotiateRejection, buildAccessibleCapacityRefusalPage, isCursorLaneUpgrade, resolveWaitingRoom, createWaitingRoomRequest, sendWaitingRoomPage, jitterRetryAfter, REFUSAL_RETRY_AFTER_SECONDS, createPollCounter, containMetricInstrument, mirrorRegistry, beginMetricRegistration, readMetricMirror, validateMetricsRegistry, createPreAttachCounter, applyCapacityReason, createPosture, readAssertionCounts, assert, fatal, WS_SUBSCRIPTIONS, WS_PUBLISH_GRANT, WS_COALESCED, WS_SESSION_ID, WS_PENDING_REQUESTS, WS_PENDING_RESUMES, WS_STATS, WS_PLATFORM, WS_CAPS, WS_ATTRIBUTION, WS_TOPIC_IDS, WS_WIRE_STATE, WS_LEASE, WS_ANNOUNCED_SHARED_IDS, WS_SHARED_COHORTS, WS_CONTROL_BUDGET, declareConnectionSlots, copyUpgradeUserData, MAX_SUBSCRIPTIONS_PER_CONNECTION, MAX_PENDING_SUBSCRIBES_PER_CONNECTION, MAX_PENDING_RESUMES_PER_CONNECTION, MAX_PENDING_REQUESTS_PER_CONNECTION, MAX_COALESCED_KEYS_PER_CONNECTION, TOPIC_SEQS_WARN_THRESHOLD, PUBLISH_WARN_DEDUP_MAX } from './runtime/utils.js';
import { createByteBudget, controlFrameBytes, MAX_CONTROL_EGRESS_BYTES, CONTROL_EGRESS_WINDOW_MS, CONTROL_FLOOD_CLOSE_CODE } from './runtime/utils/byte-budget.js';
import { createSeqBound } from './runtime/utils/seq-bound.js';
import { createMetricMirror, detachPluginMetricMirror, registerAdmissionMetrics, createMetricRegistry, isBuiltInMetricsRegistry, hasBuiltInUserMetrics, withAdapterMetricsRegistration, readBuiltInCustomSamples, replayBuiltInAdapterMetrics, assertMetricsReady, replaceBuiltInMetrics } from './runtime/utils/metrics.js';
import { mergeSamples } from './runtime/utils/metrics-merge.js';
import { binaryOnly, codecDeclinesWire, codecDeclinesWireBatch, codecVersion, lateWireEnvelope, wireFrame } from './runtime/handler/wire-envelope.js';
import { readPublishEpoch, resolvePublishEpoch, resolveSendEpoch, isReplayGenerationEpoch } from './runtime/replay-generation.js';
import { buildBinaryGenerationFrame, isWireVersion, WIRE_FLAG_NO_SEQ, WIRE_NO_SEQ_CAP, buildBinaryFrame, WIRE_ID_BATCH_CAP, wireIdRetireFrame, evictUnsubscribedTopicWireIds, MAX_ANNOUNCED_WIRE_IDS, WIRE_ID_BATCH_CHUNK_SIZE, wireIdBatchFrame, BATCH_HOIST_CAP, HELLO_OK_CAP, helloOkFrame, allocWireId, retireWireId, wireIdAnnounce, createCapCounts, leaseGrantFrame, leaseReportedSaturation, controlFrameTooLargeFrame, isControlFramePrefix, WIRE_CLOCK_SYNC_TAG, DEFAULT_GRANT } from './runtime/wire.js';
import { WIRE_REVISION, incompatibleHello } from './runtime/utils/wire-revision.js';
import { KNOWN_CAPABILITIES, filterHelloCaps, allowHelloFrame } from './runtime/utils/hello-caps.js';
import { RELAY_CODEC_FAILED, encodeRelayWirePayload, createRelayWireEncoding } from './runtime/handler/relay-wire-encoding.js';
import { batchEnvelopeFor, prepareReceivedBatch, snapshotBatchedEvents } from './runtime/handler/batch-envelope.js';
import { admitSharedTopic } from './runtime/handler/shared-topic-admission.js';
import { MAX_SHARED_TOPICS, sharedTopicAvailable, createSharedTopicsFullReporter, createSharedWireIdTable } from './runtime/handler/shared-wire-id.js';
import { createWireWalkJsonCheck, deliverStatefulWireBatch, deliverStatelessWireFanout, encodeStatelessWirePayload } from './runtime/handler/wire-fanout.js';
import { isUpgradeResponse, snapshotUpgradeHeaders, warnSetCookieOnUpgradeOnce } from './runtime/utils/upgrade-headers.js';
import { upgradeRefusalResponse, readUpgradeRefusal, writeUpgradeRefusal, discardUpgradeRefusal } from './runtime/handler/upgrade-refusal.js';
import { carriesPreParsedEnvelope, deniesWireSystemTopicSubscribe, deniesWireSubscribePreHook, deniesWireSubscribeLanding, wantsRecover, recoverIsRevoked, deniesRefLessRecover, deniesRefLessRecoverBatch, recoverRequiresRefFrame, exceedsSubscriptionCap, exceedsPendingSubscribeCap, exceedsPendingResumeCap, deniesUngrantedObserve } from './runtime/utils/subscribe-policy.js';
import { noticeOpenSubscribe } from './runtime/utils/open-subscribe-notice.js';
import { noticeSubscribeLoop } from './runtime/utils/subscribe-loop-notice.js';
import { followHook, hookRuns, beginPendingSubscribe, pendingSubscribeTotal, beginSubscribeCheck, endSubscribeCheck, settlePendingSubscribe, settleHeldSubscribe, membershipUnconfirmed, heldLandingWouldAck, heldSubscribeIsAuthorized, settleDeniedSubscribe, landPendingSubscribe, unwindRevokedMembership, tombstonePendingSubscribe, isPendingSubscribeCancelled, releaseDerivedSubscriptions, hasAnyPrefixSubscribeGate, hasMatchingPrefixSubscribeGate, runPrefixSubscribeGate, isAuthorizationHook, requiresObserverMembership, isSettledSubscriptionRegistry, isSubscriptionSettled, WS_REVOKED_UNSUBSCRIBE, WS_COHORT_JOIN, WS_COHORT_LEAVE, WS_RELEASE_MEMBERSHIP } from './runtime/utils/ws-symbols.js';
import { dispatchIngressFrame, bindIngress, ingressOkFrame, ingressBoundFrame, ingressRefusedFrame, WIRE_INGRESS_CAP } from './runtime/handler/ingress.js';
import { registerGameIngress, relayClientGame, prepareGamePublish, encodeGameCompact, GAME_FANOUT_CAP, GAME_FANOUT_SCHEMA_VERSION, gameRoomUsesJson, markGameRoomJson, gameAnnouncementReceipt, gameDeliveryReceipt } from './runtime/handler/game-ingress.js';
import { createResumeEgress } from './runtime/handler/resume-egress.js';
import { WS_CURSOR_MOVE_DISPATCH, dispatchCursorMoveToMessageHook, registerCursorMoveIngress } from './runtime/handler/cursor-ingress.js';
import { containMessageWorkFailure, createMessageAdmission, messageOverloadedFrame, runAdmittedMessageHook, runAdmittedMessageWork } from './runtime/utils/message-admission.js';
import { createAttributionFailureReporter, installAttribution } from './runtime/utils/attribution.js';
import { reportEmptyUpgradeAnswer, reportResumeHookError, reportResumeHookReadError, reportShutdownHookError, reportSubscribeBatchHookError, reportSubscribeBatchResultError, reportSubscribeHookError } from './runtime/utils/hook-failure-diagnostic.js';
import { reportRecoverHookError } from './runtime/utils/recover-hook-diagnostic.js';
import { normalizeEgressOptions, createEgressAccount, binaryFrameChargeBytes, envelopeWireBytes, markAdmitted, rememberPreparedBody, preparedBatchBody, admittedByBatch } from './runtime/utils/egress-account.js';
import { privateValueMetadata } from './runtime/utils/observability-privacy.js';
import {
	assertWireSubscribeAuthorization,
	assertProtectiveNumber,
	assertSharedOptionValues,
	DEFAULT_MAX_PAYLOAD_LENGTH
} from './config-guards.js';
import { assertBatchSequenceAuthority, assertBatchEntrySequenceAuthority, assertClusterSequenceAuthorityValues } from './runtime/handler/cluster-sequence-policy.js';

// The relay receive half's token, mirroring handler/platform.js:
// module-private, never exported, never a property key, compared by identity.
const RELAY_RECEIVE_T = Symbol('adapter-ws.relay-receive');
const WIRE_BATCH_PREPARED_T = Symbol();
import { createServer as createHttpServer } from 'node:http';
import { WebSocket, WebSocketServer } from 'ws';
import { closeDrainOptions, DEFAULT_CLOSE_DRAIN_TIMEOUT_MS, normalizePeerClose, onPeerClose } from './runtime/handler/ws-close.js';
import { CLOSED_MESSAGE } from './runtime/handler/ws-facade.js';
import { runtimeVersionInfo } from './runtime/version-info.js';
import { ADAPTER_ERROR_IDS, REQUEST_CLOSED_DETAIL, adapterConsoleLine, adapterErrorMessage } from './runtime/error-registry.js';
import { emitOperationalEvent, formatDiagnostic, diagnosticError } from './runtime/diagnostic.js';
import { createDivergenceDiagnosticStore } from './runtime/divergence-diagnostics.js';

/**
 * The production runtime refuses a request whose Transfer-Encoding names
 * anything but chunked, in front of every route, and ends the connection with
 * the 400. This harness answers the same way on the routes it mirrors, because
 * an app that verifies its own handling against this server must not be shown
 * a request the real one would never have delivered.
 *
 * @param {(res: any, req: any) => void} handler
 */
const guardFramingMirror = (handler) => (res, req) => {
	if (scanRawFraming(req.rawHeaders) !== null) {
		res.cork(() => {
			res.writeStatus('400 Bad Request');
			res.writeHeader('content-type', 'text/plain');
			res.writeHeader('connection', 'close');
			res.end('Bad Request');
		});
		return;
	}
	// And the target, as production reads it on every route.
	if (invalidRequestTarget(req.getUrl(), req.getQuery())) {
		const headOnly = req.getMethod() === 'head';
		res.cork(() => {
			res.writeStatus('400 Bad Request');
			res.writeHeader('content-type', 'text/plain');
			if (headOnly) res.endWithoutBody('Bad Request'.length);
			else res.end('Bad Request');
		});
		return;
	}
	handler(res, req);
};

// Curated re-exports for downstream test code (extensions, app-side
// integration tests, custom transport bridges that need to assert on
// the wire shape). Five wire-protocol helpers, three behavior helpers,
// and all nine userData slot constants. Production-internal helpers
// (mime lookup, byte parsing, sampler internals, etc.) deliberately
// stay unexported so the surface stays semver-stable for tests without
// blocking future refactors of the production hot paths.
export {
	esc,
	completeEnvelope,
	wrapBatchEnvelope,
	isValidWireTopic,
	createScopedTopic,
	collapseByCoalesceKey,
	resolveRequestId,
	createChaosState,
	WS_SUBSCRIPTIONS,
	WS_COALESCED,
	WS_SESSION_ID,
	WS_PENDING_REQUESTS,
	WS_STATS,
	WS_PLATFORM,
	WS_CAPS,
	WS_ATTRIBUTION,
	WS_REQUEST_ID_KEY
};

/**
 * Build a JSON envelope string matching the production wire format.
 * @param {string} topic
 * @param {string} event
 * @param {unknown} [data]
 * @param {number | null} [seq]
 * @returns {string}
 */
function envelope(topic, event, data, seq) {
	return completeSerializedEnvelope(envelopeBody(topic, event, data), seq);
}

/** @param {string} topic @param {string} event @param {unknown} data */
function envelopeBody(topic, event, data) {
	return envelopePrefixT(topic, event) + envelopeData(data);
}

/** @param {string} topic @param {string} event */
function envelopePrefixT(topic, event) {
	return '{"topic":' + esc(topic) + ',"event":' + esc(event) + ',"data":';
}

/** Default shutdown budget in seconds, the same value the server entry defaults to. */
/** @param {{ cork: Function, writeStatus: Function, end: Function }} res */
function sendNotFoundT(res) {
	res.cork(() => {
		res.writeStatus('404 File Not Found');
		res.end('<html><body><h1>File Not Found</h1><hr><i>uWebSockets/20 Server</i></body></html>');
	});
}

const DEFAULT_SHUTDOWN_TIMEOUT_S = 30;

/**
 * The shutdown budget `close()` gives the app's `shutdown` hook, in ms.
 *
 * Read from `SHUTDOWN_TIMEOUT` at every call rather than once at import, so a
 * test can set the budget it wants to exercise immediately before closing.
 * `0` is the no-budget spelling, exactly as it is in production: nothing aborts
 * and the hook is awaited for as long as it takes. A value the runtime itself
 * would reject (not a number, or negative) falls back to the default rather than
 * silently disarming the budget.
 *
 * @returns {number} milliseconds, or 0 for no budget
 */
function shutdownBudgetMs() {
	const raw = process.env.SHUTDOWN_TIMEOUT;
	if (raw === undefined || raw === '') return DEFAULT_SHUTDOWN_TIMEOUT_S * 1000;
	const seconds = Number.parseInt(raw, 10);
	if (!Number.isFinite(seconds) || seconds < 0) return DEFAULT_SHUTDOWN_TIMEOUT_S * 1000;
	return seconds * 1000;
}

/**
 * A promise that settles when `signal` aborts, and never when there is none.
 *
 * The never-settling half is deliberate: it is one side of a `Promise.race`, so
 * "no budget" has to mean "this side never wins" rather than "this side wins
 * immediately".
 *
 * @param {AbortSignal | null} signal
 * @returns {Promise<void>}
 */
function whenAbortedT(signal) {
	if (!signal) return new Promise(() => {});
	if (signal.aborted) return Promise.resolve();
	return new Promise((resolve) => {
		signal.addEventListener('abort', () => resolve(), { once: true });
	});
}

// - The real-transport app ----------------------------------------------------
//
// The dispatch below is written against one app contract: `ws(path, behavior)`,
// route registration, `publish` / `numSubscribers`, and `listen(port, cb)`
// whose callback token carries the bound port and the close function. The
// simulator injects the in-memory implementation of that contract
// (src/runtime/sim-inmemory.js); this is the default implementation over a
// real node:http server + the `ws` library - the same transport the production
// runtime rides - so createTestServer serves real sockets a test can dial.
//
// The server-side socket surface honors this adapter's facade contract: the
// family tri-state send result (0 enqueued behind backpressure, 1 sent clean,
// 2 dropped past maxBackpressure) synthesized from `bufferedAmount`, and the
// throw-on-closed behavior with the facade's own closed-socket message. A
// handle stays valid through its close dispatch (the close context reads
// userData) and is invalidated when that dispatch returns, so the
// closed-socket races the dispatch hardens against (a hook awaiting while the
// client closes) throw here exactly as they do on the live facade.

const NODE_WS_OPEN = 1;
const DEFAULT_MAX_BACKPRESSURE = 1024 * 1024;

/** @param {string | undefined} ip */
function peerAddress(ip) {
	return canonicalizeAddress(ip || '127.0.0.1');
}

function createNodeApp(host, http) {
	// As production: only the WebSocket route's requests go to the 'upgrade'
	// listener; every other request asking to upgrade is an ordinary one, and
	// so is whatever the client pipelined behind it, on every node.
	/** @param {import('node:http').IncomingMessage} req */
	const shouldUpgradeCallback = (req) => {
		if (wss !== null && takesWebSocketRoute(req, wsPathN)) return true;
		resumeAfterDeclinedUpgrade(req);
		return false;
	};
	const httpServer = createHttpServer({ shouldUpgradeCallback, requireHostHeader: false });
	applyShouldUpgradeCallback(httpServer, shouldUpgradeCallback);
	installHttpReads(httpServer);
	// A method node's parser refuses is answered like the ones it accepts,
	// as on the production server.
	refuseUnparsedForbiddenMethods(httpServer);
	/** @type {any} */
	let behavior = {};
	let wsPathN = '/ws';
	/** @type {InstanceType<typeof WebSocketServer> | null} */
	let wss = null;
	/** @type {Map<string, (res: any, req: any) => void>} exact routes keyed 'METHOD /path' */
	const routes = new Map();
	/** @type {Array<{ method: string, prefix: string, handler: (res: any, req: any) => void }>} */
	const wildcards = [];
	/** @type {Set<import('ws').WebSocket>} sockets finishing their TCP close handshake after ws.end() */
	const closingSockets = new Set();
	/** @type {Map<string, Set<any>>} topic -> subscribed wrappers */
	const topicSockets = new Map();
	/** @type {WeakMap<import('node:http').IncomingMessage, Array<[string, string]>>} */
	const upgradeExtraHeaders = new WeakMap();

	// - Server-side socket wrapper -------------------------------------------

	function wrapServerSocket(rawWs, userData, onEnded) {
		/** Valid through the close dispatch; flipped when it returns. */
		let invalid = false;
		/** The close this server started, reported as production does. */
		/** @type {{ code: number, reason: Buffer } | null} */
		let serverEnd = null;
		/** @type {Set<string>} */
		const topics = new Set();
		const enc = new TextEncoder();
		// Drain as the facade synthesizes it: a send that leaves bytes buffered
		// marks the socket pressured, and the write callback that finds the
		// buffer empty runs the behaviour's drain once for that episode.
		let pressured = false;
		const onFlushed = () => {
			if (pressured && !invalid && rawWs.readyState === NODE_WS_OPEN && rawWs.bufferedAmount === 0) {
				pressured = false;
				behavior.drain?.(wrapper);
			}
		};
		const wrapper = {
			_topics: topics,
			_raw: rawWs,
			_serverEnd() { return serverEnd; },
			_invalidate() {
				invalid = true;
				for (const t of topics) {
					const set = topicSockets.get(t);
					if (set) { set.delete(wrapper); if (set.size === 0) topicSockets.delete(t); }
				}
				topics.clear();
			},
			getUserData() {
				// Survives the close, as the family's socket does: the userData
				// object outlives the handle, and a request or send on the closed
				// socket refuses at the send.
				return userData;
			},
			send(message, isBinary = false, _compress = false) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				if (rawWs.bufferedAmount >= behavior.maxBackpressure) {
					// Past the ceiling the frame is shed, exactly as the facade
					// sheds it.
					if (behavior.closeOnBackpressureLimit) rawWs.terminate();
					return 2;
				}
				const payload = typeof message === 'string' || message instanceof Uint8Array
					? message
					: socketPayload(message);
				rawWs.send(payload, { binary: !!isBinary }, onFlushed);
				if (rawWs.bufferedAmount > 0) {
					pressured = true;
					return 0;
				}
				return 1;
			},
			subscribe(topic) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				topics.add(topic);
				let set = topicSockets.get(topic);
				if (!set) { set = new Set(); topicSockets.set(topic, set); }
				set.add(wrapper);
				return true;
			},
			unsubscribe(topic) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				topic = socketTopic(topic);
				if (!topics.delete(topic)) return false;
				const set = topicSockets.get(topic);
				if (set) { set.delete(wrapper); if (set.size === 0) topicSockets.delete(topic); }
				return true;
			},
			publish(topic, message, isBinary = false, compress = false) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				const set = topicSockets.get(topic);
				if (!set) return false;
				let reached = false;
				for (const peer of [...set]) {
					if (peer === wrapper || peer._raw.readyState !== NODE_WS_OPEN) continue;
					try { peer.send(message, isBinary, compress); reached = true; } catch {}
				}
				return reached;
			},
			isSubscribed(topic) { return topics.has(socketTopic(topic)); },
			getTopics() { return [...topics]; },
			getBufferedAmount() {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				return rawWs.bufferedAmount || 0;
			},
			getRemoteAddress() {
				const ip = peerAddress(rawWs._socket?.remoteAddress);
				const parts = ip.split('.');
				return parts.length === 4
					? new Uint8Array(parts.map((n) => Number(n) & 0xff)).buffer
					: new Uint8Array([127, 0, 0, 1]).buffer;
			},
			getRemoteAddressAsText() {
				return enc.encode(peerAddress(rawWs._socket?.remoteAddress)).buffer;
			},
			getRemotePort() { return rawWs._socket?.remotePort ?? 0; },
			ping(message) {
				if (rawWs.readyState !== 1) throw new Error(CLOSED_MESSAGE);
				const payload = pingPayload(message);
				if (rawWs.bufferedAmount >= behavior.maxBackpressure) {
					if (behavior.closeOnBackpressureLimit) rawWs.terminate();
					return 2;
				}
				rawWs.ping(payload, false, onFlushed);
				if (rawWs.bufferedAmount === 0) return 1;
				pressured = true;
				return 0;
			},
			sendFirstFragment(message, binary = false, compress = false) {
				return beginFragments(this, message, binary, compress, behavior.maxBackpressure);
			},
			sendFragment,
			sendLastFragment,
			cork(fn) { fn(); return this; },
			// The same close rule as production, before anything is sent.
			end(code, reason) {
				const sent = applicationCloseReason(code, reason);
				const wasOpen = rawWs.readyState === NODE_WS_OPEN;
				if (serverEnd === null && wasOpen) {
					serverEnd = { code: code ?? 0, reason: sent === undefined ? Buffer.alloc(0) : Buffer.from(typeof sent === 'string' ? Buffer.from(sent) : sent) };
				}
				try {
					if (code === undefined) rawWs.close();
					else if (sent === undefined) rawWs.close(code);
					else rawWs.close(code, typeof sent === 'string' ? sent : Buffer.from(sent.buffer, sent.byteOffset, sent.byteLength));
				} catch { /* already gone */ }
				if (wasOpen) onEnded?.();
			},
			close() {
				try { rawWs.terminate(); } catch { /* already gone */ }
			}
		};
		return wrapper;
	}

	// - HTTP request/response doubles ----------------------------------------

	/** @param {import('node:http').IncomingMessage} nodeReq @param {string} pathname @param {string} query */
	function makeReqDouble(nodeReq, pathname, query) {
		const headers = nodeReq.headers;
		return {
			rawHeaders: nodeReq.rawHeaders,
			getHeader: (k) => {
				const v = headers[String(k).toLowerCase()];
				if (v === undefined) return '';
				return Array.isArray(v) ? v.join(', ') : v;
			},
			forEach: (fn) => {
				for (const k of Object.keys(headers)) {
					const v = headers[k];
					fn(k, Array.isArray(v) ? v.join(', ') : String(v));
				}
			},
			getQuery: () => query,
			getUrl: () => pathname,
			getMethod: () => String(nodeReq.method || 'GET').toLowerCase()
		};
	}

	/** @param {import('node:http').IncomingMessage} nodeReq @param {import('node:http').ServerResponse} nodeRes */
	function makeHttpResDouble(nodeReq, nodeRes) {
		let statusCode = 200;
		let statusText = 'OK';
		/** @type {Map<string, string | string[]>} */
		const pendingHeaders = new Map();
		let aborted = false;
		let ended = false;
		/**
		 * The staged headers are checked whole and set before the status is
		 * written, so a header node refuses throws with nothing committed - not
		 * the status, and for a 204 or 304 not the "no body" that writeHead
		 * decides first. `end()` drops a Trailer: this double never streams, and
		 * node refuses one on any other answer; the bodyless answer's callers
		 * pass none. The staged answer is dropped and
		 * the throw handed back to the caller, whose own failure path answers it
		 * the way the runtime's lanes do. A throw once the head is out is a peer
		 * that is gone, and is swallowed.
		 *
		 * @param {unknown} err
		 */
		const unstage = (err) => {
			if (nodeRes.headersSent) return;
			pendingHeaders.clear();
			statusCode = 200;
			statusText = 'OK';
			nodeRes.statusMessage = '';
			ended = false;
			throw err;
		};
		const res = {
			onAborted: (cb) => {
				nodeRes.on('close', () => {
					if (!ended) { aborted = true; try { cb(); } catch { /* observer */ } }
				});
			},
			cork: (fn) => { fn(); return res; },
			writeStatus: (s) => {
				const sp = String(s).indexOf(' ');
				const nextStatus = Number.parseInt(String(s), 10);
				assertWritableStatus(nextStatus);
				statusCode = nextStatus;
				statusText = sp === -1 ? '' : String(s).slice(sp + 1);
				return res;
			},
			writeHeader: (name, value) => {
				const key = String(name).toLowerCase();
				const existing = pendingHeaders.get(key);
				if (existing === undefined) pendingHeaders.set(key, String(value));
				else if (Array.isArray(existing)) existing.push(String(value));
				else pendingHeaders.set(key, [existing, String(value)]);
				return res;
			},
			getRemoteAddressAsText: () =>
				new TextEncoder().encode(peerAddress(nodeReq.socket?.remoteAddress)).buffer,
			end: (body) => {
				if (aborted || ended) return res;
				ended = true;
				try {
					// uWS derives the length from the body handed to end(), so a
					// facade that leaves it off answers chunked where the real
					// server answers with a length, and leaves a HEAD reply -
					// whose body node strips - with no size at all. An app
					// testing against this harness would be reading framing the
					// runtime does not produce. Only filled in when the caller
					// wrote none, and never on a status defined to carry no
					// body. There is no write() on this facade, so end() always
					// sees the whole body.
					if (
						!pendingHeaders.has('content-length') &&
						statusCode >= 200 && statusCode !== 204 && statusCode !== 304
					) {
						const bytes = body === undefined || body === null
							? 0
							: typeof body === 'string' ? Buffer.byteLength(body) : body.byteLength;
						pendingHeaders.set('content-length', String(bytes));
					}
					stageHeaders(nodeRes, [...pendingHeaders].filter(([k]) => k !== 'trailer'));
					nodeRes.writeHead(statusCode, statusText || undefined);
					if (body === undefined || body === null) nodeRes.end();
					// A string goes as bytes: node writes the header block together
					// with a string body in the body's encoding, which would encode a
					// header value stageHeaders spelled as UTF-8 bytes a second time.
					else if (typeof body === 'string') nodeRes.end(Buffer.from(body));
					else if (Buffer.isBuffer(body)) nodeRes.end(body);
					else nodeRes.end(Buffer.from(body));
				} catch (err) { unstage(err); }
				return res;
			},
			endWithoutBody: (reportedContentLength) => {
				if (aborted || ended) return res;
				ended = true;
				try {
					// uWS writes the REPORTED length here, and with none reported
					// it writes neither Content-Length nor Transfer-Encoding. The
					// callers report none only where no length may be said (a
					// 204, a 304 or HEAD that declared none), and node frames
					// none of those, so the wire matches.
					if (typeof reportedContentLength === 'number' && !pendingHeaders.has('content-length')) {
						pendingHeaders.set('content-length', String(reportedContentLength));
					}
					stageHeaders(nodeRes, [...pendingHeaders]);
					nodeRes.writeHead(statusCode, statusText || undefined);
					nodeRes.end();
				} catch (err) { unstage(err); }
				return res;
			},
			onData: (cb) => {
				/** @type {Buffer[]} */
				const chunks = [];
				nodeReq.on('data', (c) => { chunks.push(c); });
				nodeReq.on('end', () => {
					const all = chunks.length ? Buffer.concat(chunks) : Buffer.alloc(0);
					const ab = all.buffer.slice(all.byteOffset, all.byteOffset + all.byteLength);
					try { cb(ab, true); } catch { /* handler error path owns it */ }
				});
			}
		};
		return res;
	}

	/**
	 * @param {import('node:http').IncomingMessage} nodeReq
	 * @param {import('node:http').ServerResponse} nodeRes
	 */
	const serveHttp = (nodeReq, nodeRes) => {
		// As production: a request line the native tier does not read is refused
		// 400 before any route runs, and the connection ends with it.
		if (!acceptsRequestLine(nodeReq)) {
			sendRequestLine400(nodeRes);
			return;
		}
		if (missesHost(nodeReq)) {
			sendHost400(nodeReq, nodeRes);
			return;
		}
		const url = nodeReq.url || '/';
		const qi = url.indexOf('?');
		const pathname = qi === -1 ? url : url.slice(0, qi);
		const query = qi === -1 ? '' : url.slice(qi + 1);
		const method = String(nodeReq.method || 'GET').toUpperCase();
		let handler = routes.get(method + ' ' + pathname) ?? routes.get('ANY ' + pathname);
		if (!handler) {
			for (const w of wildcards) {
				if ((w.method === method || w.method === 'ANY') && pathname.startsWith(w.prefix)) {
					handler = w.handler;
					break;
				}
			}
		}
		if (!handler) {
			// A path no route serves keeps its connection, so ambiguous framing
			// has to end it here too.
			if (scanRawFraming(nodeReq.rawHeaders) !== null) {
				send400(nodeRes, true);
				return;
			}
			// The default route writes its HTML payload on HEAD as well.
			/** @type {any} */ (nodeRes)._hasBody = true;
			sendNotFoundT(makeHttpResDouble(nodeReq, nodeRes));
			return;
		}
		handler(makeHttpResDouble(nodeReq, nodeRes), makeReqDouble(nodeReq, pathname, query));
	};
	// As production: pipelined requests are served in their connection's
	// order, or the connection closes.
	const handleRequest = (req, res) => {
		countHttpRequest(http, req, res);
		servePipelined(req, res, serveHttp);
	};
	httpServer.on('request', handleRequest);
	answerExpectations(httpServer, handleRequest);

	// - The upgrade path ------------------------------------------------------

	/** @param {import('node:stream').Duplex} socket @param {number} status @param {string} text @param {Array<[string, string]>} headers */
	function writeRawRefusal(socket, status, text, headers) {
		const line = { 400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden', 404: 'Not Found', 426: 'Upgrade Required', 429: 'Too Many Requests', 500: 'Internal Server Error', 503: 'Service Unavailable', 504: 'Gateway Timeout' }[status] || 'Error';
		let head = `HTTP/1.1 ${status} ${line}\r\nConnection: close\r\n`;
		let hasType = false;
		for (const [name, value] of headers) {
			if (name.toLowerCase() === 'content-type') hasType = true;
			head += `${name}: ${value}\r\n`;
		}
		if (!hasType) head += 'Content-Type: text/plain\r\n';
		// As production: a refusal carries the server's Date too.
		head += 'Date: ' + new Date(wallEpoch()).toUTCString() + '\r\n'; // determinism-allow: formats the injected wall clock
		try {
			socket.write(head + `Content-Length: ${Buffer.byteLength(text)}\r\n\r\n` + text);
		} catch { /* peer already gone */ }
		socket.destroy();
	}

	/**
	 * The upgrade res double: usable across an admission hook's await (node
	 * parks the raw socket until we answer), refusals write a raw HTTP
	 * response, and `upgrade()` completes the handshake through the ws server.
	 */
	function makeUpgradeResDouble(nodeReq, socket, head, onSocketError) {
		let statusCode = 500;
		/** @type {Array<[string, string]>} headers written before end/upgrade */
		const pendingHeaders = [];
		let aborted = false;
		let settled = false;
		/** @type {(() => void) | null} */
		let abortedCb = null;
		const markAborted = () => {
			if (!settled && !aborted) { aborted = true; try { abortedCb?.(); } catch { /* observer */ } }
		};
		socket.on('close', markAborted);
		socket.on('end', markAborted);
		const res = {
			onAborted: (cb) => {
				abortedCb = cb;
				// Node parks upgrade sockets paused; resume so a peer FIN/RST
				// reaches the close/end listeners while async upgrade work runs.
				if (!settled && !aborted) socket.resume();
			},
			cork: (fn) => { fn(); return res; },
			writeStatus: (s) => { statusCode = Number.parseInt(String(s), 10) || 500; return res; },
			writeHeader: (name, value) => { pendingHeaders.push([String(name), String(value)]); return res; },
			getRemoteAddressAsText: () =>
				new TextEncoder().encode(peerAddress(nodeReq.socket?.remoteAddress)).buffer,
			end: (body) => {
				if (aborted || settled) return res;
				settled = true;
				writeRawRefusal(socket, statusCode, body == null ? '' : String(body), pendingHeaders);
				return res;
			},
			writeRefusal: (refusal) => {
				if (aborted || settled) return res;
				settled = true;
				writeUpgradeRefusal(socket, refusal);
				return res;
			},
			upgrade: (userData, _secKey, _secProtocol, _secExtensions, _context) => {
				if (aborted || settled) return;
				settled = true;
				// Headers written before the upgrade (the 101 + upgradeResponse
				// path) ride the handshake via the ws server's headers event.
				const extra = pendingHeaders.filter(([name]) => name.toLowerCase() !== 'content-type');
				if (extra.length > 0) upgradeExtraHeaders.set(nodeReq, extra);
				const ud = userData && typeof userData === 'object' ? userData : {};
				wss.handleUpgrade(nodeReq, socket, head, (rawWs) => {
					// ws owns the socket's error handling from here on.
					socket.removeListener('error', onSocketError);
					openNodeConnection(rawWs, ud);
				});
			}
		};
		return res;
	}

	function openNodeConnection(rawWs, userData) {
		// The error listener attaches before anything can close the socket - a
		// peer RST must never become an uncaught emitter throw. Oversize-frame
		// closes are the receiver cap doing its job, not an error to log.
		rawWs.on('error', (err) => {
			if (err?.code !== 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH') {
				console.error('[svelte-adapter-ws/runtime.testing] connection error:', err);
			}
		});
		let closed = false;
		let idleTimer = null;
		function finishClose(peerCode, peerReason) {
			if (closed) return;
			closed = true;
			// The close frames and the TCP end are still in flight.
			if (rawWs.readyState === 2) closingSockets.add(rawWs);
			const { code, reason } = wrapper._serverEnd() ?? normalizePeerClose(peerCode, peerReason);
			if (idleTimer !== null) { clearTimer(idleTimer); idleTimer = null; }
			const reasonBuf = reason || Buffer.alloc(0);
			const reasonAB = reasonBuf.buffer.slice(reasonBuf.byteOffset, reasonBuf.byteOffset + reasonBuf.byteLength);
			try {
				behavior.close?.(wrapper, code, reasonAB);
			} finally {
				// The handle outlives the socket only through its close
				// dispatch; from here every accessor throws the facade's
				// closed-socket message.
				wrapper._invalidate();
			}
		}

		const wrapper = wrapServerSocket(rawWs, userData, () => {
			finishClose(0, Buffer.alloc(0));
		});

		// Idle reaping: the `ws` transport has no built-in idle timeout, so a
		// timer plus ping/pong stands in, exactly as the production runtime
		// does. A live peer answers the half-interval ping and the deadline
		// never fires; a vanished peer is terminated at the timeout.
		const idleTimeoutS = typeof behavior.idleTimeout === 'number' ? behavior.idleTimeout : 120;
		const sendPings = behavior.sendPingsAutomatically !== false;
		let lastActivity = monotonicNow();
		if (idleTimeoutS > 0 && !closed) {
			const halfMs = (idleTimeoutS * 1000) / 2;
			const idleTick = () => {
				idleTimer = null;
				if (rawWs.readyState !== NODE_WS_OPEN) return;
				const idleFor = monotonicNow() - lastActivity;
				if (idleFor >= idleTimeoutS * 1000) {
					try { rawWs.terminate(); } catch { /* closing */ }
					return;
				}
				if (sendPings && idleFor >= halfMs) {
					try { rawWs.ping(); } catch { /* closing */ }
				}
				idleTimer = setTimer(idleTick, halfMs);
				if (typeof idleTimer?.unref === 'function') idleTimer.unref();
			};
			idleTimer = setTimer(idleTick, halfMs);
			if (typeof idleTimer?.unref === 'function') idleTimer.unref();
		}
		rawWs.on('pong', () => { lastActivity = monotonicNow(); });

		rawWs.on('message', (raw, isBinary) => {
			if (closed) return;
			endOpenTurns();
			lastActivity = monotonicNow();
			const buf = Buffer.isBuffer(raw)
				? raw
				: Array.isArray(raw) ? Buffer.concat(raw) : Buffer.from(raw);
			Promise.resolve(behavior.message?.(wrapper, buf, !!isBinary)).catch((err) => {
				containMessageWorkFailure(wrapper, err);
			});
		});

		rawWs.on('close', (peerCode, peerReason) => {
			closingSockets.delete(rawWs);
			finishClose(peerCode, peerReason);
		});
		onPeerClose(rawWs, finishClose);

		behavior.open?.(wrapper);
	}

	httpServer.on('upgrade', (nodeReq, socket, head) => {
		// Own the socket's error event for the whole admission window - until
		// the handshake completes nothing else is listening, and one RST from
		// an unauthenticated client must not take the process down.
		const onSocketError = () => socket.destroy();
		socket.on('error', onSocketError);
		const dispatch = () => {
			// As production: a handshake without a Host is refused as the
			// native tier refuses every Host-less request.
			if (missesHost(nodeReq)) {
				writeRawRefusal(socket, 400, 'Bad Request', []);
				return;
			}
			const url = nodeReq.url || '/';
			const qi = url.indexOf('?');
			const pathname = qi === -1 ? url : url.slice(0, qi);
			if (pathname !== wsPathN || wss === null) {
				writeRawRefusal(socket, 404, 'Not Found', []);
				return;
			}
			const query = qi === -1 ? '' : url.slice(qi + 1);
			const req = makeReqDouble(nodeReq, pathname, query);
			const res = makeUpgradeResDouble(nodeReq, socket, head, onSocketError);
			try {
				if (typeof behavior.upgrade === 'function') behavior.upgrade(res, req, {});
				else res.upgrade({}, '', '', '', {});
			} catch (err) {
				console.error('[svelte-adapter-ws/runtime.testing] upgrade dispatch threw:', err);
				res.end('Internal Server Error');
			}
		};
		// As production: a handshake waits its turn in the connection's line
		// and goes ahead once every HTTP answer before it is on the wire.
		endOpenTurns();
		const turn = upgradeTurn(nodeReq, socket);
		if (turn === null) {
			dispatch();
			return;
		}
		turn.then((ok) => {
			if (ok) dispatch();
			else socket.destroy();
		});
	});

	// - The app surface -------------------------------------------------------

	function route(method, path, handler) {
		// Every mirrored HTTP route answers the framing question first, as
		// production's request edge does in front of all of its lanes.
		const guarded = guardFramingMirror(handler);
		if (path.endsWith('/*')) wildcards.push({ method, prefix: path.slice(0, -1), handler: guarded });
		else routes.set(method + ' ' + path, guarded);
		return app;
	}

	const app = {
		ws(path, b) {
			wsPathN = path;
			behavior = b || {};
			wss = new WebSocketServer({
				noServer: true,
				maxPayload: typeof behavior.maxPayloadLength === 'number' ? behavior.maxPayloadLength : 1024 * 1024,
				...closeDrainOptions(WebSocket, behavior.closeDrainTimeoutMs),
				perMessageDeflate: false,
				// Echo the client's offered subprotocol, as the production
				// runtime does: a client that offered one hard-fails its
				// handshake when the echo is missing.
				handleProtocols: (protocols) => {
					const first = protocols.values().next().value;
					return first === undefined ? false : first;
				}
			});
			// Mirrors production: the server's own Date follows the app's headers.
			wss.on('headers', (headers, req) => {
				const extra = upgradeExtraHeaders.get(req);
				if (extra) for (const [name, value] of extra) headers.push(`${name}: ${value}`);
				headers.push('Date: ' + new Date(wallEpoch()).toUTCString()); // determinism-allow: formats the injected wall clock
			});
			return app;
		},
		get(path, handler) { return route('GET', path, handler); },
		head(path, handler) { return route('HEAD', path, handler); },
		post(path, handler) { return route('POST', path, handler); },
		options(path, handler) { return route('OPTIONS', path, handler); },
		any(path, handler) { return route('ANY', path, handler); },
		publish(topic, message, isBinary = false, _compress = false) {
			const set = topicSockets.get(topic);
			if (!set) return false;
			// Whether the topic had a live subscriber, as production reports it: a
			// send shed behind backpressure still reached one.
			let reached = false;
			for (const w of [...set]) {
				try { w.send(message, isBinary, false); reached = true; } catch { /* closed mid-walk */ }
			}
			return reached;
		},
		countedSubscriber(ws, topic) {
			return topicSockets.get(topic)?.has(ws) && ws._raw.readyState === NODE_WS_OPEN;
		},
		numSubscribers(topic) {
			const set = topicSockets.get(topic);
			if (!set) return 0;
			let n = 0;
			for (const w of set) if (w._raw.readyState === NODE_WS_OPEN) n++;
			return n;
		},
		listen(port, cb) {
			const onError = (error) => cb(null, error);
			httpServer.once('error', onError);
			httpServer.listen({ port, host }, () => {
				httpServer.off('error', onError);
				const address = httpServer.address();
				const boundPort = address && typeof address === 'object' ? address.port : port;
				cb({
					port: boundPort,
					closingCount() { return closingSockets.size; },
					close() {
						httpServer.closeIdleConnections?.();
						// ws already tracks every accepted socket until its TCP close.
						for (const raw of wss?.clients ?? []) { try { raw.terminate(); } catch { /* already gone */ } }
						closingSockets.clear();
						httpServer.close();
						httpServer.closeAllConnections?.();
					}
				});
			});
			return app;
		}
	};

	return app;
}

/**
 * `false` disables the liveness route, and `null` and `''` read the same
 * way, as the adapter reads them.
 * @param {unknown} value
 */
function probeMounted(value) {
	return value !== false && value !== null && value !== '';
}

/**
 * Refuse the mounts the adapter build refuses: a path no client can request
 * as spelled, or two mounts claiming the same requests.
 *
 * @param {unknown} wsPath
 * @param {unknown} adminPath
 * @param {unknown} healthCheckPath
 * @param {unknown} readinessCheckPath
 * @param {any} upgradeAdmission
 * @param {any} options
 * @param {string[]} warnings
 */
function assertTestServerMounts(wsPath, adminPath, healthCheckPath, readinessCheckPath, upgradeAdmission, options, warnings) {
	const wsOption = 'the createTestServer option wsPath';
	assertMountPath(wsOption, wsPath, TypeError);
	/** @type {Array<[string, string]>} */
	const exact = [];
	for (const [option, value] of [['healthCheckPath', healthCheckPath], ['readinessCheckPath', readinessCheckPath]]) {
		if (option === 'healthCheckPath' ? !probeMounted(value) : option === 'readinessCheckPath' && value === false) continue;
		assertMountPath('the createTestServer option ' + option, value, TypeError);
		exact.push(['the createTestServer option ' + option, /** @type {string} */ (value)]);
	}
	const room = upgradeAdmission?.waitingRoom;
	if (upgradeAdmission && (upgradeAdmission.maxConcurrent > 0 || upgradeAdmission.maxConnections > 0 || upgradeAdmission.perTickBudget > 0) && room !== false) {
		const cfg = room && typeof room === 'object' ? room : {};
		for (const [key, fallback] of [['path', '/__waiting-room'], ['admitCheckPath', '/__admit-check']]) {
			const option = 'the createTestServer option upgradeAdmission.waitingRoom.' + key;
			const value = cfg[key] ?? fallback;
			assertMountPath(option, value, TypeError);
			exact.push([option, value]);
		}
	}
	if (adminPath !== false) assertMountPath('the createTestServer option adminPath', adminPath, TypeError, { prefix: true });
	/** @type {Array<[string, string]>} */
	const prefixes = adminPath !== false ? [['the createTestServer option adminPath', /** @type {string} */ (adminPath)]] : [];
	assertDistinctMounts([[wsOption, /** @type {string} */ (wsPath)], ...exact], prefixes, TypeError);

	// A forwarded production path is checked against its own auth route,
	// probes and admin prefix. Only wsPath is mounted by this server.
	if (options.path != null || options.authPath != null) {
		const path = options.path ?? '/ws';
		const auth = options.authPath ?? '/__ws/auth';
		const pathOption = 'the createTestServer option path';
		const authOption = 'the createTestServer option authPath';
		try {
			assertMountPath(pathOption, path, TypeError);
			assertMountPath(authOption, auth, TypeError);
			assertDistinctMounts([[pathOption, path], [authOption, auth], ...exact], prefixes, TypeError);
		} catch (error) {
			warnings.push(error.message);
		}
	}
}

/**
 * The waiting-room page on an HTTP lane of the test server. The page carries
 * the renderer's headers, and one node refuses is thrown back by the response
 * double with nothing written; it is answered with the plain 500 the runtime
 * answers it with, rather than thrown out of the request listener.
 * @param {any} res the HTTP response double
 * @param {any} page
 * @param {string} [status]
 */
function sendWaitingRoomPageT(res, page, status) {
	try {
		sendWaitingRoomPage(res, page, status);
	} catch {
		res.cork(() => {
			res.writeStatus('500 Internal Server Error');
			res.writeHeader('content-type', 'text/plain');
			res.end('Internal Server Error');
		});
	}
}

/**
 * Create a lightweight test server backed by a real node:http + ws server.
 *
 * Starts on a random port and provides a Platform-compatible API for
 * publishing, sending, and asserting on WebSocket behavior.
 *
 * @param {import('./testing.js').TestServerOptions} [input]
 * @returns {Promise<import('./testing.js').TestServer>}
 */
export async function createTestServer(input = {}) {
	const { options, warnings, port, host, handler, primaryInit, init, egressTenantOf } = readTestServerOptions(input);
	const divergenceDiagnosticsT = createDivergenceDiagnosticStore();
	// A permissive test double for a restrictive production deployment creates a
	// false-green authorization test. Apply the same value guard as the adapter
	// and Vite surfaces before the option is normalized with `=== true`.
	assertWireSubscribeAuthorization(
		options,
		'authorizeWireSubscribe',
		'the createTestServer option authorizeWireSubscribe'
	);
	// Same judgment of the shared option values as the adapter build and the
	// dev plugin: a misspelled `protection` pin below would otherwise build
	// the machine UNPINNED, so a test written against a pinned 'siege' would
	// quietly run against 'auto' resolution - and a value the build refuses
	// on an option this harness does not honor must still refuse here, so a
	// test suite can never certify a config the production build rejects.
	assertSharedOptionValues(options, (key) => `the createTestServer option ${key}`);
	const { wsPath = '/ws', upgradeAdmission, messageAdmission: messageAdmissionOptions, protection, metrics, adminPath = '/__realtime', readinessCheckPath = '/readyz', healthCheckPath = '/healthz' } = options;
	assertTestServerMounts(wsPath, adminPath, healthCheckPath, readinessCheckPath, upgradeAdmission, options, warnings);
	// Read with `??`, not as a destructuring default. Every other surface folds
	// `null` into the default - assertProtectiveNumber returns early for it as an
	// absent value, and the adapter and Vite both use `??`. A destructuring
	// default replaces only `undefined`, so this surface alone reported `null`
	// from platform.maxPayloadLength and handed `null` to the receiver.
	const maxPayloadLength = options.maxPayloadLength ?? DEFAULT_MAX_PAYLOAD_LENGTH;
	// One constant drives BOTH the enforced ws receiver cap and the reported
	// platform.maxPayloadLength. The harness once enforced 64 KiB while
	// reporting 1 MiB - the exact report-versus-enforce split the production
	// and Vite surfaces were fixed for, certified by its own tests. Chunking
	// code sized off the report must survive against the real socket.
	// The receiver stores its limit as a signed 32-bit integer, so a value
	// above it (or a fractional one) is silently truncated by the native
	// layer while the reported number keeps the caller's figure - the same
	// report-versus-enforce split in the other direction. One guard, shared
	// with the production and Vite surfaces, so the bound cannot drift.
	assertProtectiveNumber(options, 'maxPayloadLength', 'the createTestServer option maxPayloadLength', {
		allowZero: false,
		ceiling: 0x7fffffff,
		zeroMeans:
			'the receiver reads a zero maximum payload as a refusal of all traffic, not as a ' +
			'disabled limit. Raise the limit instead.'
	});
	// Resolved from the caller exactly like maxPayloadLength above; the harness
	// once passed a bare literal to the socket, so `createTestServer({
	// idleTimeout })` was silently ignored and idle behaviour could only be
	// observed by waiting out the 120-second default. Zero stays legal - it
	// genuinely disables the idle reaper rather than inverting the option - so
	// the guard matches the production adapter's: refuse misshaped values only.
	const idleTimeout = options.idleTimeout ?? 120;
	assertProtectiveNumber(options, 'idleTimeout', 'the createTestServer option idleTimeout');
	// Mirrors websocket.maxTopicSeqEntries: the ceiling on this harness's
	// per-topic seq registry, defaulting to the same cardinality warn
	// threshold as production. Zero stays legal - it genuinely disables the
	// bound (the pre-existing unbounded behavior) rather than inverting it.
	const maxTopicSeqEntries = options.maxTopicSeqEntries ?? TOPIC_SEQS_WARN_THRESHOLD;
	assertProtectiveNumber(options, 'maxTopicSeqEntries', 'the createTestServer option maxTopicSeqEntries');

	// Lifecycle state, mirroring the production state machine
	// (runtime/handler/lifecycle.js) rather than a boolean: `starting` while the
	// socket is bound but the app's `init` has not committed, `ready` once it
	// has, `draining` from the start of the returned `close()`, `closed` once the
	// listen socket is gone. Readiness is 200 in exactly one of them and answers
	// 503 with the state's NAME in the other three - a two-valued flag reported
	// `draining` to an operator whose instance was still booting, which during a
	// rolling deploy reads as a stuck or reversed rollout.
	//
	// A test can drive it directly with `platform.__setDraining(true)` to assert
	// the route without tearing the server down.
	/** @type {'starting' | 'ready' | 'draining' | 'closed'} */
	let lifecycleT = 'starting';
	// Mirror production: block client-initiated subscribes to `__`-prefixed
	// system topics by default. A registered plugin namespace may reach its hook,
	// but landing still requires tracked membership. Tests that intentionally
	// exercise arbitrary system channels can opt in broadly with
	// `allowSystemTopicSubscribe: true`.
	const ALLOW_SYSTEM_TOPIC_SUBSCRIBE_T = options.allowSystemTopicSubscribe === true;
	// Mirror production: wire topics default to printable ASCII only.
	const ALLOW_NON_ASCII_TOPICS_T = options.allowNonAsciiTopics === true;
	// Mirror production wire-subscribe authorization. `let` so the platform
	// method `authorizeWireSubscribe()` can arm it at runtime, exactly like the
	// framework does in production. Seeded from the config option for the
	// static-config path.
	let SUBSCRIBE_AUTHZ_T = options.authorizeWireSubscribe === true || options.authorizeWireSubscribe === 'strict';
	let SUBSCRIBE_AUTHZ_STRICT_T = options.authorizeWireSubscribe === 'strict';
	// A plugin's side-effect hook does not count as the app taking over the topic
	// decision, matching production - otherwise exporting presence's subscribe
	// hook disarms the grant gate. See WS_HOOK_SIDE_EFFECT_ONLY.
	const hasUserSubscribeHookT = () =>
		isAuthorizationHook(handler.subscribe) || isAuthorizationHook(handler.subscribeBatch);

	// Same wiring shape as the production handler: a per-instance
	// admission state instantiated once, consulted at the top of the
	// upgrade hook (`tryAcquire` -> 503), and paced via `admit()` around
	// the actual `res.upgrade()` call. The pacing queue is finite even when
	// perTickBudget is the only enabled admission control.
	const admission = createUpgradeAdmission(upgradeAdmission);
	const { tryAcquireAddress, firstMessage } = admission;
	const connectionPermits = admission.maxConnections > 0 || tryAcquireAddress !== null ? new WeakMap() : null;
	// Both transports call open synchronously inside a successful upgrade.
	// Keep the request id and permit off application data until that call.
	let pendingUpgrade = null;
	const reportAttributionFailureT = createAttributionFailureReporter({ monotonicNow });
	const ADMISSION_PER_TICK_BUDGET = upgradeAdmission?.perTickBudget || 0;
	const messageAdmission = createMessageAdmission(messageAdmissionOptions);
	// Publish-egress ledger and ceilings, mirroring the production wiring: the
	// section rides `options.egress` (already judged by the shared guard
	// above), the tenant resolver is the handler module's `egressTenantOf`
	// export, and a defined non-function export refuses at create exactly as
	// production refuses at startup. Per server, so test servers stay
	// isolated. The live totals below are cumulative (this harness runs no
	// pressure sampler), exposed through the fabricated pressure snapshot.
	const egressLiveT = { deliveries: 0, bytes: 0, refusedTopic: 0, refusedTenant: 0 };
	/** @type {Map<string, number>} */
	const egressWarnAtT = new Map();
	/** Per-scope throttle for the eviction line, mirroring production's table. @type {Map<string, number>} */
	const egressEvictWarnAtT = new Map();
	const egressAccountT = createEgressAccount({
		options: normalizeEgressOptions(options.egress),
		tenantOf: egressTenantOf ?? null,
		clock: monotonicNow,
		onEvicted: (scope) => {
			mEgressEvictedT?.inc({ scope });
			// Same pairing as production: the counter is the measure, the
			// throttled line is what a reader gets without a scrape.
			const t = monotonicNow();
			if (t - (egressEvictWarnAtT.get(scope) || 0) < 60_000) return;
			egressEvictWarnAtT.set(scope, t);
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.egress',
				event: 'egress.window-evicted',
				severity: 'warn',
				dataClass: 'pseudonymous',
				message: 'The egress ledger dropped a usage window that was still counting, so that key is unmetered for the rest of it.',
				attributes: { scope, help: 'https://svti.me/egress' }
			});
		},
		onRefused: (scope, topic, dimension, limit) => {
			if (scope === 'tenant') egressLiveT.refusedTenant++;
			else egressLiveT.refusedTopic++;
			mEgressRefusedT?.inc({ scope });
			// One line per (scope, topic) per minute, the production throttle.
			const key = scope + '\0' + (topic === null ? '' : topic);
			const t = now();
			if (t - (egressWarnAtT.get(key) || 0) < 60_000) return;
			// FIFO-bounded like production's table: a refusal key per topic
			// would otherwise grow without limit under high cardinality.
			if (egressWarnAtT.size >= PUBLISH_WARN_DEDUP_MAX && !egressWarnAtT.has(key)) {
				const oldest = egressWarnAtT.keys().next().value;
				if (oldest !== undefined) egressWarnAtT.delete(oldest);
			}
			egressWarnAtT.set(key, t);
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.egress',
				event: 'egress.publish-refused',
				severity: 'warn',
				dataClass: 'pseudonymous',
				message: 'A publish crossed a configured egress ceiling and was refused.',
				attributes: {
					scope,
					dimension,
					limit,
					topic: topic === null ? null : privateValueMetadata(topic, 'topic'),
					help: 'https://svti.me/egress'
				}
			});
		},
		onResolverInvalid: (raw) => {
			emitOperationalEvent({
				source: 'svelte-adapter-ws',
				component: 'runtime.egress',
				event: 'egress.tenant-resolver-invalid',
				severity: 'error',
				dataClass: 'pseudonymous',
				message: 'The egress tenant resolver returned an unusable id; publishes are charged unattributed.',
				attributes: { valueType: raw === null ? 'null' : typeof raw, help: 'https://svti.me/egress' }
			});
		}
	});
	/**
	 * The one charge point for this harness's fan-out mirrors: live totals plus
	 * the ceiling account, the same law production's chargePublishEgress
	 * applies (this harness keeps no runaway-publisher stats).
	 * @param {string | null} topic
	 * @param {string | null} tenantId
	 * @param {number} messages
	 * @param {number} deliveries
	 * @param {number} wireBytes
	 */
	const chargeEgressT = (topic, tenantId, messages, deliveries, wireBytes) => {
		egressLiveT.deliveries += deliveries;
		egressLiveT.bytes += wireBytes;
		if (egressAccountT.enabled) egressAccountT.charge(topic, tenantId, messages, deliveries, wireBytes);
	};
	/** Resolve the tenant a server-side publish is charged to, or null. */
	const egressTenantForT = (topic) =>
		egressAccountT.tenantEnabled ? egressAccountT.resolveTenant(topic) : null;
	/**
	 * Wire bytes for `recipients` copies of one envelope, measured exactly
	 * only while a BYTES ceiling is armed - the same cost rule the production
	 * surface applies, so the harness cannot report a unit production would
	 * not. See `envelopeWireBytes`.
	 *
	 * @param {string} envelope
	 * @param {number} recipients
	 * @returns {number}
	 */
	const chargeableBytes = (envelope, recipients) =>
		envelopeWireBytes(envelope, recipients, egressAccountT.bytesEnabled);
	/**
	 * The whole-batch egress decision, mirroring the production helper of the
	 * same shape: every topic admits its own share, every tenant admits ONCE
	 * against the pooled weight of the topics it owns here, and one refusal
	 * refuses the whole batch. `sharedRecipients` is the count every entry
	 * shares on the all-see-all path; null reads each topic's own count.
	 *
	 * @param {Array<{ topic: string }>} messages
	 * @param {number | null} sharedRecipients
	 * @returns {boolean}
	 */
	const admitBatchEgressT = (messages, sharedRecipients) => {
		/** @type {Map<string, number>} */
		const perTopic = new Map();
		for (let i = 0; i < messages.length; i++) {
			perTopic.set(messages[i].topic, (perTopic.get(messages[i].topic) || 0) + 1);
		}
		/** @type {Map<string, { m: number, d: number, topic: string }> | null} */
		const perTenant = egressAccountT.tenantEnabled ? new Map() : null;
		for (const [t, c] of perTopic) {
			const recipients = sharedRecipients === null ? app.numSubscribers(t) : sharedRecipients;
			const deliveries = c * recipients;
			if (!egressAccountT.admitTopic(t, c, deliveries)) return false;
			if (perTenant === null) continue;
			const ten = egressTenantForT(t);
			if (ten === null) continue;
			const agg = perTenant.get(ten);
			if (agg === undefined) perTenant.set(ten, { m: c, d: deliveries, topic: t });
			else { agg.m += c; agg.d += deliveries; }
		}
		if (perTenant !== null) {
			for (const [ten, agg] of perTenant) {
				if (!egressAccountT.admitTenant(ten, agg.topic, agg.m, agg.d)) return false;
			}
		}
		return true;
	};
	const rejectApplicationMessageT = (ws, rejection) => {
		mMessageAdmissionRejectedT?.inc({ reason: rejection.reason, scope: rejection.scope });
		sendControlT(ws, messageOverloadedFrame(rejection));
	};
	const runIngressApplicationWorkT = (ws, context) =>
		dispatchIngressFrame(ws, ws.getUserData(), context.data, context.platform, sendControlT);
	const runGameApplicationWorkT = (ws, context) => {
		const grantTopic = ws.getUserData()[WS_PUBLISH_GRANT];
		return relayClientGame(ws, context.platform, true, grantTopic, context.msg, sendControlT);
	};

	// Content-negotiated rejection for over-capacity upgrades. Mirrors the
	// production handler exactly: resolved once (or null when off); null keeps
	// today's bare 503. On by default whenever the gate can reject.
	const WAITING_ROOM = resolveWaitingRoom(upgradeAdmission);

	// Admission counters, mirroring the production handler at the upgrade
	// branches this harness mirrors (same names, same reasons). Queue gauges are
	// event-driven here; the other sampled gauges and per-IP/origin reasons are
	// production-only because the harness runs no pressure sampler or limiters.
	// Every instrument is created through the MIRROR, not the supplied
	// registry directly - the same thing the production handler does. Supports
	// both upfront `createTestServer({ metrics })` and runtime attachment via
	// `platform.setMetrics(registry)` (including replaying pre-attach counters).
	const metricMirrorT = createMetricMirror();
	let activeMetricsT = null;
	let builtInMetricsT = null;
	const preAttachUpgradeAdmittedT = createPreAttachCounter();
	const preAttachUpgradeRejectedT = createPreAttachCounter();
	const preAttachUpgradeDeferredRejectedT = createPreAttachCounter();
	const preAttachMessageAdmissionRejectedT = createPreAttachCounter();
	const preAttachEgressRefusedT = createPreAttachCounter();
	const preAttachEgressEvictedT = createPreAttachCounter();

	let mUpgradeAdmittedT = metrics == null ? preAttachUpgradeAdmittedT : undefined;
	let mUpgradeRejectedT = metrics == null ? preAttachUpgradeRejectedT : undefined;
	let mUpgradeDeferredRejectedT = metrics == null ? preAttachUpgradeDeferredRejectedT : undefined;
	let mMessageAdmissionRejectedT = metrics == null ? preAttachMessageAdmissionRejectedT : undefined;
	let mEgressRefusedT = metrics == null ? preAttachEgressRefusedT : undefined;
	let mEgressEvictedT = metrics == null ? preAttachEgressEvictedT : undefined;
	let gConnectionHeadroomT;
	let gUpgradeDeferredDepthT;
	let gUpgradeDeferredOldestAgeT;

	function bindMetricsT(registry) {
		const prevActive = activeMetricsT;
		let attachAdmissionMetrics;
		let METRICS_T = null;
		const prev = {
			mUpgradeAdmittedT,
			mUpgradeRejectedT,
			mUpgradeDeferredRejectedT,
			mMessageAdmissionRejectedT,
			mEgressRefusedT,
			mEgressEvictedT,
			gConnectionHeadroomT,
			gUpgradeDeferredDepthT,
			gUpgradeDeferredOldestAgeT
		};
		const mirrorTx = beginMetricRegistration(registry, metricMirrorT);
		try {
			METRICS_T = mirrorRegistry(registry, false, metricMirrorT);
			if (METRICS_T == null) {
				mirrorTx.rollback();
				return;
			}
			withAdapterMetricsRegistration(registry, () => {
				mUpgradeAdmittedT = containMetricInstrument(METRICS_T?.counter('upgrade_admitted_total', 'WebSocket upgrades accepted'));
				attachAdmissionMetrics = registerAdmissionMetrics(METRICS_T, admission);
				mUpgradeRejectedT = containMetricInstrument(METRICS_T?.counter('upgrade_rejected_total', 'WebSocket upgrades rejected before open', ['reason']));
				mUpgradeDeferredRejectedT = containMetricInstrument(METRICS_T?.counter(
					'upgrade_deferred_rejected_total',
					'Upgrade callbacks shed because the bounded deferral queue was full'
				));
				mMessageAdmissionRejectedT = containMetricInstrument(METRICS_T?.counter(
					'ws_message_admission_rejected_total',
					'Application WebSocket messages shed by established-message admission',
					['reason', 'scope']
				));
				mEgressRefusedT = containMetricInstrument(METRICS_T?.counter(
					'egress_refused_total',
					'Publishes refused by a configured egress ceiling; nothing was delivered or relayed for them',
					['scope']
				));
				mEgressEvictedT = containMetricInstrument(METRICS_T?.counter(
					'egress_window_evicted_total',
					'Live usage windows evicted at the ledger cap; each one stops enforcing its ceiling for the rest of its window',
					['scope']
				));
				gConnectionHeadroomT = admission.maxConnections > 0
					? containMetricInstrument(METRICS_T?.gauge(
						'ws_connection_headroom',
						'Remaining reserved-or-live WebSocket connection permits'
					))
					: undefined;
				gUpgradeDeferredDepthT = containMetricInstrument(METRICS_T?.gauge(
					'upgrade_deferred_depth', 'Upgrade callbacks waiting in the bounded pacing queue'
				));
				gUpgradeDeferredOldestAgeT = containMetricInstrument(METRICS_T?.gauge(
					'upgrade_deferred_oldest_age_seconds',
					'Age of the oldest callback in the bounded upgrade pacing queue'
				));
			});
		} catch (err) {
			mUpgradeAdmittedT = prev.mUpgradeAdmittedT;
			mUpgradeRejectedT = prev.mUpgradeRejectedT;
			mUpgradeDeferredRejectedT = prev.mUpgradeDeferredRejectedT;
			mMessageAdmissionRejectedT = prev.mMessageAdmissionRejectedT;
			mEgressRefusedT = prev.mEgressRefusedT;
			mEgressEvictedT = prev.mEgressEvictedT;
			gConnectionHeadroomT = prev.gConnectionHeadroomT;
			gUpgradeDeferredDepthT = prev.gUpgradeDeferredDepthT;
			gUpgradeDeferredOldestAgeT = prev.gUpgradeDeferredOldestAgeT;
			mirrorTx.rollback();
			throw err;
		}
		mirrorTx.commit();
		preAttachUpgradeAdmittedT.flush(mUpgradeAdmittedT);
		preAttachUpgradeRejectedT.flush(mUpgradeRejectedT);
		preAttachUpgradeDeferredRejectedT.flush(mUpgradeDeferredRejectedT);
		preAttachMessageAdmissionRejectedT.flush(mMessageAdmissionRejectedT);
		preAttachEgressRefusedT.flush(mEgressRefusedT);
		preAttachEgressEvictedT.flush(mEgressEvictedT);
		const replacingBuiltIn = prevActive != null && isBuiltInMetricsRegistry(prevActive) && prevActive !== registry;
		if (replacingBuiltIn) {
			replayBuiltInAdapterMetrics(prevActive, METRICS_T, registry);
		}
		attachAdmissionMetrics(replacingBuiltIn);
		gConnectionHeadroomT?.set(admission.connectionHeadroom);
		if (gUpgradeDeferredDepthT !== undefined || gUpgradeDeferredOldestAgeT !== undefined) {
			admission.setDeferredObserver((depth, oldestAgeMs) => {
				gUpgradeDeferredDepthT?.set(depth);
				gUpgradeDeferredOldestAgeT?.set(oldestAgeMs / 1000);
			});
		}
		activeMetricsT = registry;
	}

	function ensureBuiltInMetricsT() {
		if (activeMetricsT != null) return activeMetricsT;
		assertMetricsReady(metricMirrorT);
		if (lifecycleT === 'closed') {
			return builtInMetricsT ?? (builtInMetricsT = createMetricRegistry({ builtIn: true }));
		}
		const reg = createMetricRegistry({ builtIn: true });
		builtInMetricsT = reg;
		bindMetricsT(reg);
		return activeMetricsT ?? reg;
	}

	// Graduated protection posture, mirroring the production handler. Absent or
	// `'normal'` leaves the posture inert so the reject path, pressure reason,
	// and poll response stay byte-identical to a server that never sets it.
	// `'auto'` resolves from pressure; `'elevated'`/`'siege'` pin the level.
	const PROTECTION_T = protection || 'normal';
	const activePostureT = (PROTECTION_T === 'normal' || PROTECTION_T === 'auto')
		? (PROTECTION_T === 'auto'
			? createPosture({
				admission,
				getThresholds: () => ({ memoryHeapUsedRatio: 0.85, sampleIntervalMs: 1000 })
			})
			: null)
		: createPosture({
			admission,
			getThresholds: () => ({ memoryHeapUsedRatio: 0.85, sampleIntervalMs: 1000 }),
			pin: PROTECTION_T
		});
	// Test-only override: `platform.__setProtection(level)` moves the live level
	// on a running server (the mutation path; `get protection()` stays
	// read-only). Takes precedence over the posture's own level so a test can
	// drive a transition under an already-open connection. `null` clears it.
	/** @type {'normal' | 'elevated' | 'siege' | null} */
	let forcedLevelT = null;
	const postureLevelT = () => {
		if (forcedLevelT !== null) return forcedLevelT;
		return activePostureT !== null ? activePostureT.level : 'normal';
	};

	/** @param {unknown} ref @returns {ref is number | string} */
	function hasRefT(ref) { return typeof ref === 'number' || typeof ref === 'string'; }
	/** @param {any} ws @param {string} topic @param {string} [wireTopic] @param {true} [authorizationOnly] @returns {Promise<string | null>} */
	async function runSubscribeHookT(ws, topic, wireTopic = topic, authorizationOnly) {
		if (!handler.subscribe) return null;
		try {
			const ctx = { platform: ws.getUserData()[WS_PLATFORM], wireTopic, authorizationOnly };
			const result = await (hookRuns.storage === null || authorizationOnly
				? handler.subscribe(ws, topic, ctx)
				: followHook(ws, [topic], [wireTopic], () => handler.subscribe(ws, topic, ctx)));
			if (result === false) return 'FORBIDDEN';
			if (typeof result === 'string') return result;
			return null;
		} catch (err) {
			reportSubscribeHookError(err);
			return 'INTERNAL_ERROR';
		}
	}
	/** @param {any} ws @param {string[]} topics @param {string[]} [wireTopics] @param {true} [authorizationOnly] @returns {Promise<Record<string, string> | null>} */
	async function runSubscribeBatchHookT(ws, topics, wireTopics, authorizationOnly) {
		if (!handler.subscribeBatch) return null;
		let result;
		try {
			const ctx = { platform: ws.getUserData()[WS_PLATFORM], wireTopics, authorizationOnly };
			result = await (hookRuns.storage === null || authorizationOnly
				? handler.subscribeBatch(ws, topics, ctx)
				: followHook(ws, topics, wireTopics ?? topics, () => handler.subscribeBatch(ws, topics, ctx)));
		} catch (err) {
			reportSubscribeBatchHookError(err);
			/** @type {Record<string, string>} */
			const failed = Object.create(null);
			for (let i = 0; i < topics.length; i++) failed[topics[i]] = 'INTERNAL_ERROR';
			return failed;
		}
		// Null-prototype for the same reason as production: an empty `{}` reads back
		// every Object.prototype member name as truthy, so a topic named `toString`
		// or `constructor` would be DENIED here while production allows it, and a
		// `__proto__` key would reach the inherited setter and store nothing.
		/** @type {Record<string, string>} */
		const denials = Object.create(null);
		if (!result || typeof result !== 'object') return denials;
		// Reading the hook RESULT can throw - a getter, a Proxy, a lazy row -
		// and this sits between the pending-subscribe begin and settle. An escape
		// would leak the pending entry forever, so every later unsubscribe on that
		// topic would falsely report cancelling an in-flight grant and the map would
		// grow unbounded. Fail closed on the whole batch instead.
		try {
			for (const [topic, val] of Object.entries(result)) {
				if (val === false) denials[topic] = 'FORBIDDEN';
				else if (typeof val === 'string') denials[topic] = val;
			}
		} catch (err) {
			reportSubscribeBatchResultError(err);
			/** @type {Record<string, string>} */
			const broken = Object.create(null);
			for (let i = 0; i < topics.length; i++) broken[topics[i]] = 'INTERNAL_ERROR';
			return broken;
		}
		return denials;
	}
	/** @param {any} ws @param {string} topic @param {'wire' | 'wire-batch' | 'platform' | 'check' | 'observer'} [lane] @returns {Promise<string | null>} */
	async function runUserSubscribeGateT(ws, topic, lane = 'wire') {
		let hookTopic = topic;
		if (hasMatchingPrefixSubscribeGate(topic)) {
			const allowNonAscii = lane === 'platform' || lane === 'check' ? true : ALLOW_NON_ASCII_TOPICS_T;
			const prefixResult = await runPrefixSubscribeGate(ws, topic, lane, reportSubscribeHookError, allowNonAscii);
			if (prefixResult.denial !== null) return prefixResult.denial;
			if (isSubscriptionSettled(ws)) return 'FORBIDDEN';
			hookTopic = prefixResult.topic;
		}
		const authorizationOnly = lane === 'observer' ? true : undefined;
		const batchDenials = await runSubscribeBatchHookT(ws, [hookTopic], hookTopic === topic ? undefined : [topic], authorizationOnly);
		if (batchDenials !== null) {
			return batchDenials[hookTopic] ?? null;
		}
		return await runSubscribeHookT(ws, hookTopic, topic, authorizationOnly);
	}
	/** @param {any} ws @param {string} topic @param {number | string | null} ref */
	function sendSubscribedT(ws, topic, ref) {
		if (ref === null) return;
		// Mirror the production handler: carry the topic's current generation
		// on the ack, read from the per-connection platform's topicEpoch so a
		// test that overrides it (modeling a per-topic store authority) is
		// exercised. Single worker returns the one process-generation value.
		// A throw in the topicEpoch delegate falls back to PROCESS_EPOCH and
		// still sends the ack; it is not a closed-socket abort.
		let epoch = processEpoch();
		try {
			const p = ws.getUserData()[WS_PLATFORM];
			if (p && typeof p.topicEpoch === 'function') epoch = p.topicEpoch(topic);
		} catch { epoch = processEpoch(); }
		const payload = JSON.stringify({ type: 'subscribed', topic, ref, epoch });
		sendControlT(ws, payload);
	}
	/** @param {any} ws @param {string} topic @param {number | string | null} ref @param {string} reason */
	function sendDeniedT(ws, topic, ref, reason) {
		if (ref === null) return;
		const payload = JSON.stringify({ type: 'subscribe-denied', topic: typeof topic === 'string' ? topic : '', ref, reason });
		sendControlT(ws, payload);
	}

	warnUnknownTestServerOptions(options, handler, warnings);

	// The simulator injects an in-memory app plus its helper bundle via the
	// internal __app / __uws options so the same dispatch runs over the virtual
	// clock. The default path constructs a real node:http + ws server shaped to
	// the same app contract, so createTestServer serves real sockets a test can
	// dial.
	const http = { inflightRequests: 0 };
	const app = options.__app || createNodeApp(host, http);

	// Port lookup and listen-socket close ride the same seam, so an injected
	// app answers both from its own listen token. The default reads the PASSED
	// token rather than a captured app: a second server in the same process
	// would otherwise report the first one's port.
	const uWS = options.__uws || {
		/** @param {any} socket */
		us_socket_local_port: (socket) => socket.port,
		/** @param {any} socket */
		us_listen_socket_close: (socket) => { socket.close(); }
	};

	// Register the client-relay (`game` lane) binary twin (ingress kind `game:1`),
	// matching production. Idempotent + per-server so it survives a test that
	// clears the global ingress registry (_resetIngressRegistry).
	registerGameIngress();
	registerCursorMoveIngress();

	// Sim-only relay observer. The multi-worker simulator injects this to capture
	// each originating publish (its already-built envelope + stamped seq) for the
	// cross-worker relay model, exactly where production's handler.js hands the
	// envelope to batchRelay. Null on every normal createTestServer path, so the
	// default dispatch pays nothing.
	const onPublishT = typeof options.__onPublish === 'function' ? options.__onPublish : null;

	/** @type {Set<any>} live server-side socket handles */
	const wsConnections = new Set();
	const failedOpenConnections = new WeakSet();
	const gameFanoutSockets = new Set();
	// Client sockets registered via track(): close() terminates and JOINS
	// them before the listen socket goes away, so no client-side dial or
	// close handshake outlives this server into the next test's listen.
	const trackedClients = new Set();

	/** @type {Map<string, number>} */
	const topicSeqs = new Map();
	// The production seq-bound twin over this harness's one registry
	// (topicSeqs doubles as the maxSeenSeq twin in a single process). Same
	// protection rule: never evict under a live subscriber or an open resume
	// buffer; a probe that throws protects rather than authorizes.
	const seqBoundT = createSeqBound({
		seqMap: topicSeqs,
		seenMap: topicSeqs,
		capacity: maxTopicSeqEntries,
		floorCap: maxTopicSeqEntries === 0 ? 0 : Math.max(1024, Math.floor(maxTopicSeqEntries / 4)),
		isProtected(topic) {
			try {
				if (resumeBuffersT.size > 0 && resumeBuffersT.has(topic)) return true;
				return app.numSubscribers(topic) > 0;
			} catch {
				return true;
			}
		},
		onOverCap() {}
	});

	/** @type {Array<(value: any) => void>} */
	let connectionWaiters = [];

	/** @type {Array<{ resolve: (value: any) => void, timer: ReturnType<typeof setTimeout> }>} */
	let messageWaiters = [];

	const closeHookRegisteredT = !!handler.close;
	let sendToAsyncWarnedT = false;
	// Mirrors prod's `closedWsAborts`. createTestServer serves real sockets,
	// so a closed-WS race (subscribe gate awaits something, client
	// closes during the await, post-await ws.subscribe throws) is
	// exercisable here exactly like in production. Hardening below
	// catches the facade's closed-socket throw, bumps this counter, and returns the
	// platform's success-shaped no-op sentinel.
	let closedWsAbortsT = 0;
	const deliveryAuthorization = createDeliveryAuthorization({
		maxPendingBytes: options.maxBackpressure,
		closeOnOverflow: options.closeOnBackpressureLimit === true,
		onIdle: flushCoalescedForT
	});
	function bumpInT(ws, message) {
		if (!closeHookRegisteredT) return;
		let stats;
		try { stats = ws.getUserData()[WS_STATS]; } catch { return; }
		if (!stats) return;
		stats.messagesIn++;
		stats.bytesIn += typeof message === 'string' ? message.length : message.byteLength;
	}
	function bumpOutT(ws, payload) {
		if (!closeHookRegisteredT) return;
		let stats;
		try { stats = ws.getUserData()[WS_STATS]; } catch { return; }
		if (!stats) return;
		stats.messagesOut++;
		stats.bytesOut += payload.length;
	}

	const coalescedContinuationsT = new WeakSet();

	/** Report a dropped entry with private identifier fields and bounded application error text. */
	function reportCoalescedFailureT(userData, msg, key, err) {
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
	 * Drain one connection's pending sendCoalesced values, as production's
	 * flushCoalescedFor does: through the outbound chokepoint, stopping on
	 * backpressure, and with a value JSON cannot carry thrown to the caller
	 * that set it or, flushed later from a drain, dropped and reported.
	 * @param {any} ws
	 * @param {object} [callerEntry]
	 * @param {any} [callerKey]
	 */
	function flushCoalescedForT(ws, callerEntry, callerKey) {
		let userData;
		try { userData = ws.getUserData(); }
		catch { closedWsAbortsT++; return; }
		const pending = userData[WS_COALESCED];
		if (!pending) return;
		// Any flush ends the wait, an empty one too (see production).
		pending.awaitingDrain = false;
		if (pending.size === 0) return;
		let callerError = null;
		let pressured = false;
		let yielded;
		// One scope for every value this flush sends, as production.
		const fanout = deliveryAuthorization.begin();
		try {
			/** @param {any} msg @param {any} key */
			const send = (msg, key) => {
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
						const err = supersededCoalesced(pending, key, msg, current);
						if (err !== null) reportCoalescedFailureT(userData, current, key, err);
					}
					return 1;
				}
				if (payload === undefined) {
					const err = isNativeError(failure) ? failure : new TypeError('sendCoalesced data has no JSON form');
					if (msg === callerEntry) callerError = err;
					else reportCoalescedFailureT(userData, msg, key, err);
					return 1;
				}
				const result = sendOutboundT(ws, payload, true, 'replaceable');
				if (result !== 1) pressured = true;
				return result;
			};
			// As production: a queue of one right after the caller's set holds
			// only the caller's entry.
			yielded = callerKey !== undefined && pending.size === 1
				? drainCoalescedEntry(pending, callerKey, callerEntry, send)
				: drainCoalesced(pending, send);
			// As production. A chaos drop answers 0 with nothing buffered, so no
			// drain event would follow: under a chaos scenario every call flushes.
			if (pressured && chaos.scenario === null) pending.awaitingDrain = true;
		} finally {
			deliveryAuthorization.finish(fanout);
		}
		if (yielded && !coalescedContinuationsT.has(pending)) {
			coalescedContinuationsT.add(pending);
			setTimer(() => {
				coalescedContinuationsT.delete(pending);
				if (!wsConnections.has(ws)) { pending.clear(); return; }
				try { flushCoalescedForT(ws); } catch { pending.clear(); }
			}, 0);
		}
		if (callerError !== null) throw callerError;
	}

	// Chaos / fault-injection harness. Inactive by default - all platform
	// methods take their fast path. Tests opt in via platform.__chaos({...})
	// to drop or delay outbound frames; sendOutboundT is the single
	// chokepoint every server-to-client frame in this harness flows through.
	const chaos = createChaosState();

	function sendDeliveryT(ws, payload, kind, cache, receipt) {
		if (kind === 'control') return deliveryAuthorization.control(ws, payload, false, receipt, typeof payload !== 'string');
		if (kind === 'replaceable') return deliveryAuthorization.sendReplaceable(ws, payload);
		return deliveryAuthorization.send(ws, payload, false, false, null, cache, receipt);
	}

	/**
	 * Single outbound chokepoint. Consults the chaos state, then either
	 * drops the frame, defers it via setTimeout, or sends it immediately.
	 * Returns the same number ws.send returns on the immediate path
	 * (0 BACKPRESSURE, 1 SUCCESS, 2 DROPPED). Returns 0 on drop and
	 * 1 on slow-drain (the dispatch is queued; tests assert via timing).
	 *
	 * @param {any} ws
	 * @param {string} payload
	 * @param {boolean} [countStats] - false for topic broadcasts
	 */
	function sendOutboundT(ws, payload, countStats = true, kind = 'message', cache = null, receipt = null) {
		if (chaos.shouldDropOutbound()) {
			if (receipt === null) return 0;
			receipt.onDrop?.();
			return 2;
		}
		const delay = chaos.getDelayMs();
		if (delay > 0) {
			setTimer(() => {
				let result;
				try { result = sendDeliveryT(ws, payload, kind, cache, receipt); }
				catch { closedWsAbortsT++; return; }
				if (result === 2 && receipt?.status !== 2) receipt?.onDrop?.();
				else if (countStats && result !== 2) bumpOutT(ws, payload);
			}, delay);
			return 1;
		}
		let result;
		try { result = sendDeliveryT(ws, payload, kind, cache, receipt); }
		catch { closedWsAbortsT++; return 2; }
		if (countStats && result !== 2) bumpOutT(ws, payload);
		return result;
	}

	/**
	 * Send a control frame against this connection's egress budget, mirroring
	 * handler/control-egress.js.
	 *
	 * The control channel amplifies - a client names a topic in a few bytes and
	 * is answered with a whole frame - so it is bounded per connection and a
	 * connection over the bound is cut with the same 4429 production uses. The
	 * ceiling and the code come from the shared module rather than being spelled
	 * again here, because two spellings of one ceiling is how these surfaces
	 * drift.
	 *
	 * Only frames the server sends BECAUSE the client asked reach this: acks,
	 * denials, protocol errors, the open and capability frames. Application
	 * publishes and sends go through `sendOutboundT` directly and are never
	 * charged here, exactly as in production.
	 *
	 * @param {any} ws
	 * @param {string} payload
	 */
	function sendControlT(ws, payload, receipt = null) {
		let ud;
		try { ud = ws.getUserData(); }
		catch { return sendOutboundT(ws, payload, true, 'control', null, receipt); }
		let budget = ud[WS_CONTROL_BUDGET];
		if (budget === null) return 2;
		if (budget === undefined) {
			budget = createByteBudget(MAX_CONTROL_EGRESS_BYTES, CONTROL_EGRESS_WINDOW_MS, monotonicNow);
			ud[WS_CONTROL_BUDGET] = budget;
		}
		if (!budget(controlFrameBytes(payload))) {
			ud[WS_CONTROL_BUDGET] = null;
			try { ws.end(CONTROL_FLOOD_CLOSE_CODE, 'control frame budget exhausted'); }
			catch { closedWsAbortsT++; }
			return 2;
		}
		return sendOutboundT(ws, payload, true, 'control', null, receipt);
	}

	/**
	 * Binary-frame variant of sendOutboundT (isBinary=true). Routes through the
	 * same chaos chokepoint so drop/slow-drain scenarios apply to `0x03` frames.
	 * @param {any} ws
	 * @param {Uint8Array} frame
	 * @param {boolean} [countStats] - false for topic broadcasts
	 */
	function sendOutboundBinaryT(ws, frame, topic, countStats = true, receipt = null) {
		if (chaos.shouldDropOutbound()) {
			receipt?.onDrop?.();
			return 0;
		}
		const delay = chaos.getDelayMs();
		if (delay > 0) {
			setTimer(() => {
				const binary = !receipt?.useGameEnvelope?.();
				const payload = binary ? frame : receipt.gameEnvelope;
				let result;
				try { result = deliveryAuthorization.send(ws, payload, binary, false, binary ? topic : null, null, binary ? receipt : null); }
				catch { closedWsAbortsT++; return; }
				if (result === 2 && receipt?.status !== 2) receipt?.onDrop?.();
				else if (countStats && result !== 2) bumpOutT(ws, payload);
			}, delay);
			return 1;
		}
		let result;
		try { result = deliveryAuthorization.send(ws, frame, true, false, topic, null, receipt); }
		catch { closedWsAbortsT++; return 2; }
		if (result === 2 && receipt?.status !== 2) receipt?.onDrop?.();
		else if (countStats && result !== 2) bumpOutT(ws, frame);
		return result;
	}

	// Topic fan-out is excluded from per-connection close counters, as in
	// production. Keep the typed send paths and their fault-injection behavior.
	function sendWireFanoutT(ws, value, binary, topic, cache = null) {
		return binary ? sendOutboundBinaryT(ws, value, topic, false) : sendOutboundT(ws, value, false, 'message', cache);
	}

	// Binary wire (0x03) capability accounting + topic-id assignment, mirroring
	// production handler.js so the cap-gated binary publish path is exercised
	// by createTestServer-based suites. Shared primitives live in ./src/runtime/wire.js.
	const capCountsT = createCapCounts(KNOWN_CAPABILITIES);
	const poisonedCapCounts = new Map();
	const hasPoisonedWireCapT = (capability) => poisonedCapCounts.has(capability);

	// Per-server wire-codec registry (capability -> codec), the in-process mirror of
	// production handler/codec-registry.js. The codec-aware relay re-encode
	// (relayPublishWire) re-derives a codec here from the capability a relay frame
	// carried. Local to this server so test servers stay isolated.
	const byCapabilityT = new Map();

	/**
	 * Per-connection topic-id resolution + lazy `wire-id` announce. Binary
	 * frames and the announce flow through sendOutboundT so chaos scenarios
	 * apply to them too. Mirrors handler.js: returns -1 when the announce was
	 * dropped by backpressure (send result 2) - the client never learns the
	 * mapping, so callers send the JSON envelope for the current frame and
	 * poison the capability. A result of 0 (enqueued, or a chaos drop) is NOT
	 * a drop here; only 2 signals failure.
	 * @param {any} ws
	 * @param {any} ud
	 * @param {string} topic
	 * @returns {number} the topic id, or -1 when the announce was dropped
	 */
	function ensureWireIdT(ws, ud, topic) {
		const { id, isNew } = allocWireId(ud, WS_TOPIC_IDS, topic);
		if (isNew) {
			// The announce is a control frame the client's subscribe or first
			// binary publish bought, so it is charged to the connection's control
			// budget like every other one - and a connection the budget cut is a
			// dropped announce too (sendControlT answers 2 for both).
			const result = sendControlT(ws, wireIdAnnounce(topic, id), gameAnnouncementReceipt(ud, topic, id));
			if (result === 2) {
				retireWireId(ud, WS_TOPIC_IDS, topic, id);
				return -1;
			}
		}
		return id;
	}

	/**
	 * Per-connection wire-codec state resolution, mirroring handler.js so the
	 * stateful binary path (e.g. the cursor short-id dictionary) is exercised by
	 * createTestServer-based suites. Returns null for a stateless codec, on
	 * attach failure, or for a poisoned capability (see poisonWireStateT).
	 * @param {any} ws
	 * @param {any} ud
	 * @param {{ capability: string, state?: { onAttach: (ws: any) => any, onDetach?: (ws: any, state: any) => void } }} wire
	 * @returns {any}
	 */
	function ensureWireStateT(ws, ud, wire) {
		if (!wire.state || ud[WS_WIRE_STATE] === null) return null;
		let m = ud[WS_WIRE_STATE];
		if (!m) { m = new Map(); ud[WS_WIRE_STATE] = m; }
		let entry = m.get(wire.capability);
		if (entry === undefined) {
			let state = null;
			try { state = wire.state.onAttach(ws); } catch { state = null; }
			if (ud[WS_WIRE_STATE] !== m || m.get(wire.capability)?.poisoned === true) return null;
			entry = { state, detach: wire.state.onDetach };
			m.set(wire.capability, entry);
		}
		return entry.state;
	}

	/**
	 * True when this connection's wire for a capability was degraded to JSON
	 * by poisonWireStateT. Mirrors handler.js.
	 * @param {any} ud
	 * @param {string} capability
	 * @returns {boolean}
	 */
	function wireStatePoisonedT(ud, capability) {
		const m = ud[WS_WIRE_STATE];
		if (!m) return false;
		const entry = m.get(capability);
		return entry !== undefined && entry.poisoned === true;
	}

	/**
	 * Permanently degrade this connection's wire for one capability to JSON
	 * (until reconnect), mirroring handler.js. A stateful codec mutates its
	 * per-connection encoder state DURING encode, so a frame dropped by
	 * backpressure (send result 2) leaves the client decoder desynced with no
	 * in-band resync - JSON is the recovery tier because the shared envelope
	 * carries full keys and absolute values. Disposes the codec's state via
	 * its onDetach exactly once (the sentinel carries no detach, so the
	 * close-time sweep skips it), then installs a poisoned entry so
	 * ensureWireStateT returns null and every publish/send path routes the
	 * capability to the JSON envelope.
	 * @param {any} ws
	 * @param {any} ud
	 * @param {string} capability
	 */
	function poisonWireStateT(ws, ud, capability) {
		let m = ud[WS_WIRE_STATE];
		if (m === null) return;
		if (!m) {
			m = new Map();
			ud[WS_WIRE_STATE] = m;
		}
		const entry = m.get(capability);
		if (entry !== undefined && entry.poisoned === true) return;
		const detach = entry && typeof entry.detach === 'function' ? entry.detach : null;
		const prevState = entry ? entry.state : undefined;
		// Commit the poisoned sentinel and increment before running onDetach so a
		// synchronous ws.close() or re-entrant poison inside onDetach decrements
		// cleanly without double-detaching or leaking poisonedCapCounts.
		m.set(capability, { state: null, detach: undefined, poisoned: true });
		poisonedCapCounts.set(capability, (poisonedCapCounts.get(capability) || 0) + 1);
		if (detach !== null) {
			try { detach(ws, prevState); } catch {}
		}
	}

	/**
	 * Dispose every per-connection wire-codec state on close. Mirrors the
	 * `capCounts.adjust(..., null)` release: a codec that holds resources (or just
	 * wants its dictionary freed promptly) gets its `onDetach(ws, state)` called
	 * exactly once. Safe to call when no stateful codec ever ran.
	 * @param {import('uWebSockets.js').WebSocket<any>} ws
	 * @param {any} ud - ws.getUserData()
	 */
	function detachWireStatesT(ws, ud) {
		const m = ud[WS_WIRE_STATE];
		ud[WS_WIRE_STATE] = null;
		if (!m) return;
		for (const [capability, entry] of m) {
			if (entry && entry.poisoned === true) {
				const n = (poisonedCapCounts.get(capability) || 0) - 1;
				if (n > 0) poisonedCapCounts.set(capability, n);
				else poisonedCapCounts.delete(capability);
			}
			if (entry && typeof entry.detach === 'function') {
				try { entry.detach(ws, entry.state); } catch {}
			}
		}
		m.clear();
	}

	// Per-server shared-fan-out topic registry (mirror of handler/state.js
	// sharedTopics): a topic enters on its first shared publish.
	const sharedTopicsT = new Map();
	const sharedTopicPrefixesT = [];
	const relayEncoding = createRelayWireEncoding(wsConnections, wireStatePoisonedT);
	const jsonSubscribersT = (topic) => app.numSubscribers(topic + '\0json');
	const emptyTopicT = (topic) => app.numSubscribers(topic) === 0;
	// A closing socket keeps its subscriptions until close dispatch. Do not
	// attach an encoder or try to announce an id on that socket. A failed
	// announcement would force subsequent binary publishes to prepare JSON.
	const openWireConnections = {
		*[Symbol.iterator]() {
			for (const ws of wsConnections) {
				// A simulated transport may have no Node socket.
				const raw = ws._raw;
				if (!raw || raw.readyState === NODE_WS_OPEN) yield ws;
			}
		}
	};
	const wireReadersT = {
		prepare: prepareSharedTopicT, empty: emptyTopicT, json: jsonSubscribersT,
		walkNeedsJson: createWireWalkJsonCheck({
			connections: wsConnections, members: () => openWireConnections, capCounts: capCountsT, sharedTopics: sharedTopicsT,
			jsonRefs: (topic) => sharedWireIds.jsonRefs(topic), hasPoisoned: hasPoisonedWireCapT, isPoisoned: wireStatePoisonedT
		})
	};
	const reportSharedTopicsFullT = createSharedTopicsFullReporter({ monotonicNow });
	// Per-server wire-id table (NOT the module singleton), so two test servers in one
	// process never co-mingle shared ids or refcounts. Production uses one table per
	// worker (one server per worker), which the module default models.
	const sharedWireIds = createSharedWireIdTable();

	// Both the simulator and the WebSocket server publish to the socket's
	// actual topics. The application subscription registry omits direct joins.
	function canShareBatchT(entries, allSameTopic) {
		const first = entries[0].topic;
		const topics = allSameTopic ? null : new Set();
		if (topics) for (const entry of entries) topics.add(entry.topic);
		for (const ws of wsConnections) {
			if (isClosePending(ws) || (ws._raw && ws._raw.readyState !== NODE_WS_OPEN)) continue;
			const member = ws.isSubscribed(first);
			if (topics) {
				for (const topic of topics) {
					if (ws.isSubscribed(topic) !== member) return false;
				}
			}
			if (member && !ws.getUserData()[WS_CAPS]?.has('batch')) return false;
		}
		return true;
	}

	function deliverBatchT(events, allSameTopic) {
		const envelopeFor = batchEnvelopeFor(events, allSameTopic, () => deliveryAuthorization.cache());
		// Native publication carries the routing topic through the simulator.
		// Serialization may have changed the audience since admission.
		if (!deliveryAuthorization.armed && chaos.scenario === null && !(allSameTopic && capCountsT.has(BATCH_HOIST_CAP))) {
			if (!canShareBatchT(events, allSameTopic)) {
				for (const entry of events) publishJsonFanoutT(entry.topic, entry.env);
				return;
			}
			for (const frame of envelopeFor(null).frames) app.publish(events[0].topic, frame, false, false);
			return;
		}
		for (const ws of wsConnections) {
			if (isClosePending(ws) || (ws._raw && ws._raw.readyState !== NODE_WS_OPEN)) continue;
			const delivery = envelopeFor(ws.getUserData()[WS_CAPS], ws._topics);
			if (!delivery) continue;
			const { frames, caches } = delivery;
			for (let i = 0; i < frames.length; i++) {
				sendOutboundT(ws, frames[i], false, 'message', caches[i]);
			}
		}
	}

	// Cohort membership for shared binary fan-out (mirror of handler/cohort.js). The
	// in-memory app models `topic\0bin` / `topic\0json` as distinct exact-string
	// topics, and models no backpressure, so the announce always lands (no demote).
	function cohortTopicsT(topic) {
		return { bin: topic + '\0bin', json: topic + '\0json' };
	}
	function createSharedTopicEntryT(topic, capability) {
		return { capability, ...cohortTopicsT(topic) };
	}
	function promoteSharedTopicT(topic, capability) {
		const entry = createSharedTopicEntryT(topic, capability);
		sharedTopicsT.set(topic, entry);
		for (const ws of openWireConnections) {
			let ud;
			try { ud = ws.getUserData(); } catch { continue; }
			const subs = ud[WS_SUBSCRIPTIONS];
			if (!subs || !subs.has(topic)) continue;
			joinCohortT(ws, ud, topic, entry);
		}
		return entry;
	}

	function prepareSharedTopicT(topic, capability, mayPromote = true) {
		const entry = sharedTopicsT.get(topic);
		if (entry !== undefined || sharedTopicsT.size >= MAX_SHARED_TOPICS || !mayPromote) return entry;
		if (app.numSubscribers(topic) === 0 || !sharedTopicAvailable(sharedTopicsT, topic, app, sharedWireIds.cohortRefs)) return undefined;
		return promoteSharedTopicT(topic, capability);
	}

	function resolveSharedTopicOnSubscribeT(topic) {
		let entry = sharedTopicsT.get(topic);
		if (entry !== undefined) return entry;
		if (sharedTopicPrefixesT.length === 0) return undefined;
		const capability = matchSharedTopicPrefix(sharedTopicPrefixesT, topic);
		if (capability === null) return undefined;
		// Only pre-promote when this socket is the sole subscriber so no earlier
		// un-cohorted subscriber (subscribed before registerWireCodec or while
		// saturated) can be stranded outside the cohorts.
		if (app.numSubscribers(topic) !== 1) return undefined;
		if (!sharedTopicAvailable(sharedTopicsT, topic, app, sharedWireIds.cohortRefs)) return undefined;
		entry = createSharedTopicEntryT(topic, capability);
		sharedTopicsT.set(topic, entry);
		return entry;
	}
	const jsonCohortMembersT = new WeakMap();
	function joinJsonCohortRefT(ud, topic) {
		let set = jsonCohortMembersT.get(ud);
		if (!set) { set = new Set(); jsonCohortMembersT.set(ud, set); }
		if (set.has(topic)) return;
		set.add(topic);
		sharedWireIds.acquireJson(topic);
	}
	function leaveJsonCohortRefT(ud, topic) {
		const set = jsonCohortMembersT.get(ud);
		if (set && set.delete(topic)) sharedWireIds.releaseJson(topic);
	}
	function pruneSharedTopicT(topic) {
		if (sharedWireIds.cohortRefs(topic) === 0 && app.numSubscribers(topic) === 0) {
			sharedTopicsT.delete(topic);
		}
	}
	function releaseSharedJsonCohortsT(ud) {
		const set = jsonCohortMembersT.get(ud);
		if (!set) return;
		for (const topic of set) {
			sharedWireIds.releaseJson(topic);
			pruneSharedTopicT(topic);
		}
		set.clear();
		jsonCohortMembersT.delete(ud);
	}
	function planAnnouncedEvictionsT(announced, cohorts, newEntries, excludeTopics) {
		const topics = [];
		const ids = [];
		if (!announced) return { topics, ids };
		let excess = announced.size + newEntries - MAX_ANNOUNCED_WIRE_IDS;
		if (excess <= 0) return { topics, ids };
		for (const [oldTopic, oldId] of announced) {
			if (excess <= 0) break;
			if (cohorts && cohorts.has(oldTopic)) continue;
			if (excludeTopics && excludeTopics.has(oldTopic)) continue;
			topics.push(oldTopic);
			ids.push(oldId);
			excess--;
		}
		return { topics, ids };
	}
	function commitBinaryCohortT(ws, ud, topic, id, names) {
		let announced = ud[WS_ANNOUNCED_SHARED_IDS];
		if (!announced) { announced = new Map(); ud[WS_ANNOUNCED_SHARED_IDS] = announced; }
		announced.delete(topic);
		announced.set(topic, id);
		let cohorts = ud[WS_SHARED_COHORTS];
		if (!cohorts) { cohorts = new Set(); ud[WS_SHARED_COHORTS] = cohorts; }
		cohorts.add(topic);
		leaveJsonCohortRefT(ud, topic);
		try { ws.unsubscribe(names.json); } catch { closedWsAbortsT++; }
		try { subscribeToCohort(ws, names.bin); } catch { closedWsAbortsT++; }
	}
	function joinCohortT(ws, ud, topic, entryOrCap) {
		if (isClosePending(ws)) return;
		const subs = ud[WS_SUBSCRIPTIONS];
		if (subs && isSettledSubscriptionRegistry(subs)) return;
		const caps = ud[WS_CAPS];
		const isEntry = typeof entryOrCap === 'object' && entryOrCap !== null;
		const capability = isEntry ? entryOrCap.capability : entryOrCap;
		const names = isEntry ? entryOrCap : cohortTopicsT(topic);
		const { bin, json } = names;
		if (caps && caps.has(capability) && !wireStatePoisonedT(ud, capability)) {
			const held = ud[WS_SHARED_COHORTS];
			if (held && held.has(topic)) {
				const announced = ud[WS_ANNOUNCED_SHARED_IDS];
				if (announced && announced.has(topic)) {
					const curId = announced.get(topic);
					announced.delete(topic);
					announced.set(topic, curId);
				}
				return;
			}
			const id = sharedWireIds.acquire(topic);
			const announced = ud[WS_ANNOUNCED_SHARED_IDS];
			if (announced !== undefined && announced.get(topic) === id) {
				commitBinaryCohortT(ws, ud, topic, id, names);
				return;
			}
			const staleId = announced !== undefined ? announced.get(topic) : undefined;
			const evict = planAnnouncedEvictionsT(announced, held, staleId === undefined ? 1 : 0, new Set([topic]));
			const wantsBatch = caps.has(WIRE_ID_BATCH_CAP);
			let retireIds = null;
			if (wantsBatch) {
				if (staleId !== undefined) (retireIds ??= []).push(staleId);
				if (evict.ids.length > 0) {
					if (retireIds === null) retireIds = evict.ids;
					else for (let i = 0; i < evict.ids.length; i++) retireIds.push(evict.ids[i]);
				}
			}
			const frame = wantsBatch && retireIds !== null && retireIds.length > 0
				? wireIdBatchFrame([[topic, id]], retireIds)
				: wireIdAnnounce(topic, id);
			if (sendControlT(ws, frame) === 2) {
				sharedWireIds.release(topic);
				if (ud[WS_CONTROL_BUDGET] !== null && !isClosePending(ws) && !(subs && isSettledSubscriptionRegistry(subs))) {
					try { if (subscribeToCohort(ws, json)) joinJsonCohortRefT(ud, topic); } catch { closedWsAbortsT++; }
				}
				pruneSharedTopicT(topic);
				return;
			}
			if (announced !== undefined) {
				for (let i = 0; i < evict.topics.length; i++) announced.delete(evict.topics[i]);
			}
			commitBinaryCohortT(ws, ud, topic, id, names);
		} else {
			const held = ud[WS_SHARED_COHORTS];
			if (held && held.delete(topic)) {
				const retiredId = sharedWireIds.release(topic);
				try { ws.unsubscribe(bin); } catch { closedWsAbortsT++; }
				if (retiredId !== undefined) {
					const announced = ud[WS_ANNOUNCED_SHARED_IDS];
					if (announced && announced.get(topic) === retiredId) announced.delete(topic);
					if (!isClosePending(ws) && caps && caps.has(WIRE_ID_BATCH_CAP)) {
						sendControlT(ws, wireIdRetireFrame([retiredId]));
					}
				}
				if (isClosePending(ws) || (subs && isSettledSubscriptionRegistry(subs))) {
					pruneSharedTopicT(topic);
					return;
				}
			}
			try { if (subscribeToCohort(ws, json)) joinJsonCohortRefT(ud, topic); } catch { closedWsAbortsT++; }
		}
	}
	function joinCohortsBatchT(ws, ud, items) {
		if (items.length === 0 || isClosePending(ws)) return;
		const subs = ud[WS_SUBSCRIPTIONS];
		if (subs && isSettledSubscriptionRegistry(subs)) return;
		const caps = ud[WS_CAPS];
		if (!caps || !caps.has(WIRE_ID_BATCH_CAP)) {
			for (let i = 0; i < items.length; i++) {
				joinCohortT(ws, ud, items[i].topic, items[i].entry);
			}
			return;
		}
		const seen = new Set();
		const pending = [];
		const announced = ud[WS_ANNOUNCED_SHARED_IDS];
		const held = ud[WS_SHARED_COHORTS];
		const releasePending = (fromIndex) => {
			for (let j = fromIndex; j < pending.length; j++) {
				sharedWireIds.release(pending[j].topic);
				pruneSharedTopicT(pending[j].topic);
			}
		};
		for (let i = 0; i < items.length; i++) {
			if (isClosePending(ws) || (subs && isSettledSubscriptionRegistry(subs))) {
				releasePending(0);
				return;
			}
			const { topic, entry } = items[i];
			if (seen.has(topic)) continue;
			seen.add(topic);
			if (!caps.has(entry.capability) || wireStatePoisonedT(ud, entry.capability) || (held && held.has(topic))) {
				joinCohortT(ws, ud, topic, entry);
				if (isClosePending(ws) || (subs && isSettledSubscriptionRegistry(subs))) {
					releasePending(0);
					return;
				}
				continue;
			}
			const liveId = sharedWireIds.get(topic);
			if (liveId !== undefined && announced !== undefined && announced.get(topic) === liveId) {
				const id = sharedWireIds.acquire(topic);
				commitBinaryCohortT(ws, ud, topic, id, entry);
				continue;
			}
			const id = sharedWireIds.acquire(topic);
			const staleId = announced !== undefined ? announced.get(topic) : undefined;
			pending.push({ topic, id, entry, staleId });
		}
		if (pending.length === 0) return;
		const pendingTopics = new Set(pending.map((p) => p.topic));
		for (let start = 0; start < pending.length; start += WIRE_ID_BATCH_CHUNK_SIZE) {
			if (isClosePending(ws) || (subs && isSettledSubscriptionRegistry(subs))) {
				releasePending(start);
				return;
			}
			const end = Math.min(start + WIRE_ID_BATCH_CHUNK_SIZE, pending.length);
			const count = end - start;
			const pairs = new Array(count);
			const retireIds = [];
			let newTopics = 0;
			for (let i = 0; i < count; i++) {
				const item = pending[start + i];
				pairs[i] = [item.topic, item.id];
				if (item.staleId !== undefined) retireIds.push(item.staleId);
				else newTopics++;
			}
			const currentAnnounced = ud[WS_ANNOUNCED_SHARED_IDS];
			const evict = planAnnouncedEvictionsT(currentAnnounced, ud[WS_SHARED_COHORTS], newTopics, pendingTopics);
			for (let i = 0; i < evict.ids.length; i++) retireIds.push(evict.ids[i]);
			const frame = (pairs.length === 1 && retireIds.length === 0)
				? wireIdAnnounce(pairs[0][0], pairs[0][1])
				: wireIdBatchFrame(pairs, retireIds.length > 0 ? retireIds : null);
			const res = sendControlT(ws, frame);
			if (res !== 2) {
				if (currentAnnounced !== undefined) {
					for (let i = 0; i < evict.topics.length; i++) currentAnnounced.delete(evict.topics[i]);
				}
				for (let i = start; i < end; i++) {
					const item = pending[i];
					commitBinaryCohortT(ws, ud, item.topic, item.id, item.entry);
				}
			} else {
				const gone = ud[WS_CONTROL_BUDGET] === null || isClosePending(ws) || Boolean(subs && isSettledSubscriptionRegistry(subs));
				for (let i = start; i < end; i++) {
					const item = pending[i];
					sharedWireIds.release(item.topic);
					if (!gone) {
						try { if (subscribeToCohort(ws, item.entry.json)) joinJsonCohortRefT(ud, item.topic); } catch { closedWsAbortsT++; }
					}
					pruneSharedTopicT(item.topic);
				}
				if (gone) {
					for (let i = end; i < pending.length; i++) {
						sharedWireIds.release(pending[i].topic);
						pruneSharedTopicT(pending[i].topic);
					}
					return;
				}
			}
		}
	}
	function leaveCohortT(ws, ud, topic, entry, deferRetire = false) {
		const { bin, json } = entry ?? cohortTopicsT(topic);
		try { ws.unsubscribe(bin); } catch { closedWsAbortsT++; }
		try { ws.unsubscribe(json); } catch { closedWsAbortsT++; }
		let retiredId;
		const cohorts = ud[WS_SHARED_COHORTS];
		if (cohorts && cohorts.delete(topic)) retiredId = sharedWireIds.release(topic);
		leaveJsonCohortRefT(ud, topic);
		pruneSharedTopicT(topic);
		if (retiredId !== undefined) {
			const announced = ud[WS_ANNOUNCED_SHARED_IDS];
			if (announced && announced.get(topic) === retiredId) announced.delete(topic);
			const subs = ud[WS_SUBSCRIPTIONS];
			if (!deferRetire && !isClosePending(ws) && !(subs && isSettledSubscriptionRegistry(subs)) && ud[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
				sendControlT(ws, wireIdRetireFrame([retiredId]));
			}
		}
		return retiredId;
	}

	// Per-test-server LRU cache of scoped topic helpers (module-global would bind
	// helpers to the wrong publish across concurrent test servers).
	/** @type {((name: string) => ReturnType<typeof createScopedTopic>) | null} */
	let _topicHelperCache = null;
	// --- Resume-cutover live-frame barrier (harness twin of handler/resume-buffer.js) ---
	// The test server is single-process and configures no compressor, so buffered
	// frames flush uncompressed. See src/runtime/handler/resume-buffer.js for the
	// design; this mirror runs over the createTestEnv-local topicSeqs + sendOutboundT.
	const resumeBuffersT = new Map();
	const MAX_RESUME_BUFFERED_FRAMES_T = 4096;
	function publishJsonFanoutT(topic, frame, useWireSender = false, excludeWs = null) {
		const targets = useWireSender ? openWireConnections : wsConnections;
		if (excludeWs === null && chaos.scenario === null) {
			return deliveryAuthorization.publish(app, targets, topic, frame, false, false);
		}
		const cache = deliveryAuthorization.cache();
		let delivered = false;
		for (const ws of targets) {
			if (ws === excludeWs || isClosePending(ws)) continue;
			try {
				if (!ws.isSubscribed(topic)) continue;
			} catch { continue; }
			if (useWireSender) sendWireFanoutT(ws, frame, false, topic, cache);
			else sendOutboundT(ws, frame, false, 'message', cache);
			delivered = true;
		}
		return delivered;
	}

	function captureResumeFrameT(topic, seq, env, excludeWs = null) {
		const set = resumeBuffersT.get(topic);
		if (set === undefined) return;
		for (const b of set) {
			if (excludeWs !== null && b.ws === excludeWs) continue;
			if (b.frames.length >= MAX_RESUME_BUFFERED_FRAMES_T) { b.overflow = true; continue; }
			b.frames.push({ seq, env });
		}
	}
	function beginResumeCaptureT(topics, ws) {
		const entries = [];
		for (const topic of topics) {
			const buffer = { ws, frames: [], overflow: false };
			let set = resumeBuffersT.get(topic);
			if (set === undefined) { set = new Set(); resumeBuffersT.set(topic, set); }
			set.add(buffer);
			// Fallback floor: topicSeqs is this single-process harness twin of production maxSeenSeq (equivalent with no cross-worker relay).
			const before = topicSeqs.get(topic);
			entries.push({ topic, buffer, before: typeof before === 'number' ? before : 0 });
		}
		return { ws, entries };
	}
	function unregisterResumeT(entry) {
		const set = resumeBuffersT.get(entry.topic);
		if (set === undefined) return;
		set.delete(entry.buffer);
		if (set.size === 0) resumeBuffersT.delete(entry.topic);
	}
	function discardResumeCaptureT(handle) {
		for (const entry of handle.entries) unregisterResumeT(entry);
	}
	function flushResumeTopicT(handle, topic, coveredSeq) {
		const operation = deliveryAuthorization.begin();
		try {
			const entry = handle.entries.find((e) => e.topic === topic);
			if (entry === undefined) return;
			const ws = handle.ws;
			const egress = createResumeEgress(topic,
				(payload, receipt) => sendOutboundT(ws, payload, true, 'control', null, receipt) !== 2,
				() => { try { deliveryAuthorization.endForRecovery(ws, 'Resume incomplete'); } catch { closedWsAbortsT++; } },
				deliveryAuthorization.armed
			);
			let needsSignal = entry.buffer.overflow;
			if (needsSignal) egress.signal();
			const floor = typeof coveredSeq === 'number' ? coveredSeq : entry.before;
			for (const f of entry.buffer.frames) {
				if (f.seq !== null && f.seq !== undefined && f.seq <= floor) continue;
				if (!egress.frame((receipt) => sendOutboundT(ws, f.env, true, 'message', null, receipt) !== 2)) {
					needsSignal = true;
					break;
				}
			}
			if (needsSignal && !egress.signal()) egress.recover();
			unregisterResumeT(entry);
			// Drop the entry from the handle too, so a repeat flush for this topic is a
			// no-op and the batch final-sweep discard only touches un-flushed topics.
			const ei = handle.entries.indexOf(entry);
			if (ei !== -1) handle.entries.splice(ei, 1);
		} finally {
			deliveryAuthorization.finish(operation);
		}
	}
	function coveredSeqForT(covered, topic) {
		if (covered == null) return undefined;
		if (typeof covered === 'number') return covered;
		if (typeof covered === 'object') {
			// Guarded for the same reason as production's coveredSeqFor: this reads
			// the app's `resume` hook result between beginPendingSubscribe and
			// settlePendingSubscribe on the batch path, so a throwing getter would
			// abort the loop and leak a pending entry for every remaining topic.
			try {
				const v = covered[topic];
				return typeof v === 'number' ? v : undefined;
			} catch (err) {
				reportResumeHookReadError(privateValueMetadata(topic, 'topic'), err);
				return undefined;
			}
		}
		return undefined;
	}

	/** @type {string | null} */
	let processIdT = typeof options.__processId === 'string' ? options.__processId : null;
	function isGameSubscriber(ws, topic) {
		return ws._raw.readyState === NODE_WS_OPEN && ws.isSubscribed(topic);
	}

	function captureGamePublish(senderWs, topic, event, data, id, reuseRecipients = true) {
		const prefix = '{"topic":' + esc(topic) + ',"event":' + esc(event) + ',"data":';
		const prepared = prepareGamePublish(prefix, event, data, id, false);
		const sparse = gameFanoutSockets.size <= (wsConnections.size >> 1);
		let recipients = !sparse && reuseRecipients ? [] : null;
		for (const ws of sparse ? gameFanoutSockets : wsConnections) {
			if (ws === senderWs) continue;
			const ud = ws.getUserData();
			if (!isGameSubscriber(ws, topic)) continue;
			if (ud[WS_CAPS]?.has(GAME_FANOUT_CAP) && !wireStatePoisonedT(ud, GAME_FANOUT_CAP) && !gameRoomUsesJson(ud, topic)) {
				prepared.payload = encodeGameCompact(event, data, id);
				recipients = null;
				break;
			}
			recipients?.push({ ws, ud });
		}
		return { ...prepared, recipients };
	}

	function publishGameToRoom(senderWs, topic, event, data, id, prepared) {
		const operation = deliveryAuthorization.begin();
		try {
			// Stamp the per-room seq (the session-home sequencer) and fan the
			// game envelope out to the topic's local subscribers EXCLUDING the
			// sender (echo suppression), echoing the sender's client id. Routes
			// through sendOutboundT so chaos scenarios apply, matching the
			// production per-subscriber walk (uncompressed 60 Hz input path).
			// Egress: the sender's frozen attribution is the tenant (never the
			// topic resolver), and a refusal stamps and delivers nothing - as
			// production.
			let recipients = app.numSubscribers(topic);
			if (app.countedSubscriber(senderWs, topic)) recipients--;
			let egressTenant = null;
			if (egressAccountT.enabled) {
				if (egressAccountT.tenantEnabled) {
					let att = null;
					try { att = senderWs.getUserData()[WS_ATTRIBUTION] ?? null; } catch { att = null; }
					egressTenant = att !== null && typeof att.tenantId === 'string' ? att.tenantId : null;
				}
				if (!egressAccountT.admit(topic, egressTenant, 1, recipients)) return { seq: null, delivered: 0 };
			}
			const captured = prepared ?? captureGamePublish(senderWs, topic, event, data, id);
			const epoch = captured.epoch ?? readPublishEpoch(platform, topic, topicEpochValue);
			const seq = stampSeq(undefined, topicSeqs, topic);
			const env = finishGameEnvelope(captured.body, seq, captured.idTail, epoch);
			chargeEgressT(topic, egressTenant, 1, recipients, chargeableBytes(env, recipients));
			// Compact fan-out (PROTOCOL.md 6.7): mirror of the production
			// publishGame - a game.fanout:1 subscriber receives the value-codec
			// 0x03 frame (encoded once, framed per connection by its wire-id),
			// everyone else the JSON envelope; the sender is excluded either way.
			if (resumeBuffersT.size > 0) captureResumeFrameT(topic, seq, env, senderWs);
			const wantBinary = capCountsT.has(GAME_FANOUT_CAP);
			const seqOnWire = seq == null ? 0 : seq;
			/** @type {Uint8Array | null} */
			const sharedPayload = captured.payload;
			/** @type {Map<number, Uint8Array> | null} */
			const sharedFrameById = sharedPayload === null ? null : new Map();
			const cache = deliveryAuthorization.cache();
			let delivered = 0;
			if (captured.recipients !== null) {
				for (const { ws, ud } of captured.recipients) {
					if (!wsConnections.has(ws) || !isGameSubscriber(ws, topic)) continue;
					if (sendOutboundT(ws, env, true, 'message', cache) !== 2) delivered++;
				}
				return { seq, delivered };
			}
			for (const ws of wsConnections) {
				if (ws === senderWs || !isGameSubscriber(ws, topic)) continue;
				let ud;
				try { ud = ws.getUserData(); } catch { continue; }
				const caps = ud[WS_CAPS];
				const compact = wantBinary && caps && caps.has(GAME_FANOUT_CAP) && !wireStatePoisonedT(ud, GAME_FANOUT_CAP) && !gameRoomUsesJson(ud, topic);
				if (compact && sharedPayload !== null) {
					const wid = ensureWireIdT(ws, ud, topic);
					if (wid === -1) {
						markGameRoomJson(ud, topic, seqOnWire);
						if (sendOutboundT(ws, env, true, 'message', cache) !== 2) delivered++;
						continue;
					}
					const key = wid;
					let frame = sharedFrameById.get(key);
					if (!frame) {
						frame = wireFrame(GAME_FANOUT_SCHEMA_VERSION, wid, seqOnWire, sharedPayload, caps, epoch);
						sharedFrameById.set(key, frame);
					}
					if (sendOutboundBinaryT(ws, frame, topic, true, gameDeliveryReceipt(ud, topic, seqOnWire, env)) !== 2) delivered++;
					continue;
				}
				if (sendOutboundT(ws, env, true, 'message', cache) !== 2) delivered++;
			}
			return { seq, delivered };
		} finally {
			deliveryAuthorization.finish(operation);
		}
	}

	function requestSocketT(ws, event, data, options, topic) {
		let userData;
		try { userData = ws.getUserData(); }
		catch {
			closedWsAbortsT++;
			return Promise.reject(new Error(adapterErrorMessage(
				ADAPTER_ERROR_IDS.REQUEST_CLOSED,
				REQUEST_CLOSED_DETAIL.NEVER_SENT
			)));
		}
		let pending = userData[WS_PENDING_REQUESTS];
		if (!pending) {
			pending = new Map();
			userData[WS_PENDING_REQUESTS] = pending;
		}
		if (pending.size >= MAX_PENDING_REQUESTS_PER_CONNECTION) {
			return Promise.reject(new Error(
				'pending requests exceeded ' + MAX_PENDING_REQUESTS_PER_CONNECTION +
				' on this connection'
			));
		}
		const ref = reserveRequestRef(pending, nextRequestRefT);
		nextRequestRefT = ref + 1;
		const timeoutMs = (options && options.timeoutMs) || 5000;
		return new Promise((resolve, reject) => {
			const timer = setTimer(() => {
				if (pending.delete(ref)) reject(new Error(adapterErrorMessage(ADAPTER_ERROR_IDS.REQUEST_TIMEOUT)));
			}, timeoutMs);
			const entry = { resolve, reject, timer, cancelTimer: clearTimer, status: 2, held: false };
			const payload = registerRequest(pending, ref, entry, event, data);
			// A thrown send rejects immediately. A dropped request waits for its
			// timeout. The delivery boundary updates the entry when a held request
			// reaches the transport so close can report the correct outcome.
			try { entry.status = deliveryAuthorization.send(ws, payload, false, false, topic, null, entry); }
			catch {
				closedWsAbortsT++;
				clearTimer(timer);
				pending.delete(ref);
				reject(new Error(adapterErrorMessage(
					ADAPTER_ERROR_IDS.REQUEST_CLOSED,
					requestSendFailureDetail(ws)
				)));
				return;
			}
			if (entry.status !== 2) bumpOutT(ws, payload);
		});
	}

	let testHlc;
	const platform = {
		[WS_REPLAY_AUTHORITY]: replayAuthority,
		now,
		monotonic: monotonicNow,
		random: { float: randomFloat, u32: randomU32, uuid: randomUuid, bytes: randomBytes },
		hlc() {
			// Allocate the node identity on first use so unused clocks consume no RNG.
			testHlc ??= createHlc();
			return testHlc();
		},
		isWarmupRequest() { return false; },
		authorizeDelivery(callback, options) { deliveryAuthorization.configure(callback, options); },
		get traceContext() { return activeTraceContext(); },
		trace,
		// The observer lane's deny-unwind (authorizeDerivedSubscribe) runs the
		// app's unsubscribe hook through this slot - the shared primitive has no
		// reference to this server's hook container. Per-platform rather than
		// process-global: several test servers coexist in one process, and a
		// global slot would run server A's unsubscribe hook for server B's
		// connections. See WS_REVOKED_UNSUBSCRIBE.
		[WS_REVOKED_UNSUBSCRIBE](ws, topic, ud) {
			runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: ud[WS_PLATFORM] });
		},
		// trackedSubscribe / trackedUnsubscribe join and leave THIS server's shared
		// cohorts through these slots, as production does through its own. See
		// WS_COHORT_JOIN.
		[WS_RELEASE_MEMBERSHIP](ws, ud, topic) {
			try { ws.unsubscribe(topic); } catch { return null; }
			return removeLogicalSubscription(ud[WS_SUBSCRIPTIONS], topic);
		},
		[WS_COHORT_JOIN](ws, ud, topic) {
			const sharedEntry = resolveSharedTopicOnSubscribeT(topic);
			if (sharedEntry !== undefined) joinCohortT(ws, ud, topic, sharedEntry);
		},
		[WS_COHORT_LEAVE](ws, ud, topic) {
			if (sharedTopicsT.has(topic)) leaveCohortT(ws, ud, topic);
		},
		[WS_CURSOR_MOVE_DISPATCH](ws, msg, connPlatform) {
			return dispatchCursorMoveToMessageHook(getMountedMessageHook(ws), ws, msg, connPlatform);
		},
		publish(topic, event, data, options) {
			const operation = deliveryAuthorization.begin();
			try {
				const seqOption = options != null ? options.seq : undefined;
				const relayOption = options != null ? options.relay : undefined;
				const compressOption = options != null ? options.compress : undefined;
				const jitterOption = options != null ? options.jitterMs : undefined;
				const onCommit = readCommitHook(options, 'publish');
				const proposedEpoch = resolvePublishEpoch(options?.epoch);
				const epochOption = proposedEpoch === null ? null
					: replayAuthority.forward?.(topic, event, data, seqOption, proposedEpoch, platform) ?? proposedEpoch;
				// The seq VALUE first, so a refusal does not depend on whether a
				// budget happens to be armed - as production. An app validating
				// against this harness must meet the same TypeError it will meet
				// under `npm start`, not a `false` that reads as a quiet shed.
				assertStampableSeq(seqOption);
				if (deliveryAuthorization.deciding) {
					const captured = { seq: seqOption, relay: relayOption, compress: compressOption, jitterMs: jitterOption, onCommit,
					epoch: seqOption === false || seqOption === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue) };
					if (admittedByBatch(options)) markAdmitted(captured);
					rememberPreparedBody(captured, preparedBatchBody(options) ?? envelopeBody(topic, event, data));
					deliveryAuthorization.deferOperation(() => builtinPublish.call(platform, topic, event, data, captured));
					return app.numSubscribers(topic) > 0;
				}
				// Egress admission before the stamp, exactly as production: a
				// refused publish consumes no sequence and reaches no transport.
				const recipients = app.numSubscribers(topic);
				let egressTenant = null;
				if (egressAccountT.enabled) {
					egressTenant = egressTenantForT(topic);
					// An event whose batch already decided for the whole call
					// charges but does not re-decide; see production's publish().
					if (!admittedByBatch(options) &&
						!egressAccountT.admit(topic, egressTenant, 1, recipients)) return false;
				}
				const body = preparedBatchBody(options) ?? envelopeBody(topic, event, data);
				const seq = stampSeqValue(seqOption, topicSeqs, topic, seqBoundT);
				const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
				const msg = completeSerializedEnvelope(body, seq, jitterOption, epoch);
				chargeEgressT(topic, egressTenant, 1, recipients, chargeableBytes(msg, recipients));
				// Relay the already-built envelope to other workers (sim), mirroring
				// handler.js's `relayed = parentPort && options.relay !== false` gate.
				const relayed = Boolean(onPublishT && relayOption !== false);
				if (relayed) {
					onPublishT({ kind: 'publish', topic, envelope: msg, seq, epoch, compress: !!compressOption });
				}
				if (resumeBuffersT.size > 0) captureResumeFrameT(topic, seq, msg);
				const delivered = publishJsonFanoutT(topic, msg);
				if (onCommit !== undefined) onCommit({ relayed, seq });
				return delivered;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		deliverReceivedBatch(messages, options) {
			const events = prepareReceivedBatch(this, messages, options);
			if (!events) return;
			const frame = { kind: 'publishBatched', events };
			if (deliveryAuthorization.deciding) deliveryAuthorization.deferOperation(() => builtinRelayReceive.call(platform, frame));
			else builtinRelayReceive.call(platform, frame);
		},

		deliverReceived(topic, event, data, options) {
			const operation = deliveryAuthorization.begin();
			try {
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
				const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
				const body = preparedBatchBody(options) ?? envelopeBody(topic, event, data);
				if (deliveryAuthorization.deciding) {
					const captured = { seq: seqOption, epoch, compress: compressOption, jitterMs: jitterOption, wire: wireOption };
					rememberPreparedBody(captured, body);
					deliveryAuthorization.deferOperation(() => builtinDeliverReceived.call(platform, topic, event, data, captured));
					return app.numSubscribers(topic) > 0;
				}
				if (wireOption != null) {
					const wireOpts = { compress: compressOption === true, epoch };
					rememberPreparedBody(wireOpts, body);
					return builtinPublishWire.call(platform, topic, event, data, wireOption, wireOpts, RELAY_RECEIVE_T, seq);
				}
				const msg = completeSerializedEnvelope(body, seq, jitterOption, epoch);
				if (resumeBuffersT.size > 0) captureResumeFrameT(topic, seq, msg);
				return publishJsonFanoutT(topic, msg);
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		send(ws, topic, event, data, options) {
			if (!wsConnections.has(ws) && !hasSendMethod(ws, wsConnections)) return 2;
			// `compress` is accepted for Platform-shape parity and ignored: the
			// test server configures no compressor. `seq` is NOT ignored - it
			// goes through the same resolver production uses, because a
			// permissive double for a restrictive rule certifies a wire shape
			// production would refuse.
			const seq = resolveSendSeq(options != null ? options.seq : undefined);
			const epochOption = resolveSendEpoch(options?.epoch);
			const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
			return sendOutboundT(ws, completeSerializedEnvelope(envelopeBody(topic, event, data), seq, null, epoch));
		},
		publishWire(topic, event, data, wire, options, relayToken, relaySeq) {
			const operation = deliveryAuthorization.begin();
			try {
				const seqOption = options != null ? options.seq : undefined;
				const relayOption = options != null ? options.relay : undefined;
				const compressOption = options != null ? options.compress : undefined;
				const excludeOption = options != null ? options.excludeWs : undefined;
				// Relay re-encode (mirrors handler.js publishWire): a relayed wire publish
				// re-encodes binary against THIS server's local connections, stamping the
				// carried origin seq verbatim (no re-stamp) and never re-relaying (the
				// token suppresses the onPublishT relay below on its own). An ARGUMENT
				// compared by identity, as production: a marker read off the options
				// object would be answered by anything that answers every key.
				const isRelay = relayToken === RELAY_RECEIVE_T;
				const prepared = relayToken === WIRE_BATCH_PREPARED_T ? relaySeq : undefined;
				const onCommit = isRelay ? undefined : readCommitHook(options, 'publishWire');
				if (deliveryAuthorization.deciding) {
					const captured = { seq: seqOption, relay: relayOption, compress: compressOption, excludeWs: excludeOption, onCommit,
					epoch: resolvePublishEpoch(options?.epoch) ?? (isRelay || seqOption === false || seqOption === null ? null : readPublishEpoch(platform, topic, topicEpochValue)) };
					if (!isRelay) assertStampableSeq(seqOption);
					if (admittedByBatch(options)) markAdmitted(captured);
					rememberPreparedBody(captured, preparedBatchBody(options) ?? envelopeBody(topic, event, data));
					deliveryAuthorization.deferOperation(() =>
						builtinPublishWire.call(platform, topic, event, data, wire, captured, relayToken, relaySeq));
					return app.numSubscribers(topic) > 0;
				}
				if (!isRelay) assertStampableSeq(seqOption);
				// Egress admission, origin-side only (a relayed frame was charged on
				// the worker that published it), before the stamp - as production.
				let recipients = 0;
				let egressTenant = null;
				if (!isRelay) {
					recipients = app.numSubscribers(topic);
					const excludeOpt = excludeOption || null;
					if (excludeOpt !== null && app.countedSubscriber(excludeOpt, topic)) recipients--;
					if (egressAccountT.enabled) {
						egressTenant = egressTenantForT(topic);
						// An entry whose batch already decided for the whole call
						// charges but does not re-decide; see production.
						if (!admittedByBatch(options) &&
							!egressAccountT.admit(topic, egressTenant, 1, recipients)) return false;
					}
				}
				const excludeWs = excludeOption || null;
				const relayed = Boolean(onPublishT && !isRelay && relayOption !== false);
				const prefix = '{"topic":' + esc(topic) + ',"event":' + esc(event) + ',"data":';
				const declined = wire?.state && codecDeclinesWire(wire, event, data, isRelay);
				const capable = capCountsT.has(wire?.capability);
				const version = prepared?.version ?? codecVersion(wire);
				const encodes = wire && !wire.state && isWireVersion(version) && (capable || excludeWs !== null);
				let payload = !encodes ? null : isRelay ? relayEncoding.stateless(wire, event, data, topic)
					: prepared?.encoded ? prepared.payload : encodeStatelessWirePayload(wire, event, data);
				const capturedBody = prepared ? prepared.body : preparedBatchBody(options);
				const lazy = prepared ? capturedBody === null
					: capturedBody == null && !relayed && resumeBuffersT.size === 0 &&
						(wire?.state ? capable && isRelay && !hasPoisonedWireCapT(wire.capability) && capCountsT.count(wire.capability) >= wsConnections.size
							: binaryOnly(wire, payload, excludeWs, topic, wireReadersT));
				const body = lazy ? null : capturedBody ?? (prefix + envelopeData(data));
				const requestedEpoch = resolvePublishEpoch(options?.epoch);
				// The coercion stays on the READ side, as production: it decides the
				// number that reaches the wire whatever the caller of the relay path
				// passed.
				const seq = isRelay
					? (typeof relaySeq === 'number' ? relaySeq : null)
					: stampSeqValue(seqOption, topicSeqs, topic, seqBoundT);
				const epoch = seq == null ? null : requestedEpoch ?? (isRelay ? null : readPublishEpoch(platform, topic, topicEpochValue));
				let env = body === null ? null : completeSerializedEnvelope(body, seq, null, epoch);
				const missed = lazy ? prepared?.missed ?? { count: 0 } : null;
				const fallback = lazy ? lateWireEnvelope(prefix, data, seq, missed, epoch) : null;
				// The relay carries the JSON envelope plus, for a registered codec, its
				// capability + raw payload so the receiving server re-encodes binary
				// locally (codec-aware relay, mirroring handler.js). An unregistered codec
				// carries envelope-only. The relay fires once per publish regardless of
				// sender exclusion: the excluded socket only exists on this instance.
				const relayCap = (!declined && onPublishT && byCapabilityT.has(wire.capability)) ? wire.capability : undefined;
				// `!isRelay` alone keeps a received frame from going onward: the
				// marker forces the relay decision off.
				const emitRelayT = () => {
					if (relayed) {
						onPublishT({
							kind: 'publish', topic, envelope: env, seq, epoch, compress: false,
							capability: relayCap,
							event: relayCap !== undefined ? event : undefined,
							data: relayCap !== undefined ? data : undefined
						});
					}
				};
				if (resumeBuffersT.size > 0) {
					if (env === null) env = fallback();
					if (env !== null) captureResumeFrameT(topic, seq, env, excludeWs);
				}
				// Sender exclusion, mirroring handler.js: the single app.publish
				// fan-out cannot skip a socket, so an excluding publish always takes
				// the per-subscriber walk.
				let envelopeCache = null;
				// A declined publish shares one JSON envelope even with an exclusion.
				if (declined || (excludeWs === null && !capCountsT.has(wire.capability))) {
					if (env === null && (env = fallback(app.numSubscribers(topic))) === null) {
						if (!prepared && missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
						onCommit?.({ relayed: false, seq });
						return false;
					}
					if (!isRelay) chargeEgressT(topic, egressTenant, 1, recipients, chargeableBytes(env, recipients));
					const delivered = publishJsonFanoutT(topic, env, true, excludeWs);
					emitRelayT();
					if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
					if (onCommit !== undefined) onCommit({ relayed, seq });
					return delivered;
				}
				const seqOnWire = seq == null ? 0 : seq;
				// Stateful codec: per-connection encode (null-state connections share
				// one encode-once frame, memoized by topic-id). Mirrors handler.js.
				if (wire.state) {
					const sendFallback = (ws, caps) => {
						const value = env ?? fallback();
						if (value === null) return false;
						sendWireFanoutT(ws, value, false, topic, envelopeCache ??= deliveryAuthorization.cache());
						return true;
					};
					// A stateful codec's frames are recipient-specific, so the JSON
					// envelope is the charged per-recipient size - as production.
					if (!isRelay) chargeEgressT(topic, egressTenant, 1, recipients, chargeableBytes(env, recipients));
					let sharedPayload;
					let sharedEncoded = false;
					const relayReport = isRelay ? { failure: null, connections: 0 } : null;
					/** @type {Map<number, Uint8Array>} */
					const sharedFrameById = new Map();
					let delivered = false;
					for (const ws of openWireConnections) {
						if (ws === excludeWs) continue;
						let ud;
						try { ud = ws.getUserData(); } catch { continue; }
						const subs = ud[WS_SUBSCRIPTIONS];
						if (!subs || !subs.has(topic)) continue;
						const caps = ud[WS_CAPS];
						if (!caps || !caps.has(wire.capability)) { if (sendFallback(ws, caps)) delivered = true; continue; }
						const state = ensureWireStateT(ws, ud, wire);
						if (state == null) {
							// A poisoned capability is served exactly like a caps-less
							// connection: the shared JSON envelope, never binary.
							if (!isWireVersion(version) || wireStatePoisonedT(ud, wire.capability)) { if (sendFallback(ws, caps)) delivered = true; continue; }
							if (!sharedEncoded) {
								sharedPayload = relayReport ? encodeRelayWirePayload(wire, event, data, null, relayReport) : wire.encode(event, data, null);
								sharedEncoded = true;
							}
							if (sharedPayload === RELAY_CODEC_FAILED) {
								relayReport.connections++;
							}
							if (sharedPayload == null || sharedPayload === RELAY_CODEC_FAILED) { if (sendFallback(ws, caps)) delivered = true; continue; }
							if (!isUint8Array(sharedPayload)) throw new TypeError('wire.encode must return Uint8Array or null');
							const id = ensureWireIdT(ws, ud, topic);
							if (id === -1) {
								// Dropped wire-id announce: JSON for this frame + poison.
								poisonWireStateT(ws, ud, wire.capability);
								if (sendFallback(ws, caps)) delivered = true; continue;
							}
							const noSeq = seqOnWire === 0 && caps.has(WIRE_NO_SEQ_CAP);
							const key = noSeq ? -id : id;
							let frame = sharedFrameById.get(key);
							if (!frame) { frame = wireFrame(version, id, seqOnWire, sharedPayload, caps, epoch); sharedFrameById.set(key, frame); }
							// A dropped shared frame needs no poisoning: the payload
							// carries no per-connection state.
							sendWireFanoutT(ws, frame, true, topic);
						} else {
							const override = state.schemaVersion;
							const sv = typeof override === 'number' ? override : version;
							const payload = !isWireVersion(sv) ? null : relayReport ? encodeRelayWirePayload(wire, event, data, state, relayReport) : wire.encode(event, data, state);
							if (payload === RELAY_CODEC_FAILED) {
								poisonWireStateT(ws, ud, wire.capability);
								relayReport.connections++;
							}
							if (payload == null || payload === RELAY_CODEC_FAILED) { if (sendFallback(ws, caps)) delivered = true; continue; }
							if (!isUint8Array(payload)) throw new TypeError('wire.encode must return Uint8Array or null');
							const id = ensureWireIdT(ws, ud, topic);
							if (id === -1) {
								// Dropped wire-id announce: JSON for this frame + poison.
								poisonWireStateT(ws, ud, wire.capability);
								if (sendFallback(ws, caps)) delivered = true; continue;
							}
							const result = sendWireFanoutT(ws, wireFrame(sv, id, seqOnWire, payload, caps, epoch), true, topic);
							// 2 = dropped past maxBackpressure (0 = enqueued or a chaos
							// drop, NOT a drop here). The encode above already mutated
							// this connection's dictionary for the dropped frame, so
							// degrade the capability to JSON until reconnect.
							if (result === 2) poisonWireStateT(ws, ud, wire.capability);
						}
						delivered = true;
					}
					if (relayReport?.failure) relayEncoding.report(wire, topic, relayReport);
					emitRelayT();
					if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
					if (onCommit !== undefined) onCommit({ relayed, seq });
					return delivered;
				}
				// Stateless codec: encode once, send many.
				const cohortFallback = wire.shared && excludeWs === null && payload != null &&
					!admitSharedTopic(sharedTopicsT, topic, app, sharedWireIds.cohortRefs, reportSharedTopicsFullT, wire.capability);
				if (cohortFallback) {
					if (env === null && emptyTopicT(topic)) {
						// As production: an empty topic never builds the JSON form.
						if (!isRelay) chargeEgressT(topic, egressTenant, 1, 0, 0);
						onCommit?.({ relayed: false, seq });
						return false;
					}
					payload = null;
					if (env === null && (env = fallback(app.numSubscribers(topic))) === null) {
						if (!prepared && missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
						onCommit?.({ relayed: false, seq });
						return false;
					}
				}
				if (payload == null) {
					// Declined frame: every recipient gets the JSON envelope.
					if (!isRelay) chargeEgressT(topic, egressTenant, 1, recipients, chargeableBytes(env, recipients));
					if (excludeWs === null) {
						const delivered = publishJsonFanoutT(topic, env, true);
						emitRelayT();
						if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
						if (onCommit !== undefined) onCommit({ relayed, seq });
						return delivered;
					}
					// Declined frame with sender exclusion: per-subscriber JSON walk,
					// skipping the excluded socket. Mirrors handler.js.
					const delivered = deliverStatelessWireFanout(wire, payload, {
						version,
						topic, envelope: env, getEnvelope: fallback, epoch, seq: seqOnWire, excludeWs, connections: openWireConnections,
						ensureId: ensureWireIdT, isPoisoned: wireStatePoisonedT,
						poison: poisonWireStateT, send: sendWireFanoutT, cache: deliveryAuthorization.cache()
					});
					emitRelayT();
					if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
					if (onCommit !== undefined) onCommit({ relayed, seq });
					return delivered;
				}
				// Shared binary fan-out (mirror of handler.js): the first shared publish
				// migrates current subscribers into cohorts, then the publish is two native
				// app.publish calls - the 0x03 frame to `topic\0bin`, the envelope to
				// `topic\0json`. excludeWs falls through to the per-subscriber walk below.
				if (wire.shared && excludeWs === null) {
					const entry = sharedTopicsT.get(topic) ?? promoteSharedTopicT(topic, wire.capability);
					const { bin, json } = entry;
					if (env === null) {
						const readers = jsonSubscribersT(topic);
						if (readers) env = fallback(readers);
					}
					const id = sharedWireIds.get(topic);
					const cohortNoSeq = seqOnWire === 0 && capCountsT.count(WIRE_NO_SEQ_CAP) >= wsConnections.size;
					// Cohort split charge, as production: the binary cohort pays its
					// 0x03 frame, the JSON cohort its envelope.
					if (!isRelay) {
						chargeEgressT(topic, egressTenant, 1, recipients,
							binaryFrameChargeBytes(payload.length, seqOnWire, cohortNoSeq, id, epoch) * app.numSubscribers(bin) +
							(env === null ? 0 : chargeableBytes(env, jsonSubscribersT(topic))));
					}
					const frame = id === undefined ? null
						: epoch !== null && seqOnWire > 0
							? buildBinaryGenerationFrame(version, id, seqOnWire, epoch, payload)
							: buildBinaryFrame(cohortNoSeq ? version | WIRE_FLAG_NO_SEQ : version, id, seqOnWire, payload);
					let delivered = false;
					if (chaos.scenario === null) {
						const binRes = frame ? deliveryAuthorization.publish(app, openWireConnections, bin, frame, true, false, topic) : false;
						const jsonRes = env !== null && deliveryAuthorization.publish(app, openWireConnections, json, env, false, false);
						delivered = binRes || jsonRes;
					} else {
						// Chaos cannot intercept the app's fan-out, so degrade to a
						// per-recipient walk through the chaos chokepoint, like every other path.
						for (const ws of openWireConnections) {
							if (frame && ws.isSubscribed(bin)) { sendWireFanoutT(ws, frame, true, topic); delivered = true; }
							else if (env !== null && ws.isSubscribed(json)) { sendWireFanoutT(ws, env, false, topic, envelopeCache ??= deliveryAuthorization.cache()); delivered = true; }
						}
					}
					emitRelayT();
					if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
					if (onCommit !== undefined) onCommit({ relayed, seq });
					return isRelay ? delivered : true;
				}
				// Walk-path charge, as production: with a capable connection the
				// lane's encoded form is the binary frame and every recipient is
				// charged at it; otherwise the walk exists only for the exclusion
				// and every recipient gets the envelope.
				if (!isRelay) {
					const wireBytes = env === null || capCountsT.has(wire.capability)
						? binaryFrameChargeBytes(payload.length, seqOnWire, seqOnWire === 0 && capCountsT.count(WIRE_NO_SEQ_CAP) >= wsConnections.size, undefined, epoch) * recipients
						: chargeableBytes(env, recipients);
					chargeEgressT(topic, egressTenant, 1, recipients, wireBytes);
				}
				const delivered = deliverStatelessWireFanout(wire, payload, {
					version,
					topic, envelope: env, getEnvelope: fallback, epoch, seq: seqOnWire, excludeWs, connections: openWireConnections,
					ensureId: ensureWireIdT, isPoisoned: wireStatePoisonedT,
					poison: poisonWireStateT, send: sendWireFanoutT, cache: deliveryAuthorization.cache()
				});
				emitRelayT();
				if (missed?.count && !prepared) relayEncoding.unsent(wire.capability, topic, missed.count);
				if (onCommit !== undefined) onCommit({ relayed, seq });
				return delivered;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},

		publishWireBatch(topic, event, entries, wire, options) {
			const operation = deliveryAuthorization.begin();
			try {
				// A permissive test double for a restrictive production rule creates a
				// false-green test, so the batch-seq refusal is applied here too: without
				// it, a harness batch stamps every entry with one caller-supplied seq and
				// the suite certifies a wire shape production refuses.
				// Checked before the entries are, exactly as production does: an empty
				// harness batch must refuse the options a full one refuses, or a suite
				// certifies a call shape production rejects. Field reads rather than a
				// spread, as production reads them: an inherited or accessor-carried
				// numeric seq must not slip a refusal here that production applies.
				const opts = options == null
					? options
					: { seq: options.seq, epoch: resolvePublishEpoch(options.epoch), relay: options.relay, compress: options.compress, excludeWs: options.excludeWs };
				const onCommit = readBatchCommitHook(options);
				assertBatchSequenceAuthority(opts);
				// Mirror of handler/platform.js publishWireBatch: one binary frame per
				// capable connection (the codec's `<event>-batch` form), per-entry JSON
				// envelopes for everyone else, per-entry sender exclusion, per-entry
				// seq/relay, poison-on-drop. A stateless codec routes per entry.
				if (!Array.isArray(entries) || entries.length === 0) return false;
				if (deliveryAuthorization.deciding) {
					const captured = entries.map((entry, i) => {
						const data = entry.data;
						const excludeWs = entry.excludeWs;
						const seq = resolveEntrySeq(entry.seq, i);
						if (typeof seq === 'number') assertBatchEntrySequenceAuthority(opts);
						else if (seq === true) assertClusterSequenceAuthorityValues(true, opts?.relay);
						return { data, excludeWs, seq };
					});
					captureDeferredBodies(captured, ({ data }) => envelopeBody(topic, event, data));
					const deferredOpts = { ...opts, epoch: opts?.epoch ?? readPublishEpoch(platform, topic, topicEpochValue), onCommit };
					deliveryAuthorization.deferOperation(() => builtinPublishWireBatch.call(platform, topic, event, captured, wire, deferredOpts));
					return app.numSubscribers(topic) > 0;
				}
				const bodies = deliveryAuthorization.armed ? deferredBodies(entries) : null;
				// Same one-read rule as production (see platform.js publishWireBatch):
				// a payload's toJSON runs during envelope building, so anything read
				// out of the caller's entries afterwards could differ from what the
				// earlier reads saw. A harness that re-read them would disagree with
				// production about which bytes a subscriber gets.
				const count = entries.length;
				if (!wire || !wire.state) {
					const statelessDatas = new Array(count);
					const statelessExcludes = new Array(count);
				let mayPromote = true;
					// Per-entry seqs validated before the first publish fans out,
					// as production does: whole batch or nothing.
					let statelessSeqs = null;
					let statelessSawExplicit = false;
					for (let i = 0; i < count; i++) {
						const entry = entries[i];
						statelessDatas[i] = entry.data;
						statelessExcludes[i] = entry.excludeWs;
					if (statelessExcludes[i]) mayPromote = false;
						// Same resolver as the stateful lane above and as production:
						// one table, so the two lanes of this harness cannot answer
						// a call differently from each other either.
						const resolvedStateless = resolveEntrySeq(entry.seq, i);
						if (resolvedStateless !== undefined) {
							if (typeof resolvedStateless === 'number') {
								if (!statelessSawExplicit) {
									assertBatchEntrySequenceAuthority(opts);
									statelessSawExplicit = true;
								}
							} else if (resolvedStateless === true) {
								assertClusterSequenceAuthorityValues(true, opts != null ? opts.relay : undefined);
							}
							if (statelessSeqs === null) statelessSeqs = new Array(count);
							statelessSeqs[i] = resolvedStateless;
						}
					}
					// One admission for the whole batch, mirroring production:
					// delegating per entry would let each entry admit on its own
					// and deliver a prefix of the batch under a ceiling. Each
					// delegated entry still charges itself.
					let statelessOpts = opts;
					if (egressAccountT.enabled) {
						const batchRecipients = app.numSubscribers(topic);
						// Per resolved entry, as production: an entry overriding the
						// call-level exclusion to a socket without the topic delivers
						// the full recipient count, and a one-shot discount would
						// under-estimate - the direction that admits past the ceiling.
						let deliveries = count * batchRecipients;
						if (batchRecipients > 0) {
							const shared = opts != null && opts.excludeWs !== undefined && opts.excludeWs !== null
								? opts.excludeWs : null;
							const sharedHolds = shared !== null && app.countedSubscriber(shared, topic);
							for (let i = 0; i < count; i++) {
								const own = statelessExcludes[i];
								if (own != null) { if (app.countedSubscriber(own, topic)) deliveries--; }
								else if (sharedHolds) deliveries--;
							}
						}
						if (!egressAccountT.admit(topic, egressTenantForT(topic), count, deliveries)) return false;
						statelessOpts = markAdmitted({ ...(opts || {}) });
					}
					// Decide every entry's JSON requirement before the first sequence stamp.
					const prefix = '{"topic":' + esc(topic) + ',"event":' + esc(event) + ',"data":';
					const missed = { count: 0 };
					const canSkip = !bodies && !(onPublishT && opts?.relay !== false) && resumeBuffersT.size === 0;
					const prepared = new Array(count);
					for (let i = 0; i < count; i++) {
						const excluded = statelessExcludes[i] ?? opts?.excludeWs;
						const version = codecVersion(wire);
						const encoded = wire != null && isWireVersion(version) && (capCountsT.has(wire.capability) || excluded != null);
						const payload = encoded ? encodeStatelessWirePayload(wire, event, statelessDatas[i]) : undefined;
						const skip = canSkip && encoded && binaryOnly(wire, payload, excluded, topic, wireReadersT, mayPromote);
						prepared[i] = {
							body: skip ? null : bodies ? bodies[i] : prefix + envelopeData(statelessDatas[i]),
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
							const entrySeq = statelessSeqs === null ? undefined : statelessSeqs[i];
							let per = statelessOpts;
							// An entry's own exclusion overrides the call-level one the
							// delegated options already carry; null is absent, as production.
							if (statelessExcludes[i] != null || entrySeq !== undefined || entryRelayed !== null) {
								per = { ...(statelessOpts || {}) };
								if (statelessExcludes[i] != null) per.excludeWs = statelessExcludes[i];
								if (entrySeq !== undefined) per.seq = entrySeq;
								if (entryRelayed !== null) per.onCommit = (c) => { entryRelayed[i] = c.relayed; };
							}
							ok = builtinPublishWire.call(platform, topic, event, statelessDatas[i], wire, per, WIRE_BATCH_PREPARED_T, prepared[i]) || ok;
							committed = i + 1;
						}
					} catch (error) {
						failed = true;
						failure = error;
					}
					if (missed.count) relayEncoding.unsent(wire.capability, topic, missed.count);
					settleBatchCommits(onCommit, committed, statelessDatas, statelessSeqs, failed, failure, entryRelayed ?? false);
					return ok;
				}
				const envs = new Array(count);
				const seqs = new Array(count);
				// Snapshot pass, as production has it: envelope building runs the
				// payload's toJSON, so the reads for entries 1..N-1 must happen
				// before the first one is built or entry 0's application code can
				// replace a later payload or exclusion.
				const datas = new Array(count);
				let excludes = null;
				let anyExclude = false;
				// Per-entry explicit seqs, validated in the snapshot pass before
				// anything is stamped or serialised - as production has it.
				let entrySeqs = null;
				let sawExplicitEntrySeq = false;
				// The call-level exclusion defaults every entry; an entry's own
				// overrides it - as production's stateful lane decides it.
				const sharedExclude = opts != null && opts.excludeWs !== undefined && opts.excludeWs !== null ? opts.excludeWs : null;
				for (let i = 0; i < count; i++) {
					const entry = entries[i];
					datas[i] = entry.data;
					const exclude = entry.excludeWs ?? sharedExclude;
					if (exclude !== undefined && exclude !== null) {
						if (excludes === null) excludes = new Array(count);
						excludes[i] = exclude;
						anyExclude = true;
					}
					// The entry-seq lane as the production platform resolves it, and
					// through the same resolver rather than a second copy of the
					// table: number and bigint are the explicit authority, true is
					// the counter, false and null are no-seq, undefined inherits the
					// shared batch options, and anything else refuses the batch
					// while it is still whole. A restated copy of the table could
					// let the harness answer a call differently from the production
					// surface it stands in for.
					const resolved = resolveEntrySeq(entry.seq, i);
					if (resolved !== undefined) {
						if (typeof resolved === 'number') {
							if (!sawExplicitEntrySeq) {
								assertBatchEntrySequenceAuthority(opts);
								sawExplicitEntrySeq = true;
							}
						} else if (resolved === true) {
							assertClusterSequenceAuthorityValues(true, opts != null ? opts.relay : undefined);
						}
						if (entrySeqs === null) entrySeqs = new Array(count);
						entrySeqs[i] = resolved;
					}
				}
				// Egress admission for the whole batch before the stamping loop, as
				// production: deliveries deduct each entry whose excluded socket
				// holds the topic, and one refusal refuses the batch with nothing
				// stamped or delivered.
				const recipients = app.numSubscribers(topic);
				/** @type {number[] | null} */
				let exDeduct = null;
				let deliveries = recipients * count;
				if (anyExclude) {
					exDeduct = new Array(count).fill(0);
					for (let i = 0; i < count; i++) {
						if (excludes !== null && excludes[i] !== undefined && app.countedSubscriber(excludes[i], topic)) {
							exDeduct[i] = 1;
							deliveries--;
						}
					}
				}
				let egressTenant = null;
				if (egressAccountT.enabled) {
					egressTenant = egressTenantForT(topic);
					if (!egressAccountT.admit(topic, egressTenant, count, deliveries)) return false;
				}
				let batchWireBytes = 0;
				const declined = codecDeclinesWireBatch(wire, event, datas, excludes?.map((peer, i) => exDeduct?.[i] ? peer : null));
				const hasEntrySeqs = entrySeqs !== null;
				const batchEpoch = opts?.epoch ?? readPublishEpoch(platform, topic, topicEpochValue);
				const prefix = '{"topic":' + esc(topic) + ',"event":' + esc(event) + ',"data":';
				for (let i = 0; i < count; i++) {
					envs[i] = bodies ? bodies[i] : prefix + envelopeData(datas[i]);
				}
				for (let i = 0; i < count; i++) {
					const data = datas[i];
					// A resolved entry seq overrides the shared options: an explicit
					// value is stamped verbatim without advancing the counter, true
					// draws this entry its own counter value, false leaves it
					// seq-less - exactly as through publishWire and as production.
					const resolvedEntry = hasEntrySeqs ? entrySeqs[i] : undefined;
					const seq = resolvedEntry === undefined
						? stampSeq(opts, topicSeqs, topic)
						: resolvedEntry === false
							? null
							: resolvedEntry === true
								? stampSeq({ seq: true }, topicSeqs, topic)
								: resolvedEntry;
					seqs[i] = seq == null ? 0 : seq;
					envs[i] = completeSerializedEnvelope(envs[i], seq, null, batchEpoch);
					batchWireBytes += chargeableBytes(envs[i], recipients - (exDeduct === null ? 0 : exDeduct[i]));
				}
				// One charge for the whole admitted batch: N logical publishes under
				// one decision, envelope-priced (the stateful batch frame is
				// recipient-specific) - as production.
				chargeEgressT(topic, egressTenant, count, deliveries, batchWireBytes);
				if (resumeBuffersT.size > 0) {
					for (let i = 0; i < count; i++) captureResumeFrameT(topic, seqs[i] === 0 ? null : seqs[i], envs[i], excludes?.[i]);
				}
				const caches = deliveryAuthorization.armed
					? new Map(envs.map((frame) => [frame, deliveryAuthorization.cache()]))
					: null;
				const sendJsonT = (ws, list) => {
					for (const frame of list) sendWireFanoutT(ws, frame, false, topic, caches?.get(frame));
				};
				// Relayed and reported after the walk, as production does: a codec
				// exception inside the walk propagates without relaying or reporting.
				const batchRelayedT = Boolean(onPublishT && !(opts && opts.relay === false));
				const reportCommitsT = () => {
					if (batchRelayedT) {
						for (let i = 0; i < count; i++) {
							onPublishT({ kind: 'publish', topic, envelope: envs[i], seq: seqs[i] === 0 ? null : seqs[i], epoch: seqs[i] === 0 ? null : batchEpoch, compress: false });
						}
					}
					if (onCommit !== undefined) reportBatchCommits(onCommit, count, datas, entrySeqs, batchRelayedT);
				};
				if (declined) {
					let delivered = false;
					for (let i = 0; i < count; i++) {
						if (publishJsonFanoutT(topic, envs[i], true, excludes?.[i])) delivered = true;
					}
					reportCommitsT();
					return (!anyExclude && chaos.scenario === null) || delivered;
				}
				if (!anyExclude && !capCountsT.has(wire.capability)) {
					if (chaos.scenario === null) {
						for (let i = 0; i < count; i++) publishJsonFanoutT(topic, envs[i], true);
						reportCommitsT();
						return true;
					}
					let delivered = false;
					for (const ws of openWireConnections) {
						if (!ws.isSubscribed(topic)) continue;
						sendJsonT(ws, envs);
						delivered = true;
					}
					reportCommitsT();
					return delivered;
				}
				let delivered = false;
				for (const ws of openWireConnections) {
					let ud;
					try { ud = ws.getUserData(); } catch { continue; }
					const subs = ud[WS_SUBSCRIPTIONS];
					if (!subs || !subs.has(topic)) continue;
					let dataList = datas;
					let envList = envs;
					let seqList = seqs;
					if (anyExclude) {
						dataList = [];
						envList = [];
						seqList = [];
						for (let i = 0; i < count; i++) {
							if (excludes[i] === ws) continue;
							dataList.push(datas[i]);
							envList.push(envs[i]);
							seqList.push(seqs[i]);
						}
						if (envList.length === 0) continue;
					}
					const caps = ud[WS_CAPS];
					if (!caps || !caps.has(wire.capability)) { sendJsonT(ws, envList); delivered = true; continue; }
					const state = ensureWireStateT(ws, ud, wire);
					if (state == null) { sendJsonT(ws, envList); delivered = true; continue; }
					deliverStatefulWireBatch({
						epoch: batchEpoch,
						wire, event, datas: dataList, seqs: seqList,
						envelopes: envList,
						state, ws, ud, topic, ensureId: ensureWireIdT,
						poison: poisonWireStateT, send: sendWireFanoutT,
						caches: caches === null ? undefined : envList.map((frame) => caches.get(frame))
					});
					delivered = true;
				}
				reportCommitsT();
				return delivered;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		registerWireCodec(wireOrPrefix, maybeWire) {
			const prefix = typeof wireOrPrefix === 'string' ? wireOrPrefix : undefined;
			const wire = prefix === undefined ? wireOrPrefix : maybeWire;
			registerSharedCodecPrefixes(sharedTopicPrefixesT, wire, prefix);
			if (wire && typeof wire.capability === 'string') {
				byCapabilityT.set(wire.capability, wire);
				capCountsT.markKnown(wire.capability);
			}
		},
		relayPublishWire(topic, event, data, capability, seq, compress, epoch = null) {
			// Mirror of handler/platform.js relayPublishWire: re-derive the codec from
			// the relay-carried capability and re-encode binary locally for this
			// server's binary-capable subscribers, or return false to let the caller
			// fall back to the JSON envelope.
			const codec = byCapabilityT.get(capability);
			if (!codec) return false;
			if (!capCountsT.has(capability)) return false;
			// The token rides beside the options object, as production: nothing
			// the caller can hand this lane answers for it.
			builtinPublishWire.call(platform, topic, event, data, codec, { compress, epoch }, RELAY_RECEIVE_T, seq);
			return true;
		},
		sendWire(ws, topic, event, data, wire, options) {
			const operation = deliveryAuthorization.begin();
			try {
				// Resolved through production's resolver, and FIRST: an invalid
				// spelling must throw before the socket is touched, so a closed
				// handle cannot turn a refusal into the DROPPED sentinel. Only
				// `compress` is ignored here - the test server has no compressor.
				const seq = resolveSendSeq(options != null ? options.seq : undefined);
				const epochOption = resolveSendEpoch(options?.epoch);
				const prefix = envelopePrefixT(topic, event);
				const epoch = seq === null ? null : epochOption ?? readPublishEpoch(platform, topic, topicEpochValue);
				let ud;
				try { ud = ws.getUserData(); } catch { closedWsAbortsT++; return 2; }
				const caps = ud[WS_CAPS];
				let payload = null;
				let schemaVersion = codecVersion(wire);
				// A poisoned capability is served exactly like a caps-less
				// connection: the JSON envelope, never binary. Mirrors handler.js.
				if (caps && caps.has(wire.capability) && !wireStatePoisonedT(ud, wire.capability)) {
					if (wire.state) {
						const state = ensureWireStateT(ws, ud, wire);
						const override = state?.schemaVersion;
						if (typeof override === 'number') schemaVersion = override;
						if (isWireVersion(schemaVersion)) payload = wire.encode(event, data, state);
					} else if (isWireVersion(schemaVersion)) {
						payload = wire.encode(event, data);
					}
				}
				if (payload == null) {
					return sendOutboundT(ws, completeSerializedEnvelope(prefix + envelopeData(data), seq, null, epoch));
				}
				if (!isUint8Array(payload)) throw new TypeError('wire.encode must return Uint8Array or null');
				const id = ensureWireIdT(ws, ud, topic);
				if (id === -1) {
					// Dropped wire-id announce: JSON for this frame + poison.
					poisonWireStateT(ws, ud, wire.capability);
					return sendOutboundT(ws, completeSerializedEnvelope(prefix + envelopeData(data), seq, null, epoch));
				}
				const frame = wireFrame(schemaVersion, id, seq ?? 0, payload, caps, epoch);
				const result = sendOutboundBinaryT(ws, frame, topic);
				// 2 = dropped past maxBackpressure. A stateful encode already mutated
				// this connection's dictionary for the dropped frame - degrade the
				// capability to JSON until reconnect. Stateless payloads carry no
				// per-connection state, so no poisoning.
				if (result === 2 && wire.state) poisonWireStateT(ws, ud, wire.capability);
				return result;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		sendWireBatch(ws, topic, event, entries, wire, options) {
			const operation = deliveryAuthorization.begin();
			try {
				// Mirror of handler/platform.js sendWireBatch: one binary frame for a
				// capable subscriber (the codec's `<event>-batch` form), per-entry JSON
				// envelopes otherwise, poison-on-drop.
				void options;
				if (!Array.isArray(entries) || entries.length === 0) return 1;
				const prefix = envelopePrefixT(topic, event);
				let ud;
				try { ud = ws.getUserData(); } catch { closedWsAbortsT++; return 2; }
				const caps = ud[WS_CAPS];
				// Mirroring production: `source` is the pinned payload array once one
				// exists and null while it does not, so a JSON-only send reads the
				// caller's entry as it reaches it and allocates nothing. Pinning
				// protects what has already been BUILT, and a JSON-only send to one
				// socket builds nothing a later entry's toJSON could rewrite.
				const count = entries.length;
				const sendJsonFromT = (i, source, prior = 1) => {
					let result = prior;
					for (; i < count; i++) {
						result = sendOutboundT(ws, prefix + envelopeData(source === null ? entries[i].data : source[i]) + '}');
					}
					return result;
				};
				if (!caps || !caps.has(wire.capability) || wireStatePoisonedT(ud, wire.capability) || !wire.state) {
					return sendJsonFromT(0, null);
				}
				const state = ensureWireStateT(ws, ud, wire);
				if (state == null) return sendJsonFromT(0, null);
				// From here the payloads are pinned: the batch encode is application
				// code handed the whole array, and a decline falls back to per-entry
				// encodes that must see what the batch attempt saw. Handed to the codec
				// directly rather than copied into a second array.
				const datas = new Array(count);
				for (let i = 0; i < count; i++) datas[i] = entries[i].data;
				const override = state.schemaVersion;
				const version = typeof override === 'number' ? override : codecVersion(wire);
				if (!isWireVersion(version)) return sendJsonFromT(0, datas);
				const schemaVersion = caps.has(WIRE_NO_SEQ_CAP) ? version | WIRE_FLAG_NO_SEQ : version;
				const payload = wire.encode(event + '-batch', { updates: datas }, state);
				if (payload == null) {
					let result = 1;
					for (let i = 0; i < count; i++) {
						const p = wire.encode(event, datas[i], state);
						if (p == null) { result = sendOutboundT(ws, prefix + envelopeData(datas[i]) + '}'); continue; }
						if (!isUint8Array(p)) throw new TypeError('sendWireBatch: wire.encode must return Uint8Array or null');
						const id = ensureWireIdT(ws, ud, topic);
						if (id === -1) { poisonWireStateT(ws, ud, wire.capability); return sendJsonFromT(i, datas); }
						result = sendOutboundBinaryT(ws, buildBinaryFrame(schemaVersion, id, 0, p), topic);
						if (result === 2) { poisonWireStateT(ws, ud, wire.capability); return sendJsonFromT(i + 1, datas, 2); }
					}
					return result;
				}
				if (!isUint8Array(payload)) throw new TypeError('sendWireBatch: wire.encode must return Uint8Array or null');
				const id = ensureWireIdT(ws, ud, topic);
				if (id === -1) {
					poisonWireStateT(ws, ud, wire.capability);
					return sendJsonFromT(0, datas);
				}
				const result = sendOutboundBinaryT(ws, buildBinaryFrame(schemaVersion, id, 0, payload), topic);
				if (result === 2) poisonWireStateT(ws, ud, wire.capability);
				return result;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		sendCoalesced(ws, { key, topic, event, data }) {
			// Production's primitive on real backpressure: one pending value per
			// key, latest wins, flushed now and again on every drain.
			const prefix = '{"topic":' + esc(topic) + ',"event":' + esc(event) + ',"data":';
			let userData;
			try { userData = ws.getUserData(); }
			catch { closedWsAbortsT++; return; }
			let pending = userData[WS_COALESCED];
			if (!pending) {
				pending = new CoalescedQueue();
				userData[WS_COALESCED] = pending;
			}
			if (pending.size >= MAX_COALESCED_KEYS_PER_CONNECTION && !pending.has(key)) {
				const oldest = pending.keys().next().value;
				pending.delete(oldest);
			}
			const entry = { topic, event, data, prefix };
			pending.set(key, entry);
			if (pending.awaitingDrain !== true || transportDrained(ws, deliveryAuthorization.armed)) flushCoalescedForT(ws, entry, key);
		},
		relayCoalesced(topic, event, data, coalesceKey, options) {
			const onCommit = readCommitHook(options, 'relayCoalesced');
			// As production: names are validated in every mode, and with no
			// sibling to reach (no simulated cluster) the call does nothing.
			esc(topic);
			esc(event);
			const key = coalesceKey == null ? '' : '' + coalesceKey;
			if (!onPublishT) {
				if (onCommit !== undefined) {
					if (deliveryAuthorization.deciding) deliveryAuthorization.deferOperation(() => onCommit({ relayed: false }));
					else onCommit({ relayed: false });
				}
				return false;
			}
			const json = envelopeData(data);
			if (deliveryAuthorization.deciding) {
				deliveryAuthorization.deferOperation(() => {
					onPublishT({ kind: 'coalesced', topic, event, key, json });
					if (onCommit !== undefined) onCommit({ relayed: true });
				});
				return true;
			}
			onPublishT({ kind: 'coalesced', topic, event, key, json });
			if (onCommit !== undefined) onCommit({ relayed: true });
			return true;
		},
		sendTo(filter, topic, event, data, options) {
			if (!checkSendFilter(filter, wsConnections)) return 0;
			const operation = deliveryAuthorization.begin();
			try {
				void options; // Platform-shape parity; the test server configures no compressor.
				const msg = envelope(topic, event, data);
				// Filter pass first, sends after: the egress decision is pre-hoc
				// over the whole recipient set - as production.
				const targets = [];
				for (const ws of wsConnections) {
					let userData;
					try { userData = ws.getUserData(); }
					catch { closedWsAbortsT++; continue; }
					const decision = filter(userData);
					if (decision && typeof decision.then === 'function') {
						if (!sendToAsyncWarnedT) {
							sendToAsyncWarnedT = true;
							console.error(
								'[svelte-adapter-ws/runtime.testing] platform.sendTo filter returned a Promise; treating as fail-closed.\n' +
								'  Resolve filter inputs into userData from your `upgrade` hook so the\n' +
								'  filter can read them synchronously.\n' +
								'  See: https://svti.me/sendto-async'
							);
						}
						continue;
					}
					if (decision) targets.push(ws);
				}
				if (targets.length === 0) return 0;
				let egressTenant = null;
				if (egressAccountT.enabled) {
					egressTenant = egressTenantForT(topic);
					if (!egressAccountT.admit(topic, egressTenant, 1, targets.length)) return 0;
				}
				let count = 0;
				const cache = deliveryAuthorization.cache();
				for (const ws of targets) {
					sendOutboundT(ws, msg, true, 'message', cache);
					count++;
				}
				chargeEgressT(topic, egressTenant, 1, count, chargeableBytes(msg, count));
				return count;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		adviseReconnect(options) {
			const operation = deliveryAuthorization.begin();
			try {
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
				// Filter pass over the snapshot first, sends after - as production.
				const targets = [];
				for (const ws of [...wsConnections]) {
					let userData;
					try { userData = ws.getUserData(); }
					catch { closedWsAbortsT++; continue; }
					if (filter) {
						const decision = filter(userData);
						if (decision && typeof decision.then === 'function') continue;
						if (!decision) continue;
					}
					targets.push(ws);
				}
				let count = 0;
				for (const ws of targets) {
					sendOutboundT(ws, frame);
					if (doClose && typeof ws.end === 'function') { try { deliveryAuthorization.end(ws, 1001, 'Server draining'); } catch { closedWsAbortsT++; } }
					count++;
				}
				// Operator-lane egress: no topic, no tenant, outside every ceiling.
				if (count > 0) chargeEgressT(null, null, 1, count, chargeableBytes(frame, count));
				return count;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		get connections() { return wsConnections.size; },
		get processId() {
			if (processIdT === null) processIdT = randomUuid();
			return processIdT;
		},
		get assertions() { return readAssertionCounts(); },
		get closedWsAborts() { return closedWsAbortsT; },
		// PII-free transport-layer snapshot, mirroring the production platform.
		// Scalar pressure signals and package versions only (topPublishers is
		// omitted; topic names can embed ids). svelte-realtime's introspect()
		// composes this under a `transport` key when present.
		introspect() {
			const p = platform.pressure;
			return {
				connections: platform.connections,
				closedWsAborts: platform.closedWsAborts,
				protection: platform.protection,
				maxPayloadLength: platform.maxPayloadLength,
				versions: { ...runtimeVersionInfo },
				pressure: {
					sampledAt: p.sampledAt ?? null,
					stale: p.stale === true,
					active: p.active,
					reason: p.reason,
					inflightRequests: p.inflightRequests,
					baseReason: p.baseReason,
					protection: p.protection,
					value: p.value,
					subscriberRatio: p.subscriberRatio,
					publishRate: p.publishRate,
					memoryMB: p.memoryMB,
					maxBufferedBytes: p.maxBufferedBytes,
					backpressuredConnections: p.backpressuredConnections,
					droppedFrames: p.droppedFrames,
					droppedBytes: p.droppedBytes,
					egress: {
						deliveries: p.egress.deliveries,
						bytes: p.egress.bytes,
						refusedTopic: p.egress.refusedTopic,
						refusedTenant: p.egress.refusedTenant
					}
				},
				assertions: Object.fromEntries(platform.assertions),
				diagnostics: {
					retained: divergenceDiagnosticsT.size,
					recent: divergenceDiagnosticsT.list()
				}
			};
		},
		diagnostic(diagnosticId) { return divergenceDiagnosticsT.get(diagnosticId); },
		subscribers(topic) { return app.numSubscribers(topic); },
		// Mirror production handler.js: walk the local subscriber set so
		// per-subscriber culling / backpressure paths are exercised by
		// createTestServer-based suites.
		forEachSubscriber(topic, fn) {
			for (const ws of wsConnections) {
				const ud = ws.getUserData();
				const subs = ud[WS_SUBSCRIPTIONS];
				if (subs && subs.has(topic)) fn(ws, ud);
			}
		},
		// Mirror production: report the ENFORCED numeric cap and a constant-time
		// bufferedAmount so test code can exercise the same backpressure-
		// aware branches it uses in production.
		get maxPayloadLength() { return maxPayloadLength; },
		bufferedAmount(ws) {
			try { return ws.getBufferedAmount() + deliveryAuthorization.pendingBytes(ws); } catch { return 0; }
		},
		async subscribe(ws, topic) {
			// Same contract as production platform.subscribe: runs the
			// user's hook chain before the actual ws.subscribe so
			// server-side test code that subscribes a connection on the
			// user's behalf inherits the centralized auth gate. Returns
			// null on success, denial reason string on failure. Awaits the
			// user hook so async hooks gate correctly.
			// Server-side caller: trust non-ASCII topics (matches platform.subscribe in production).
			if (!isValidWireTopic(topic, true)) return 'INVALID_TOPIC';
			let ud;
			try { ud = ws.getUserData(); }
			catch { closedWsAbortsT++; return null; }
			const subs = ud[WS_SUBSCRIPTIONS];
			if (!(subs instanceof Set)) return 'INVALID_TOPIC';
			if (isSettledSubscriptionRegistry(subs)) {
				closedWsAbortsT++;
				return null;
			}
			if (subs.has(topic) && !membershipUnconfirmed(ud, topic)) {
				confirmServerGrant(subs, topic);
				return null;
			}
			if (exceedsSubscriptionCap({ held: subs.has(topic), size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) return 'RATE_LIMITED';
			// Track this subscribe across its authorization await. A revocation
			// landing in that gap cannot remove a subscription that does not exist
			// yet, so unsubscribe tombstones the in-flight attempt and the landing
			// below discards the grant instead of installing it. Same primitive as
			// the production runtime - without it an app's ban logic verified
			// against this server passes while the equivalent production path is
			// the one that was fixed.
			// In-flight authorization is bounded before the hook await, the same
			// bound production applies: pending attempts are live hook work the
			// landed cap cannot see.
			const counted = beginSubscribeCheck(ws, pendingSubscribeTotal(ud));
			if (counted === null) {
				noticeSubscribeLoop();
				return 'RATE_LIMITED';
			}
			const token = beginPendingSubscribe(ud, topic, subs.has(topic));
			let denial;
			try { denial = await runUserSubscribeGateT(ws, topic, 'platform'); }
			finally { endSubscribeCheck(counted); }
			// A closed socket is a counted abort on the programmatic path.
			if (isSettledSubscriptionRegistry(subs) || (denial !== null && isSubscriptionSettled(ws))) {
				settlePendingSubscribe(ud, topic, token);
				closedWsAbortsT++;
				return null;
			}
			if (denial !== null) {
				// The hook denied, but it may have installed tracked membership
				// (a plugin join) before deciding, and a revocation may have tombstoned
				// this attempt mid-await. Settling blindly here would leave that membership
				// standing: the held branch below defers to a sibling attempt still in
				// flight, so when that sibling's hook denies too, every attempt leaves
				// through this exit and nothing remains to judge the membership.
				if (settleDeniedSubscribe(ud, topic, token, subs.has(topic)) === 'deny-unwind') {
					unwindRevokedMembership(ws, topic);
					runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: ud[WS_PLATFORM] });
				}
				return denial;
			}
			if (subs.has(topic)) {
				// Held is not enough when this attempt was revoked mid-await and
				// its own hook installed the membership (a plugin join): read the
				// provenance, and unwind a grant no live authority backs.
				const heldVerdict = settleHeldSubscribe(ud, topic, token);
				if (heldVerdict === 'ack') {
					confirmServerGrant(subs, topic);
					return null;
				}
				if (heldVerdict === 'deny-unwind') {
					unwindRevokedMembership(ws, topic);
					runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: ud[WS_PLATFORM] });
				}
				return 'FORBIDDEN';
			}
			if (exceedsSubscriptionCap({ held: subs.has(topic), size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
				// The hook admitted the topic and may have set up state for it (a
				// plugin join, whose tap can take the last slot), so it is told.
				if (settleDeniedSubscribe(ud, topic, token, true) === 'deny-unwind') {
					runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: ud[WS_PLATFORM] });
				}
				return 'RATE_LIMITED';
			}
			// Revoked while parked: discard the grant rather than installing it.
			if (!landPendingSubscribe(ws, ud, topic, token)) return 'FORBIDDEN';
			try { ws.subscribe(topic); }
			catch { closedWsAbortsT++; return null; }
			addLogicalSubscription(subs, topic);
			const sharedEntry = resolveSharedTopicOnSubscribeT(topic);
			if (sharedEntry !== undefined) joinCohortT(ws, ws.getUserData(), topic, sharedEntry);
			return null;
		},
		// `opts`, not `options`: the enclosing createTestServer(options) is in scope
		// here, and shadowing it invites a future config read from the caller's
		// object instead.
		async checkSubscribe(ws, topic, opts) {
			// Ordinary callers are trusted server code. Observer-mode callers are
			// fed client-named snapshot topics, so mirror the configured wire
			// alphabet rather than silently accepting a larger topic space.
			if (!isValidWireTopic(topic, opts && opts.requireGrant ? ALLOW_NON_ASCII_TOPICS_T : true)) {
				return 'INVALID_TOPIC';
			}
			// `requireGrant` is the observer-lane mode - "may this connection see
			// what it already holds?" - and it must not be the default, because the
			// ordinary use of this method gates BEFORE a grant exists. Same shared
			// predicate and same precedence as the production runtime: an app
			// asserting its own tenancy boundary against this server must not get
			// the opposite answer from the one production would give.
			const requireGrant = Boolean(opts && opts.requireGrant);
			let observerRequiresMembership = false;
			if (requireGrant) {
				observerRequiresMembership = requiresObserverMembership(handler.subscribe, handler.subscribeBatch);
				let granted;
				try { const ud = ws.getUserData(); granted = membershipUnconfirmed(ud, topic) ? null : ud[WS_SUBSCRIPTIONS]; }
				catch { closedWsAbortsT++; return 'FORBIDDEN'; }
				if (deniesUngrantedObserve(SUBSCRIBE_AUTHZ_T, observerRequiresMembership, granted, topic)) {
					return 'FORBIDDEN';
				}
			}
			const counted = beginSubscribeCheck(ws);
			if (counted === null) {
				noticeSubscribeLoop();
				return 'RATE_LIMITED';
			}
			let denial;
			try { denial = await runUserSubscribeGateT(ws, topic, requireGrant ? 'observer' : 'check'); }
			finally { endSubscribeCheck(counted); }
			if (denial !== null) return denial;
			if (requireGrant) {
				// Re-read after the async hook: a grant revoked inside that await must
				// not produce an allow answer after it is gone.
				let granted;
				try { const ud = ws.getUserData(); granted = membershipUnconfirmed(ud, topic) ? null : ud[WS_SUBSCRIPTIONS]; }
				catch { closedWsAbortsT++; return 'FORBIDDEN'; }
				if (deniesUngrantedObserve(SUBSCRIBE_AUTHZ_T, observerRequiresMembership, granted, topic)) {
					return 'FORBIDDEN';
				}
			}
			return null;
		},
		authorizeWireSubscribe(mode = 'legacy') {
			// Mirror production: arm wire-subscribe authorization at runtime.
			if (mode !== 'legacy' && mode !== 'strict') {
				throw new TypeError("authorizeWireSubscribe mode must be 'legacy' or 'strict'");
			}
			const first = !SUBSCRIBE_AUTHZ_T;
			const tightened = mode === 'strict' && !SUBSCRIBE_AUTHZ_STRICT_T;
			SUBSCRIBE_AUTHZ_T = true;
			if (mode === 'strict') SUBSCRIBE_AUTHZ_STRICT_T = true;
			if (first || tightened) {
				for (const raw of wsConnections) {
					recheckWireSubscriptions(raw, !SUBSCRIBE_AUTHZ_STRICT_T && hasUserSubscribeHookT(),
						(socket, topic) => platform.unsubscribe(socket, topic),
						(topic, ref) => sendDeniedT(raw, topic, ref, 'FORBIDDEN'));
				}
			}
			return SUBSCRIBE_AUTHZ_STRICT_T ? 'strict' : 'legacy';
		},
		unsubscribe(ws, topic) {
			let ud;
			try { ud = ws.getUserData(); }
			catch { closedWsAbortsT++; return false; }
			const subs = ud[WS_SUBSCRIPTIONS];
			// Cancel any subscribe for this topic parked in its authorization await.
			// Taken BEFORE the membership early-return below, because the racing
			// case is precisely "not a member yet" - returning false there without
			// tombstoning is the silent no-op that lets a revoked connection end up
			// subscribed anyway. `true` here is the truthful answer for a revoke
			// that cancelled an in-flight grant.
			const cancelledInFlight = tombstonePendingSubscribe(ud, topic);
			// Release any observer tap derived from this topic, as production does:
			// presence and cursor keep their tap alive across a participant leave
			// and drop it only on socket close, so a revocation that left it in
			// place kept delivering the roster and every peer's cursor position to
			// a client that had just been kicked. Also before the early return -
			// revoking a topic must release its taps whether or not the primary
			// membership is still present.
			releaseDerivedSubscriptions(ws, topic);
			// Withdraw WRITE access with read access, as production does: the
			// `game` lane carries no topic and publishes to whatever binding the
			// connection holds, so a kick that left the binding behind kept the
			// kicked sender publishing into the room.
			if (ud[WS_PUBLISH_GRANT] === topic) ud[WS_PUBLISH_GRANT] = undefined;
			if (!(subs instanceof Set) || !subs.has(topic)) return cancelledInFlight;
			try { ws.unsubscribe(topic); }
			catch { closedWsAbortsT++; return false; }
			removeLogicalSubscription(subs, topic);
			if (sharedTopicsT.has(topic)) leaveCohortT(ws, ws.getUserData(), topic);
			const evictedTopicIds = evictUnsubscribedTopicWireIds(ud, WS_TOPIC_IDS, WS_SUBSCRIPTIONS);
			if (evictedTopicIds.length > 0 && !isClosePending(ws) && ud[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
				sendControlT(ws, wireIdRetireFrame(evictedTopicIds));
			}
			runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: ud[WS_PLATFORM] });
			return true;
		},
		// Client-publish authorization (the `game` lane), mirroring the
		// production platform. grantPublish binds a connection to exactly one
		// topic it may publish to via a topicless `game` frame; the wire handler
		// derives the topic from this binding, so a client can never publish to a
		// room it was not granted. See src/runtime/handler/platform.js for the
		// production contract.
		grantPublish(ws, topic) {
			let ud;
			try { ud = ws.getUserData(); } catch { closedWsAbortsT++; return false; }
			ud[WS_PUBLISH_GRANT] = topic;
			return true;
		},
		revokePublish(ws) {
			let ud;
			try { ud = ws.getUserData(); } catch { return false; }
			if (ud[WS_PUBLISH_GRANT] === undefined) return false;
			ud[WS_PUBLISH_GRANT] = undefined;
			return true;
		},
		publishGrant(ws) {
			let ud;
			try { ud = ws.getUserData(); } catch { return null; }
			return ud[WS_PUBLISH_GRANT] ?? null;
		},
		publishGame(senderWs, topic, event, data, id) {
			if (deliveryAuthorization.deciding) {
				// Membership can change before the enclosing decision finishes.
				const captured = captureGamePublish(senderWs, topic, event, data, id, false);
				captured.epoch = readPublishEpoch(platform, topic, topicEpochValue);
				deliveryAuthorization.deferOperation(() => publishGameToRoom(senderWs, topic, event, data, id, captured));
				return { seq: null, delivered: 0 };
			}
			return publishGameToRoom(senderWs, topic, event, data, id, null);
		},
		batch(messages, options) {
			const operation = deliveryAuthorization.begin();
			try {
				const { entries, onCommit } = snapshotBatchEntries(messages, options, undefined, wsConnections);
				if (deliveryAuthorization.deciding) {
					const captured = entries.map(({ topic, event, message, options: snap }) => {
						const options = snap?.seq === false || snap?.seq === null || snap?.epoch != null
							? snap : { ...snap, epoch: readPublishEpoch(platform, topic, topicEpochValue) };
						return { topic, event, data: message.data, options };
					});
					captureDeferredBodies(captured, ({ topic, event, data }) => envelopeBody(topic, event, data));
					deliveryAuthorization.deferOperation(() => builtinBatch.call(platform, captured, { onCommit }));
					return captured.map(({ topic }) => app.numSubscribers(topic) > 0);
				}
				const bodies = deferredBodies(messages);
				/** @type {unknown[] | null} */
				let commitErrors = null;
				const results = entries.map(({ topic, event, message, options }, i) => {
					const data = message.data;
					let snap = options;
					if (bodies) rememberPreparedBody(snap ??= {}, bodies[i]);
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
					return builtinPublish.call(platform, topic, event, data, snap);
				});
				throwCommitErrors(commitErrors);
				return results;
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		publishBatched(messages, options) {
			const operation = deliveryAuthorization.begin();
			try {
				const onCommit = readCommitHook(options, 'publishBatched');
				if (!Array.isArray(messages) || messages.length === 0) return;
				messages = collapseByCoalesceKey(messages);
				if (messages.length === 0) return;
				const snapshots = snapshotBatchOptions(messages, 'publishBatched');
				if (deliveryAuthorization.deciding) {
					const captured = messages.map(({ topic, event, data }, i) => {
						const snap = snapshots[i];
						const options = snap?.seq === false || snap?.seq === null || snap?.epoch != null
							? snap : { ...snap, epoch: readPublishEpoch(platform, topic, topicEpochValue) };
						return { topic, event, data, options };
					});
					captureDeferredBodies(captured, ({ topic, event, data }) => envelopeBody(topic, event, data));
					const capturedOptions = { compress: options?.compress, onCommit };
					deliveryAuthorization.deferOperation(() => builtinPublishBatched.call(platform, captured, capturedOptions));
					return;
				}
				const events = snapshotBatchedEvents(messages);
				const firstTopic = events[0].topic;
				const bodies = deferredBodies(messages);
				let allSameTopic = true;
				for (let i = 1; i < events.length; i++) {
					if (events[i].topic !== firstTopic) { allSameTopic = false; break; }
				}
				if (!canShareBatchT(events, allSameTopic)) {
					// Slow-path fallback: per-event publish(), but the batch is
					// atomic here too - admitting per event would deliver a prefix
					// and refuse the tail. Each event still charges itself.
					if (egressAccountT.enabled && !admitBatchEgressT(events, null)) return;
					const prepared = prepareBatchPublications(bodies ? messages : events, envelopeBody);
					/** @type {unknown[] | null} */
					let commitErrors = null;
					for (let i = 0; i < prepared.length; i++) {
						const m = prepared[i];
						const snap = snapshots[i];
						const perCommit = snap?.onCommit;
						const per = markAdmitted(snap ? { ...snap } : {}, m.body);
						if (onCommit !== undefined || perCommit !== undefined) {
							if (commitErrors === null) commitErrors = [];
							const errs = commitErrors;
							per.onCommit = (commit) => {
								runBatchEntryCommits(
									perCommit,
									onCommit,
									commit,
									onCommit !== undefined ? { index: i, topic: m.topic, event: m.event, data: m.data, relayed: commit.relayed, seq: commit.seq } : undefined,
									errs
								);
							};
						}
						builtinPublish.call(platform, m.topic, m.event, m.data, per);
					}
					throwCommitErrors(commitErrors);
					return;
				}
				// Egress admission for the whole fast-path batch before anything is
				// stamped, as production: in all-see-all the dispatch topic's
				// native count is the recipient set for every batch topic.
				const recipients = app.numSubscribers(events[0].topic);
				const gateArmed = egressAccountT.enabled;
				let egressTenant = null;
				if (gateArmed) {
					if (allSameTopic) {
						egressTenant = egressTenantForT(firstTopic);
						if (!egressAccountT.admit(firstTopic, egressTenant, events.length, events.length * recipients)) return;
					} else if (!admitBatchEgressT(events, recipients)) return;
				}
				// Serialize the entire frame before advancing any sequence.
				for (let i = 0; i < events.length; i++) {
					const entry = events[i];
					entry.env = bodies ? bodies[i] : envelopeBody(entry.topic, entry.event, entry.data);
				}
				for (let i = 0; i < events.length; i++) {
					const entry = events[i];
					const seq = stampSeq(snapshots[i], topicSeqs, entry.topic);
					entry.epoch = seq === null ? null : snapshots[i]?.epoch ?? readPublishEpoch(platform, entry.topic, topicEpochValue);
					const env = completeSerializedEnvelope(entry.env, seq, snapshots[i]?.jitterMs, entry.epoch);
					entry.env = env;
					entry.seq = seq;
					// One charge per logical publish, envelope-priced with the batch
					// wrapper uncharged - as production.
					chargeEgressT(entry.topic,
						gateArmed ? (allSameTopic ? egressTenant : egressTenantForT(entry.topic)) : null,
						1, recipients, chargeableBytes(env, recipients));
					// A caps-less resuming connection receives these as per-event JSON.
					if (resumeBuffersT.size > 0) captureResumeFrameT(entry.topic, seq, env);
				}
				// Fast-path batch relay (sim): forward the stamped events as one IPC frame,
				// mirroring handler.js's `publish-batched`. Per-message `relay: false` is
				// excluded from the relayed list (a frame from an external pub/sub source
				// already fans out to every process) while local fan-out keeps every event.
				// The slow-path fallback above relays per event through platform.publish.
				let relayedBatch = false;
				if (onPublishT) {
					const relayed = [];
					for (let i = 0; i < events.length; i++) {
						const o = snapshots[i];
						if (!o || o.relay !== false) relayed.push({ topic: events[i].topic, env: events[i].env, seq: events[i].seq, epoch: events[i].epoch });
					}
					if (relayed.length > 0) {
						onPublishT({ kind: 'publishBatched', events: relayed, compress: false });
						relayedBatch = true;
					}
				}
				deliverBatchT(events, allSameTopic);
				/** @type {unknown[] | null} */
				let commitErrors = null;
				for (let i = 0; i < events.length; i++) {
					const o = snapshots[i];
					const perCommit = o?.onCommit;
					if (onCommit === undefined && perCommit === undefined) continue;
					if (commitErrors === null) commitErrors = [];
					const entryRelayed = relayedBatch && (!o || o.relay !== false);
					const seq = events[i].seq;
					runBatchEntryCommits(
						perCommit,
						onCommit,
						perCommit !== undefined ? { relayed: entryRelayed, seq } : undefined,
						onCommit !== undefined ? { index: i, topic: events[i].topic, event: events[i].event, data: events[i].data, relayed: entryRelayed, seq } : undefined,
						commitErrors
					);
				}
				throwCommitErrors(commitErrors);
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		request(ws, event, data, options) {
			return requestSocketT(ws, event, data, options, null);
		},
		// Broadcast-request to every local subscriber of `topic`; partial success
		// (a timed-out / errored / closed socket -> { ok:false, error }). Mirrors
		// the production platform.requestTopic.
		requestTopic(topic, event, data, options) {
			const operation = deliveryAuthorization.begin();
			try {
				const timeoutMs = (options && options.timeoutMs) || 5000;
				const targets = [];
				for (const ws of wsConnections) {
					let ud;
					try { ud = ws.getUserData(); } catch { continue; }
					const subs = ud[WS_SUBSCRIPTIONS];
					if (subs && subs.has(topic)) targets.push(ws);
				}
				return Promise.all(targets.map((ws) =>
					requestSocketT(ws, event, data, { timeoutMs }, topic)
						.then((reply) => ({ ok: true, reply }))
						.catch((err) => ({ ok: false, error: (err && err.message) ? err.message : String(err) }))
				));
			} finally {
				deliveryAuthorization.finish(operation);
			}
		},
		topic(name) {
			if (!_topicHelperCache) _topicHelperCache = createTopicHelperCache(platform.publish);
			return _topicHelperCache(name);
		},
		/**
		 * Current generation of a topic's seq space, mirroring the production
		 * platform. Single worker: every topic shares the one process
		 * generation, so a resume hook comparing this to the client's
		 * presented epoch gap-fills on a match and cold-rehydrates on a
		 * mismatch (a value the live process never issued, e.g. after a
		 * restart).
		 * @param {string} topic
		 * @returns {number}
		 */
		[WS_SYNC_TOPIC_EPOCH](topic, epoch) {
			if (isReplayGenerationEpoch(epoch) && topicEpochValue(topic) !== epoch) overrideTopicEpoch(topic, epoch);
		},
		topicEpoch(topic) {
			return topicEpochValue(topic);
		},
		/** Mirrors production bumpTopicEpoch: mint through the one shared epoch module. */
		bumpTopicEpoch(topic) {
			return mintTopicEpoch(topic);
		},
		/**
		 * Activate or clear a chaos / fault-injection scenario. See
		 * `createChaosState` in `src/runtime/utils.js` for the supported shapes.
		 * Pass `null` to reset; the harness returns to its zero-overhead
		 * fast paths.
		 *
		 * Continuous scenarios (`drop-outbound`, `slow-drain`, `ipc-reorder`)
		 * are stored on the chaos state and consulted on every outbound
		 * frame. The `worker-flap` scenario is a one-shot trigger handled
		 * here directly: it closes every currently-live WS connection with
		 * the configured code/reason and returns; it does NOT change the
		 * continuous chaos state, so an active drop-outbound or
		 * ipc-reorder survives a flap.
		 */
		/**
		 * Live protection posture: `'normal'`, `'elevated'`, or `'siege'`.
		 * Mirrors the production platform getter; read-only.
		 */
		get protection() {
			return postureLevelT();
		},
		get metrics() {
			return ensureBuiltInMetricsT();
		},
		/**
		 * Attach a live metrics registry at runtime, mirroring the production
		 * platform's `setMetrics(registry)`. Replays any pre-attach admission
		 * counters recorded before attachment. Idempotent for the same registry;
		 * replaces an untouched built-in registry; throws if a different
		 * configured registry is already active or if custom metrics were
		 * already registered on the built-in registry.
		 * @param {any} registry
		 */
		setMetrics(registry) {
			validateMetricsRegistry(registry);
			if (activeMetricsT === registry) return;
			if (activeMetricsT != null && !isBuiltInMetricsRegistry(activeMetricsT)) {
				throw new Error('Metrics registry is already configured');
			}
			if (lifecycleT === 'closed') throw new Error('Test server is closed');
			if (activeMetricsT != null && hasBuiltInUserMetrics(activeMetricsT)) {
				throw new Error(
					'Cannot replace the built-in metrics registry after metrics were registered on platform.metrics. ' +
					'Call platform.setMetrics(registry) before registering instruments on platform.metrics, or pass { metrics } to createTestServer().'
				);
			}
			replaceBuiltInMetrics(metricMirrorT, activeMetricsT, () => bindMetricsT(registry));
		},
		/**
		 * The merged metrics document, as production's single-process path
		 * produces it. Uses the built-in registry lazily when none was supplied.
		 *
		 * @returns {Promise<string>}
		 */
		metricsSnapshot() {
			const active = ensureBuiltInMetricsT();
			const samples = readMetricMirror(metricMirrorT);
			if (isBuiltInMetricsRegistry(active)) {
				const custom = readBuiltInCustomSamples(active);
				for (let i = 0; i < custom.length; i++) samples.push(custom[i]);
			}
			return Promise.resolve(mergeSamples(
				[{ worker: 0, samples }],
				{ expected: 1, degraded: false }
			));
		},
		/**
		 * Minimal pressure snapshot mirroring production's shape. This
		 * harness has no live sampler, so the base reason is always `'NONE'`
		 * (an idle worker); the protection posture layers `'CAPACITY'` on
		 * top exactly as the production sampler does. Enough for tests that
		 * assert on `pressure.reason` under a pinned posture.
		 */
		get pressure() {
			const reason = applyCapacityReason('NONE', postureLevelT());
			return Object.defineProperty({
				// Permanently null: the harness fabricates this snapshot and never
				// runs the sampler, so sampled numbers are placeholders rather
				// than a reading. A test asserting on real pressure values needs the
				// production runtime, and this is what says so.
				sampledAt: null,
				stale: false,
				active: reason !== 'NONE',
				value: 0,
				subscriberRatio: 0,
				publishRate: 0,
				memoryMB: 0,
				reason,
				get inflightRequests() { return http.inflightRequests; },
				baseReason: 'NONE',
				get protection() { return postureLevelT(); },
				psi: null,
				cpuThrottle: null,
				maxBufferedBytes: 0,
				backpressuredConnections: 0,
				droppedFrames: 0,
				droppedBytes: 0,
				// LIVE CUMULATIVE totals since server start, not a sampled
				// window: this harness runs no sampler, and event-driven exact
				// totals are what a test asserting on the charge math needs.
				// Production's slice is per sample window; sampledAt above is
				// the field that says which reading you are holding.
				egress: {
					deliveries: egressLiveT.deliveries,
					bytes: egressLiveT.bytes,
					refusedTopic: egressLiveT.refusedTopic,
					refusedTenant: egressLiveT.refusedTenant
				},
				topPublishers: []
			}, 'publishRateFor', NO_SAMPLER_PUBLISH_RATE);
		},
		/**
		 * Test-only seam: move the live protection level on a running
		 * server (parallel to `__chaos`). `get protection()` stays
		 * read-only; this is the mutation path used to drive a transition
		 * under an already-open connection. Pass `null` to clear the
		 * override and fall back to the posture's own level.
		 *
		 * @param {'normal' | 'elevated' | 'siege' | null} level
		 */
		__setProtection(level) {
			forcedLevelT = (level === 'normal' || level === 'elevated' || level === 'siege')
				? level
				: null;
		},
		/**
		 * Test-only seam: move the lifecycle state the readiness route reports on,
		 * without tearing the server down (the returned `close()` also moves it).
		 *
		 * Boolean, because that is the transition a readiness test drives: `true`
		 * is `draining`, `false` puts the instance back in rotation as `ready`.
		 * The `starting` state is not reachable through this seam - it is the boot
		 * window, and the only honest way to observe it is from an `init` hook
		 * while the server is genuinely in it.
		 * @param {boolean} value
		 */
		__setDraining(value) {
			lifecycleT = value === true ? 'draining' : 'ready';
		},
		__chaos(cfg) {
			if (cfg && cfg.scenario === 'worker-flap') {
				const code = typeof cfg.code === 'number' ? cfg.code : 1012;
				const reason = typeof cfg.reason === 'string' ? cfg.reason : 'worker restart';
				// Checked once, here, so a code the wire cannot carry is the
				// caller's TypeError rather than a throw swallowed per socket
				// below, which would leave every connection open.
				closeFrameReason(code, reason);
				// Snapshot first - end() removes the entry from
				// wsConnections via the close handler, which would mutate
				// the Set we are iterating. We use ws.end(code, reason)
				// rather than ws.close() so the client receives a clean
				// close frame with the configured code; ws.close() drops
				// the underlying socket and the client sees 1006 instead.
				const targets = Array.from(wsConnections);
				for (const ws of targets) {
					try { deliveryAuthorization.end(ws, code, reason); } catch {}
				}
				return;
			}
			chaos.set(cfg);
		},
		/**
		 * Sim-only: inject a relayed frame from another worker, mirroring the
		 * production handler's relayPublish / relayPublishBatched. The originating
		 * worker already stamped the per-topic seq into each envelope, so this
		 * re-publishes the pre-built envelope(s) via the app's fan-out with NO
		 * re-stamp and NO re-relay (it never re-enters platform.publish, so the
		 * cross-worker delivery cannot loop). The publishBatched path re-runs the
		 * membership and capability checks against this server's own
		 * subscriber + capability set, so a worker with a different cap profile can
		 * take the slow path even when the originator took the fast path. The in-memory
		 * app models no compressor, so a carried `compress` intent is intentionally a
		 * no-op here (it is threaded through the relay only for IPC-frame-shape parity).
		 *
		 * @param {{ kind?: string, topic?: string, envelope?: string, compress?: boolean,
		 *   seq?: number | null, capability?: string, event?: string, data?: any,
		 *   events?: Array<{ topic: string, env: string }> }} frame
		 */
		__relayReceive(frame) {
			const fanout = deliveryAuthorization.begin();
			try {
				if (!frame) return;
				if (frame.kind === 'coalesced') {
					if (typeof frame.topic !== 'string' || typeof frame.event !== 'string' || typeof frame.key !== 'string' || typeof frame.json !== 'string') return;
					if (app.numSubscribers(frame.topic) === 0) return;
					const data = JSON.parse(frame.json);
					for (const ws of wsConnections) {
						let ud;
						try { ud = ws.getUserData(); } catch { continue; }
						if (!ud?.[WS_SUBSCRIPTIONS]?.has(frame.topic)) continue;
						platform.sendCoalesced(ws, { key: frame.topic + '\0' + frame.key, topic: frame.topic, event: frame.event, data });
					}
					return;
				}
				if (frame.kind === 'publishBatched') {
					const events = frame.events;
					if (!Array.isArray(events) || events.length === 0) return;
					if (typeof events[0].topic !== 'string' || typeof events[0].env !== 'string') return;
					const firstTopic = events[0].topic;
					let allSameTopic = true;
					for (let i = 1; i < events.length; i++) {
						if (events[i].topic !== firstTopic) { allSameTopic = false; break; }
					}
					if (!canShareBatchT(events, allSameTopic)) {
						if (resumeBuffersT.size > 0) for (let i = 0; i < events.length; i++) captureResumeFrameT(events[i].topic, events[i].seq, events[i].env);
						for (let i = 0; i < events.length; i++) publishJsonFanoutT(events[i].topic, events[i].env);
						return;
					}
					if (resumeBuffersT.size > 0) for (let i = 0; i < events.length; i++) captureResumeFrameT(events[i].topic, events[i].seq, events[i].env);
					deliverBatchT(events, allSameTopic);
					return;
				}
				if (typeof frame.topic === 'string' && typeof frame.envelope === 'string' && frame.envelope.length > 0) {
					// Codec-aware relay (mirrors handler/lifecycle.js relayPublish): when the
					// origin carried a registered codec's capability, re-encode binary
					// locally for this server's binary-capable subscribers (stamping the
					// carried origin seq, never re-relaying); otherwise the JSON envelope.
					if (frame.capability !== undefined &&
						platform.relayPublishWire(frame.topic, frame.event, frame.data, frame.capability, frame.seq, frame.compress, frame.epoch)) {
						return;
					}
					if (resumeBuffersT.size > 0) captureResumeFrameT(frame.topic, frame.seq, frame.envelope);
					publishJsonFanoutT(frame.topic, frame.envelope);
				}
			} finally {
				deliveryAuthorization.finish(fanout);
			}
		}
	};
	// Captured at platform construction so internal delegation, deliverReceived,
	// and relay invoke the built-in methods directly, never a caller-installed
	// external-bus wrapper on `platform` (parity with handler/platform.js).
	const builtinPublish = platform.publish;
	const builtinPublishWire = platform.publishWire;
	const builtinPublishWireBatch = platform.publishWireBatch;
	const builtinBatch = platform.batch;
	const builtinPublishBatched = platform.publishBatched;
	const builtinDeliverReceived = platform.deliverReceived;
	const builtinRelayReceive = platform.__relayReceive;
	let nextRequestRefT = 1;

	app.ws(wsPath, {
		maxPayloadLength,
		maxBackpressure: options.maxBackpressure ?? DEFAULT_MAX_BACKPRESSURE,
		closeOnBackpressureLimit: options.closeOnBackpressureLimit === true,
		closeDrainTimeoutMs: options.closeDrainTimeoutMs ?? DEFAULT_CLOSE_DRAIN_TIMEOUT_MS,
		idleTimeout,
		sendPingsAutomatically: true,

		upgrade(res, req, context) {
			// Ahead of every capacity answer below, as production does it: a
			// handshake whose Transfer-Encoding names anything but chunked is
			// refused under its own reason before any other door is consulted.
			if (scanRawFraming(req.rawHeaders) !== null) {
				mUpgradeRejectedT?.inc({ reason: 'ambiguous_framing' });
				res.cork(() => {
					res.writeStatus('400 Bad Request');
					res.writeHeader('content-type', 'text/plain');
					res.end('Bad Request');
				});
				return;
			}

			// Mirrors production: the handshake itself, its target included, also
			// ahead of every capacity answer, read off the raw header lines.
			const handshakeRefusal = invalidRequestTarget(req.getUrl(), req.getQuery())
				? 400
				: webSocketHandshakeRefusal(readRawHandshake(req.rawHeaders));
			if (handshakeRefusal !== null) {
				mUpgradeRejectedT?.inc({ reason: 'malformed_handshake' });
				res.cork(() => {
					if (handshakeRefusal === 426) {
						res.writeStatus('426 Upgrade Required');
						res.writeHeader('upgrade', 'websocket');
						res.writeHeader('connection', 'Upgrade');
						res.writeHeader('sec-websocket-version', WEBSOCKET_VERSION);
						res.writeHeader('content-type', 'text/plain');
						res.end('Upgrade Required');
					} else {
						res.writeStatus('400 Bad Request');
						res.writeHeader('content-type', 'text/plain');
						res.end('Bad Request');
					}
				});
				return;
			}

			// Cursor-only upgrade lane (the worker's second WebSocket).
			// Mirrors the production handler: route through the reserved
			// cursor sub-budget only when a lane is configured.
			const cursorLaneEnabled = admission.cursorMaxConcurrent > 0;
			const isCursor = cursorLaneEnabled && isCursorLaneUpgrade(req.getHeader('sec-websocket-protocol'));

			// A validated WebSocket handshake always receives a retry response.
			// Browser navigation is handled by the separate HTTP route. Every
			// refused lane uses the posture-widened Retry-After, room or no room.
			const refusalRetryAfter = () => {
				const lvl = postureLevelT();
				const spread = lvl === 'siege' ? 1.5 : lvl === 'elevated' ? 1.0 : 0.5;
				return WAITING_ROOM !== null
					? WAITING_ROOM.jitteredRetryAfter(spread)
					: jitterRetryAfter(REFUSAL_RETRY_AFTER_SECONDS, spread);
			};
			const serveUpgradeRefusal = () => {
				const retryAfter = refusalRetryAfter();
				res.cork(() => {
					res.writeStatus('503 Service Unavailable');
					res.writeHeader('content-type', 'text/plain');
					res.writeHeader('retry-after', String(retryAfter));
					res.end('Server is at upgrade capacity, please retry');
				});
			};

			// Siege refuses every NEW upgrade at static-serve cost even while the
			// gate has free slots - no slot is acquired, so an existing connection
			// is never touched. Counted as an over-capacity reject so an auto
			// posture stays escalated.
			if (postureLevelT() === 'siege') {
				if (activePostureT !== null) activePostureT.recordCapacityReject();
				mUpgradeRejectedT?.inc({ reason: 'siege' });
				serveUpgradeRefusal();
				return;
			}

			// Pre-upgrade soft filter: cap concurrent in-flight upgrades.
			// Crossed requests get a fast 503 before any per-request work,
			// matching handler.js's wiring exactly. A cursor-lane upgrade is
			// admitted through its reserved sub-budget so it cannot starve
			// main-WS admission; a saturated cursor lane still counts as an
			// over-capacity reject.
			const handshakeAcquired = isCursor ? admission.tryAcquireCursor() : admission.tryAcquire();
			if (!handshakeAcquired) {
				if (activePostureT !== null) activePostureT.recordCapacityReject();
				if (!isCursor) admission.noteCapacityRejection();
				mUpgradeRejectedT?.inc({ reason: isCursor ? 'cursor_lane' : 'over_capacity' });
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
				gConnectionHeadroomT?.set(admission.connectionHeadroom);
			}
			function releaseInFlight() {
				if (!inFlightReleased) {
					inFlightReleased = true;
					if (isCursor) admission.releaseCursorInFlight();
					else admission.release();
				}
				releaseConnectionPermit();
			}
			function rejectDeferredOverflow() {
				if (activePostureT !== null) activePostureT.recordCapacityReject();
				mUpgradeRejectedT?.inc({ reason: 'deferred_overflow' });
				mUpgradeDeferredRejectedT?.inc();
				releaseInFlight();
				serveUpgradeRefusal();
			}

			if (!admission.tryAcquireConnection()) {

				if (activePostureT !== null) activePostureT.recordCapacityReject();
				mUpgradeRejectedT?.inc({ reason: 'connection_capacity' });
				releaseInFlight();
				serveUpgradeRefusal();
				return;
			}
			connectionPermitHeld = admission.maxConnections > 0;
			gConnectionHeadroomT?.set(admission.connectionHeadroom);

			// Repeated header lines are merged per header class, and a repeated
			// framing / identity header refuses the upgrade - the production
			// wiring exactly, since an app verifying its handshake against this
			// mirror must not see an ambiguity the real server rejects.
			/** @type {Record<string, string>} */
			const headers = {};
			const ambiguousUpgradeHeader = collectRequestHeaders(req.rawHeaders, headers);
			if (ambiguousUpgradeHeader !== null) {
				// A repeated header, or a framing header sent empty or twice,
				// which only the whole header set shows; the reason tells them
				// apart as production's does.
				if (isFramingHeader(ambiguousUpgradeHeader)) mUpgradeRejectedT?.inc({ reason: 'ambiguous_framing' });
				else mUpgradeRejectedT?.inc({ reason: 'duplicate_header' });
				res.cork(() => {
					res.writeStatus('400 Bad Request');
					res.writeHeader('content-type', 'text/plain');
					res.end('Bad Request');
				});
				releaseInFlight();
				return;
			}
			const secKey = req.getHeader('sec-websocket-key');
			const secProtocol = req.getHeader('sec-websocket-protocol');
			const secExtensions = req.getHeader('sec-websocket-extensions');
			const upgradeWithConnectionPermit = (userData) => {
				const previous = pendingUpgrade;
				pendingUpgrade = { requestId: wsRequestId, permit: connectionPermitHeld };
				try {
					res.upgrade(userData, secKey, secProtocol, secExtensions, context);
				} finally {
					// When the transport refuses or throws before open, the
					// caller's releaseInFlight still owns the permit.
					if (pendingUpgrade === null) connectionPermitHeld = false;
					pendingUpgrade = previous;
				}
			};
			const query = req.getQuery();
			const url = query ? req.getUrl() + '?' + query : req.getUrl();
			const clientIp = canonicalizeAddress(new TextDecoder().decode(res.getRemoteAddressAsText()));

			if (tryAcquireAddress !== null) {
				const key = tryAcquireAddress(clientIp);
				if (key === null) {
					activePostureT?.recordRateLimitReject();
					mUpgradeRejectedT?.inc({ reason: 'ip_rate_limit' });
					releaseInFlight();
					res.cork(() => {
						res.writeStatus('429 Too Many Requests');
						res.writeHeader('content-type', 'text/plain');
						res.end('Too many upgrade requests');
					});
					return;
				}
				connectionPermitHeld = key;
			}

			const wsRequestId = resolveRequestId(headers['x-request-id']) || randomUuid();

			if (!handler.upgrade) {
				let fastPathAborted = false;
				if (ADMISSION_PER_TICK_BUDGET > 0) {
					res.onAborted(() => { fastPathAborted = true; releaseInFlight(); });
				}
				const pacingOutcome = admission.admit(() => {
					if (fastPathAborted) return;
					try {
						res.cork(() => {
							upgradeWithConnectionPermit({ remoteAddress: clientIp });
						});
						mUpgradeAdmittedT?.inc();
					} finally {
						// Also releases both permits if the native upgrade throws.
						releaseInFlight();
					}
				});
				if (pacingOutcome === null) rejectDeferredOverflow();
				return;
			}

			let aborted = false;
			/** @type {{ cancelResponse?: (() => void) | null }} */
			const refusalRead = {};
			res.onAborted(() => { aborted = true; refusalRead.cancelResponse?.(); releaseInFlight(); });

			const cookies = parseCookies(headers['cookie']);
			// A synchronous throw must take the same path as an async rejection:
			// without the wrap it would escape the upgrade callback before the
			// catch below exists, serving no response and leaking the in-flight
			// slot (releaseInFlight would never run).
			let upgradeHookResult;
			try {
				upgradeHookResult = handler.upgrade({ headers, cookies, url, remoteAddress: clientIp, requestId: wsRequestId });
			} catch (err) {
				upgradeHookResult = Promise.reject(err);
			}
			Promise.resolve(upgradeHookResult)
				.then((result) => {
					if (aborted) { discardUpgradeRefusal(result); releaseInFlight(); return; }
					const refusal = upgradeRefusalResponse(result);
					if (refusal !== null) {
						return readUpgradeRefusal(refusal, refusalRead).then((answer) => {
							if (!aborted) {
								mUpgradeRejectedT?.inc({ reason: 'auth_rejected' });
								res.writeRefusal(answer);
							}
							releaseInFlight();
						});
					}
					const wrapped = isUpgradeResponse(result);
					let userData = wrapped ? result.userData : result;
					// Only an object accepts, as in production; see realtime.js.
					if (!userData) {
						if (userData !== false) reportEmptyUpgradeAnswer(handler.upgrade, userData);
						mUpgradeRejectedT?.inc({ reason: 'auth_rejected' });
						res.cork(() => {
							res.writeStatus('401 Unauthorized');
							res.writeHeader('content-type', 'text/plain');
							res.end('Unauthorized');
						});
						releaseInFlight();
						return;
					}
					let responseHeaders = null;
					if (wrapped) {
						responseHeaders = result.headers;
						// Same shared guard as the production runtime, with the same
						// consequence: throwing here takes the hook-error path below
						// (500, no 101). The sentinel is duck-typed, so an app can
						// reach this with headers upgradeResponse() never validated -
						// by mutating a helper result, or by building the shape by
						// hand. Without this check an app could verify its handshake
						// against this server, see a clean pass, and ship a
						// splittable header to production.
						//
						// Validated as a SNAPSHOT that is also what gets written, for
						// the same reason as production: the object is the app's and
						// admission may defer the write, so checking the live object
						// and writing it later leaves a mutation window.
						responseHeaders = snapshotUpgradeHeaders(responseHeaders);
						// Same one-shot Cloudflare advisory production gives, so an app
						// developing against this server is not told a different story.
						if (responseHeaders) warnSetCookieOnUpgradeOnce(responseHeaders);
					}
					userData = copyUpgradeUserData(userData);
					if (!userData.remoteAddress) userData.remoteAddress = clientIp;
					const pacingOutcome = admission.admit(() => {
						if (aborted) { releaseInFlight(); return; }
						try {
							res.cork(() => {
								if (responseHeaders) {
									// Status line first, as the family dispatch writes it:
									// the upgrade must answer 101, never an implicit 200, or
									// spec-compliant WebSocket clients reject the handshake.
									res.writeStatus('101 Switching Protocols');
									for (const [hk, hv] of Object.entries(responseHeaders)) {
										if (Array.isArray(hv)) {
											// Index the trusted snapshot; never invoke an
											// app-controlled Symbol.iterator at the wire sink.
											for (let i = 0; i < hv.length; i++) res.writeHeader(hk, hv[i]);
										} else {
											res.writeHeader(hk, hv);
										}
									}
								}
								upgradeWithConnectionPermit(userData);
							});
							mUpgradeAdmittedT?.inc();
						} finally {
							// The deferred drain catches native throws outside this
							// promise chain, so release locally as well.
							releaseInFlight();
						}
					});
					// No request reads are needed after the upgrade dispatch ends.
					if (pacingOutcome === null) rejectDeferredOverflow();
				})
				.catch((err) => {
					// Say WHY, as the production handler does. This path now also
					// carries the upgrade-response header validation failures, whose
					// whole point is naming the offending header - discarding that on
					// the surface an app uses to debug its handshake leaves it with a
					// bare 500 and nothing to go on.
					emitOperationalEvent({
						source: 'svelte-adapter-ws',
						component: 'runtime.websocket-upgrade',
						event: 'runtime.websocket-upgrade.failed',
						severity: 'error',
						dataClass: 'application',
						message: 'The WebSocket upgrade hook failed.',
						attributes: { requestId: wsRequestId, error: diagnosticError(err) }
					});
					if (!aborted) {
						mUpgradeRejectedT?.inc({ reason: 'hook_error' });
						res.cork(() => {
							res.writeStatus('500 Internal Server Error');
							res.writeHeader('content-type', 'text/plain');
							res.writeHeader('x-request-id', wsRequestId);
							res.end('Internal Server Error');
						});
					}
					releaseInFlight();
				});
		},

		open(ws) {
			if (connectionPermits) {
				const permitRestored = Boolean(pendingUpgrade?.permit);
				fatal(permitRestored, 'ws.connection-permit-carrier', null);
				if (!permitRestored) return;
			}
			const carriedRequestId = pendingUpgrade?.requestId;
			assert(typeof carriedRequestId === 'string', 'ws.request-id-carry', null);
			let openContext;
			try {
				guardSocketTopics(ws);
				const userData = ws.getUserData();
				// Same reason as the production handler: claim the slots as own
				// properties before anything writes one, so an accessor on the
				// prototype chain cannot swallow the write.
				declareConnectionSlots(userData);
				userData[WS_SUBSCRIPTIONS] = createUnaccountedSubscriptionRegistry();
				const wsPlatform = Object.create(platform);
				wsPlatform.requestId = typeof carriedRequestId === 'string' ? carriedRequestId : randomUuid();
				Object.defineProperty(wsPlatform, 'connectionTraceContext', { value: null });
				userData[WS_PLATFORM] = wsPlatform;
				// Attribution parity with the production handler: resolved once, before
				// the app open hook, fail-closed. A test server that admitted what
				// production refuses would certify a resolver production closes on.
				try {
					installAttribution(handler.attribution === false ? null : handler.attribution, userData);
				} catch (err) {
					failedOpenConnections.add(ws);
					reportAttributionFailureT(wsPlatform.requestId, err);
					try { ws.end(1008, 'Attribution failed'); } catch { /* native side already gone */ }
					return;
				}
				openContext = createOpenContext(handler, userData[WS_PLATFORM], ws);
				const sessionId = randomUuid();
				userData[WS_SESSION_ID] = sessionId;
				if (closeHookRegisteredT) {
					userData[WS_STATS] = {
						openedAt: monotonicNow(),
						messagesIn: 0,
						messagesOut: 0,
						bytesIn: 0,
						bytesOut: 0
					};
				}
				wsConnections.add(ws);
				const welcome = '{"type":"welcome","wireRevision":' + WIRE_REVISION + ',"sessionId":"' + sessionId + '","maxPayloadLength":' + maxPayloadLength + '}';
				sendControlT(ws, welcome);
				// Until setup succeeds the handshake owns the permit. A refusal
				// or exception still releases it in the upgrade finally block.
				if (!wsConnections.has(ws)) return;
				if (connectionPermits) connectionPermits.set(ws, pendingUpgrade.permit);
				pendingUpgrade = null;
			} catch (err) {
				failedOpenConnections.add(ws);
				wsConnections.delete(ws);
				emitOperationalEvent({
					source: 'svelte-adapter-ws',
					component: 'runtime.websocket-open',
					event: 'runtime.websocket-open.failed',
					severity: 'error',
					dataClass: 'application',
					message: 'Connection setup failed after the upgrade completed.',
					attributes: { requestId: carriedRequestId, error: diagnosticError(err) }
				});
				try { ws.end(1011, 'Connection setup failed'); } catch { /* already closed */ }
				return;
			}
			firstMessage?.schedule(ws, null);
			if (handler.open) runOpenHook(handler, ws, openContext);
			for (const resolve of connectionWaiters) resolve(undefined);
			connectionWaiters = [];
		},

		async message(ws, raw, isBinary) {
			if (firstMessage?.size) firstMessage.cancel(ws);
			// The in-memory transport delivers an ArrayBuffer. Use the same byte
			// view and UTF-8 conversion for control frames as a live socket.
			const message = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
			bumpInT(ws, message);
			// Binary ingress (client->server 0x03), mirroring the production
			// handler: an ingress-capable connection's id-addressed binary frames
			// decode and route here ahead of the JSON control block and the app
			// hook. Only an actual 0x03 frame pays the cap lookup.
			if (isBinary && message[0] === WIRE_CLOCK_SYNC_TAG && ws.getUserData()[WS_CAPS]?.has(LIVENESS_CAP)) {
				const reply = clockReply(message);
				if (reply) sendControlT(ws, reply);
				return;
			}
			if (isBinary && message[0] === 0x03) {
				const iud = ws.getUserData();
				const icaps = iud[WS_CAPS];
				if (icaps !== undefined && icaps.has(WIRE_INGRESS_CAP)) {
					await runAdmittedMessageWork(messageAdmission, ws, { data: message, platform: iud[WS_PLATFORM] }, runIngressApplicationWorkT, rejectApplicationMessageT);
					return;
				}
			}
			// Oversized control-shaped frame: reject explicitly instead of a
			// silent fall-through. Mirrors handler.js + vite.js.
			if (!isBinary && message.byteLength >= 8192 &&
				isControlFramePrefix(message)) {
				// Count the reject bytes into the connection's outbound total, matching
				// handler.js so the mock and the real handler agree on a close hook's
				// byte accounting.
				sendControlT(ws, controlFrameTooLargeFrame(message.byteLength));
				return;
			}
			// Handle subscribe/unsubscribe from client store.
			//
			// `msg` is hoisted to outer scope so it can be forwarded to the
			// user handler in the fall-through delegation below. When the
			// prefix matched and JSON.parse produced an object that did NOT
			// match any known control type, the parsed value reaches plugin-
			// layer dispatchers (e.g. svelte-realtime's `onJsonMessage`)
			// directly, so they don't re-run TextDecoder + JSON.parse on
			// every frame. Mirrors handler.js + vite.js.
			/** @type {any} */
			let msg;
			if (!isBinary && message.byteLength < 8192) {
				const bytes = message;
				if (isControlFramePrefix(bytes)) {
					try {
						msg = JSON.parse(message.toString());
					} catch { msg = undefined; }
					if (!carriesPreParsedEnvelope(msg)) msg = undefined;
					// A control callback that throws must never redeliver the frame as application data.
					if (msg !== undefined) {
						if (msg.type === 'subscribe' && typeof msg.topic === 'string') {
							const ref = hasRefT(msg.ref) ? msg.ref : null;
							// A recovery a whole-session resume frame deferred to this topic is taken
							// by this frame, so a refused subscribe leaves nothing behind, except that a
							// refusal asking for a retry hands it back below (returnDeferredRecover). It
							// rides as the `recover` the frame did not carry only when the frame has a
							// ref to hear the answer and no `recover` field.
							const _kept = takeDeferredRecover(ws.getUserData(), msg.topic);
							const _recover = msg.recover !== undefined ? msg.recover : (ref !== null ? _kept : undefined);
							// A recover subscribe without a ref is refused loudly and
							// FIRST, as production refuses it: every denial on this
							// path, the topic checks included, is silent without a
							// ref, and a history request must not die silently.
							if (deniesRefLessRecover({ hasResumeHook: handler.resume, recover: msg.recover, ref })) {
								sendControlT(ws, recoverRequiresRefFrame(msg.topic));
								return;
							}
							if (!isValidWireTopic(msg.topic, ALLOW_NON_ASCII_TOPICS_T)) {
								sendDeniedT(ws, msg.topic, ref, 'INVALID_TOPIC');
								return;
							}
							if (deniesWireSystemTopicSubscribe({ allowSystem: ALLOW_SYSTEM_TOPIC_SUBSCRIBE_T, topic: msg.topic })) {
								sendDeniedT(ws, msg.topic, ref, 'INVALID_TOPIC');
								return;
							}
							const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
							// Mirror production: a missing or wrong-shape subs Set is
							// a framework invariant violation. Asserting here makes
							// the test harness fail the same way the production
							// handler does instead of silently bypassing the cap.
							assert(subs instanceof Set, 'subs.shape', null);
							const isNew = !subs.has(msg.topic);
							if (exceedsSubscriptionCap({ held: !isNew, size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
								returnDeferredRecover(msg.topic, _kept, 'RATE_LIMITED');
								sendDeniedT(ws, msg.topic, ref, 'RATE_LIMITED');
								return;
							}
							// Wire-subscribe authorization (mirror): a client may only
							// (re)subscribe to a topic the server already authorized for
							// this connection, unless the app ships its own subscribe hook.
							// The plugin-owned carve-out belongs on BOTH spellings. It was
							// on the batch path only, so the same client, server and topic
							// got opposite answers depending on how many topics happened to
							// be pending when the client flushed - src/client.js sends a
							// single `subscribe` frame when exactly one is queued, so a
							// documented group join worked or failed on microtask
							// coalescing. Safe here for the same reason as production: the
							// landing re-check below re-tests real membership.
							if (deniesWireSubscribePreHook({ armed: SUBSCRIBE_AUTHZ_T, hasUserHook: hasUserSubscribeHookT() && !SUBSCRIBE_AUTHZ_STRICT_T, held: subs.has(msg.topic) && !membershipUnconfirmed(ws.getUserData(), msg.topic), topic: msg.topic })) {
								sendDeniedT(ws, msg.topic, ref, 'FORBIDDEN');
								return;
							}
							// Track the in-flight subscribe, exactly as production does: a
							// revocation (platform.unsubscribe) landing during the hook
							// await cannot remove a subscription that does not exist yet,
							// so it tombstones this topic in the connection's
							// pending-subscribe set and the landing below discards the
							// grant. platform.unsubscribe already tombstones here, so
							// without this the tombstone was a guaranteed no-op for every
							// client-driven subscribe - the attacker-controlled path.
							const pendingUd = ws.getUserData();
							// In-flight authorization is bounded before it begins, the
							// same bound production's wire lane applies: pending attempts
							// are live hook work the landed cap cannot see.
							if (exceedsPendingSubscribeCap({ pending: pendingSubscribeTotal(pendingUd), max: MAX_PENDING_SUBSCRIBES_PER_CONNECTION })) {
								returnDeferredRecover(msg.topic, _kept, 'RATE_LIMITED');
								sendDeniedT(ws, msg.topic, ref, 'RATE_LIMITED');
								return;
							}
							const pendingToken = beginPendingSubscribe(pendingUd, msg.topic, subs.has(msg.topic));
							const stopClosedSubscribe = () => {
								if (wsConnections.has(ws) && !isClosePending(ws) && !isSettledSubscriptionRegistry(subs)) return false;
								settlePendingSubscribe(pendingUd, msg.topic, pendingToken);
								return true;
							};
							const denial = await runUserSubscribeGateT(ws, msg.topic, 'wire');
							if (stopClosedSubscribe()) return;
							if (denial !== null) {
								// The hook denied, but it may have installed tracked membership
								// (a plugin join) before deciding, and a revocation may have tombstoned
								// this attempt mid-await. Settling blindly here would leave that membership
								// standing: the held branch below defers to a sibling attempt still in
								// flight, so when that sibling's hook denies too, every attempt leaves
								// through this exit and nothing remains to judge the membership.
								if (settleDeniedSubscribe(pendingUd, msg.topic, pendingToken, subs.has(msg.topic)) === 'deny-unwind') {
									unwindRevokedMembership(ws, msg.topic);
									runUnsubscribeHook(handler.unsubscribe, ws, msg.topic, { platform: pendingUd[WS_PLATFORM] });
								}
								returnDeferredRecover(msg.topic, _kept, denial);
								sendDeniedT(ws, msg.topic, ref, denial);
								return;
							}
							// Mirrors production: a client that asked to recover from an
							// offset is not caught up merely because something else
							// installed live membership during the await, since a
							// re-grant carries no HISTORY. Fall through to the recover
							// lane, which acks through its own already-subscribed branch.
							const _wantsRecoverT = wantsRecover({ hasResumeHook: handler.resume, recover: _recover });
							if (subs.has(msg.topic) && deniesWireSubscribeLanding({ armed: SUBSCRIBE_AUTHZ_T, hasUserHook: hasUserSubscribeHookT() && !SUBSCRIBE_AUTHZ_STRICT_T, held: subs.has(msg.topic) && heldSubscribeIsAuthorized(pendingUd, msg.topic, pendingToken), topic: msg.topic })) {
								if (settleDeniedSubscribe(pendingUd, msg.topic, pendingToken, subs.has(msg.topic)) === 'deny-unwind') {
									unwindRevokedMembership(ws, msg.topic);
									runUnsubscribeHook(handler.unsubscribe, ws, msg.topic, { platform: pendingUd[WS_PLATFORM] });
								}
								sendDeniedT(ws, msg.topic, ref, 'FORBIDDEN');
								return;
							}
							if (subs.has(msg.topic) && !_wantsRecoverT) {
								// Held is not enough: the membership may have been installed
								// mid-await by THIS attempt's own hook after a revocation
								// tombstoned it. settleHeldSubscribe reads the provenance -
								// ack a surviving attempt or a fresh post-revoke grant, deny
								// a revoked one, unwinding hook-installed membership when no
								// live authority backs it. Mirrors runtime/handler.js.
								const heldVerdict = settleHeldSubscribe(pendingUd, msg.topic, pendingToken);
								if (heldVerdict === 'ack') {
									sendSubscribedT(ws, msg.topic, ref);
									return;
								}
								if (heldVerdict === 'deny-unwind') {
									unwindRevokedMembership(ws, msg.topic);
									runUnsubscribeHook(handler.unsubscribe, ws, msg.topic, { platform: pendingUd[WS_PLATFORM] });
								}
								sendDeniedT(ws, msg.topic, ref, 'FORBIDDEN');
								return;
							}
							if (exceedsSubscriptionCap({ held: subs.has(msg.topic), size: subs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
								// The hook admitted the topic and may have set up state for it (a
								// plugin join, whose tap can take the last slot), so it is told.
								if (settleDeniedSubscribe(pendingUd, msg.topic, pendingToken, true) === 'deny-unwind') {
									runUnsubscribeHook(handler.unsubscribe, ws, msg.topic, { platform: pendingUd[WS_PLATFORM] });
								}
								returnDeferredRecover(msg.topic, _kept, 'RATE_LIMITED');
								sendDeniedT(ws, msg.topic, ref, 'RATE_LIMITED');
								return;
							}
							// Resume-on-subscribe (mirror): gap-fill via the resume hook before
							// subscribing to live, so __replay frames precede the first live frame.
							//
							// GUARDED, as production is: this call serves the topic's
							// replay HISTORY, and the tombstone below refuses the
							// subscription only afterwards - by which time the messages
							// have gone out. Membership first, epoch only when the socket
							// does not hold the topic, so a revoke-then-re-grant inside
							// one await window is still served.
							const _recoverRevokedT = recoverIsRevoked({
								held: subs instanceof Set && subs.has(msg.topic) && heldLandingWouldAck(pendingUd, msg.topic, pendingToken),
								wireAuthz: SUBSCRIBE_AUTHZ_T && (SUBSCRIBE_AUTHZ_STRICT_T || !hasUserSubscribeHookT()),
								cancelled: isPendingSubscribeCancelled(pendingUd, msg.topic, pendingToken),
								topic: msg.topic
							});
							let _cap = null;
							let _covered;
							if (_recoverRevokedT && _wantsRecoverT) {
								if (settleDeniedSubscribe(pendingUd, msg.topic, pendingToken, true) === 'deny-unwind') {
									unwindRevokedMembership(ws, msg.topic);
									runUnsubscribeHook(handler.unsubscribe, ws, msg.topic, { platform: pendingUd[WS_PLATFORM] });
								}
								sendDeniedT(ws, msg.topic, ref, 'FORBIDDEN');
								return;
							}
							if (!_recoverRevokedT && _wantsRecoverT) {
								const _rEpochs = Number.isInteger(_recover.epoch) ? { [msg.topic]: _recover.epoch } : undefined;
								_cap = beginResumeCaptureT([msg.topic], ws);
								try {
									_covered = await handler.resume(ws, { sessionId: ws.getUserData()[WS_SESSION_ID], lastSeenSeqs: { [msg.topic]: _recover.offset }, lastSeenEpochs: _rEpochs, platform: ws.getUserData()[WS_PLATFORM] });
								} catch (err) { reportRecoverHookError(err); }
								if (stopClosedSubscribe()) {
									if (_cap) discardResumeCaptureT(_cap);
									return;
								}
								if (subs.has(msg.topic) && deniesWireSubscribeLanding({ armed: SUBSCRIBE_AUTHZ_T, hasUserHook: hasUserSubscribeHookT() && !SUBSCRIBE_AUTHZ_STRICT_T, held: subs.has(msg.topic) && heldSubscribeIsAuthorized(pendingUd, msg.topic, pendingToken), topic: msg.topic })) {
									if (settleDeniedSubscribe(pendingUd, msg.topic, pendingToken, subs.has(msg.topic)) === 'deny-unwind') {
										unwindRevokedMembership(ws, msg.topic);
										runUnsubscribeHook(handler.unsubscribe, ws, msg.topic, { platform: pendingUd[WS_PLATFORM] });
									}
									discardResumeCaptureT(_cap);
									sendDeniedT(ws, msg.topic, ref, 'FORBIDDEN');
									return;
								}
								if (subs.has(msg.topic)) {
									const heldVerdictR = settleHeldSubscribe(pendingUd, msg.topic, pendingToken);
									if (heldVerdictR === 'ack') { discardResumeCaptureT(_cap); sendSubscribedT(ws, msg.topic, ref); return; }
									// Revoked mid-await; the replay went out, but a grant
									// installed by the revoked attempt's own hook must not stand.
									if (heldVerdictR === 'deny-unwind') {
										unwindRevokedMembership(ws, msg.topic);
										runUnsubscribeHook(handler.unsubscribe, ws, msg.topic, { platform: pendingUd[WS_PLATFORM] });
									}
									discardResumeCaptureT(_cap);
									sendDeniedT(ws, msg.topic, ref, 'FORBIDDEN');
									return;
								}
							}
							// Revocation tombstone: a platform.unsubscribe that landed during
							// the gate / resume awaits cancelled this pending subscribe -
							// discard the grant rather than subscribing, and answer the
							// client's ref'd frame with a denial so its awaited subscribe
							// resolves truthfully.
							// Re-check the server-grant gate against the CURRENT grant set,
							// not the reading taken before the awaits: the tombstone above
							// fires only for revocation paths that bump the epoch. Mirrors
							// the production landing in runtime/handler.js. Not applied to
							// the platform.subscribe helper above, which is the trusted
							// server-side path that MINTS grants - a grant check there would
							// refuse every server-initiated subscribe.
							const allowed = !deniesWireSubscribeLanding({ armed: SUBSCRIBE_AUTHZ_T, hasUserHook: hasUserSubscribeHookT() && !SUBSCRIBE_AUTHZ_STRICT_T, held: subs.has(msg.topic), topic: msg.topic });
							if (!landPendingSubscribe(ws, pendingUd, msg.topic, pendingToken, allowed)) {
								if (_cap) discardResumeCaptureT(_cap);
								sendDeniedT(ws, msg.topic, ref, 'FORBIDDEN');
								return;
							}
							try { ws.subscribe(msg.topic); }
							catch { if (_cap) discardResumeCaptureT(_cap); closedWsAbortsT++; return; }
							addWireSubscription(subs, msg.topic, ref, SUBSCRIBE_AUTHZ_T);
							if (_cap) flushResumeTopicT(_cap, msg.topic, coveredSeqForT(_covered, msg.topic));
							if (!wsConnections.has(ws) || isSettledSubscriptionRegistry(subs)) return;
							const sharedEntry = resolveSharedTopicOnSubscribeT(msg.topic);
							if (sharedEntry !== undefined) joinCohortT(ws, ws.getUserData(), msg.topic, sharedEntry);
							sendSubscribedT(ws, msg.topic, ref);
							return;
						}
						if ((msg.type === 'unsubscribe' && typeof msg.topic === 'string') ||
							(msg.type === 'unsubscribe-batch' && Array.isArray(msg.topics))) {
							const udWireUnsub = ws.getUserData();
							let retiredIds = null;
							const topics = msg.type === 'unsubscribe-batch' ? msg.topics : [msg.topic];
							for (let i = 0; i < Math.min(topics.length, 256); i++) {
								if (!wsConnections.has(ws) || isSubscriptionSettled(ws)) break;
								const topic = topics[i];
								if (typeof topic !== 'string') continue;
								// Same TOCTOU as platform.unsubscribe: a subscribe for this topic may
								// still be parked in the app's authorization hook, so the membership
								// does not exist yet and removing it is a no-op.
								tombstonePendingSubscribe(ws.getUserData(), topic);
								// The observer taps are authority derived from the base topic: a
								// client-driven revocation must release them just like
								// platform.unsubscribe does, or leaving `room` removes the base
								// membership while `__cursor:room` / `__presence:room` keeps
								// delivering private fan-out (and cursor keeps accepting writes).
								releaseDerivedSubscriptions(ws, topic);
								ws.unsubscribe(topic);
								const wireSubs = ws.getUserData()[WS_SUBSCRIPTIONS];
								if (wireSubs) removeLogicalSubscription(wireSubs, topic);
								// Read access gone means write access gone, as production and the
								// platform.unsubscribe above both do.
								if (udWireUnsub[WS_PUBLISH_GRANT] === topic) udWireUnsub[WS_PUBLISH_GRANT] = undefined;
								const sharedEntry = sharedTopicsT.get(topic);
								if (sharedEntry !== undefined) {
									const retired = leaveCohortT(ws, udWireUnsub, topic, sharedEntry, true);
									if (retired !== undefined) (retiredIds ??= []).push(retired);
								}
								runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: udWireUnsub[WS_PLATFORM] });
							}
							const evicted = evictUnsubscribedTopicWireIds(udWireUnsub, WS_TOPIC_IDS, WS_SUBSCRIPTIONS);
							if (evicted.length > 0) {
								if (retiredIds === null) retiredIds = evicted;
								else for (const id of evicted) retiredIds.push(id);
							}
							if (retiredIds?.length && wsConnections.has(ws) && !isClosePending(ws) && !isSettledSubscriptionRegistry(udWireUnsub[WS_SUBSCRIPTIONS]) && udWireUnsub[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
								sendControlT(ws, wireIdRetireFrame(retiredIds));
							}
							return;
						}
						if (msg.type === 'hello' && Array.isArray(msg.caps)) {
							if (incompatibleHello(msg)) {
								try { ws.end(1008, 'Incompatible wire revision'); } catch { /* closing */ }
								return;
							}
							const helloUd = ws.getUserData();
							if (!allowHelloFrame(helloUd, monotonicNow())) return;
							const caps = filterHelloCaps(msg.caps, capCountsT, (c) => byCapabilityT.has(c), helloUd[WS_CAPS]);
							capCountsT.adjust(helloUd[WS_CAPS], caps);
							if (caps.has(GAME_FANOUT_CAP)) gameFanoutSockets.add(ws);
							else gameFanoutSockets.delete(ws);
							helloUd[WS_CAPS] = caps;
							if (sharedTopicsT.size > 0) {
								const joins = [];
								for (const topic of helloUd[WS_SUBSCRIPTIONS] ?? []) {
									const entry = sharedTopicsT.get(topic);
									if (entry) joins.push({ topic, entry });
								}
								if (joins.length) joinCohortsBatchT(ws, helloUd, joins);
							}
							// Opt-in arm for internal flow control, mirroring the
							// production handler. Only the first hello allocates
							// the slot and emits the first window; absence of the
							// cap keeps the immediate send path byte-identical.
							// Grant-and-observe like production: hand out a window,
							// never consume a permit here (the client paces itself);
							// the saturation reading comes from the client's reported
							// backlog on request-n. The harness pins the static
							// default window so the wire transcript is stable;
							// production sizes it from live worker posture.
							let lease;
							if (caps.has('lease') && !helloUd[WS_LEASE]) {
								helloUd[WS_LEASE] = { granted: DEFAULT_GRANT.requestCount, saturation: 0 };
								lease = { count: DEFAULT_GRANT.requestCount, ttlMs: DEFAULT_GRANT.ttlMs };
							}
							if (caps.has(HELLO_OK_CAP)) {
								sendControlT(ws, helloOkFrame({
									t: wallEpoch(), lease, ingress: caps.has(WIRE_INGRESS_CAP),
									liveness: caps.has(LIVENESS_CAP), noSeq: caps.has(WIRE_NO_SEQ_CAP)
								}));
								return;
							}
							if (lease) {
								sendControlT(ws, '{"type":"lease-ok"}');
								sendControlT(ws, leaseGrantFrame(lease.count, lease.ttlMs));
							}
							if (caps.has(WIRE_INGRESS_CAP)) sendControlT(ws, ingressOkFrame());
							if (caps.has(LIVENESS_CAP)) sendControlT(ws, LIVENESS_FRAME);
							return;
						}
						if (msg.type === 'liveness' && isLivenessProbe(message, ws.getUserData()[WS_CAPS])) {
							sendControlT(ws, livenessReply(msg));
							return;
						}
						if (msg.type === 'subscribe-batch' && Array.isArray(msg.topics)) {
							const ref = hasRefT(msg.ref) ? msg.ref : null;
							// Every topic this frame names takes what a resume frame deferred to it,
							// handed back only by a refusal asking for a retry; see the single lane.
							const _keptAll = takeDeferredRecovers(ws.getUserData(), msg.topics);
							// Refusals whose hand-back waits for the end of the frame.
							/** @type {Array<[string, unknown]>} */
							const _handBack = [];
							if (deniesRefLessRecoverBatch({ hasResumeHook: handler.resume, recover: msg.recover, ref })) {
								sendControlT(ws, recoverRequiresRefFrame(null));
								return;
							}
							// Topics past the 256 cap are denied loudly, never silently
							// dropped (same rule as the production runtime).
							for (let i = 256; i < msg.topics.length; i++) {
								if (typeof msg.topics[i] === 'string') {
									if (_keptAll !== null) { if (msg.topics.indexOf(msg.topics[i]) < 256) _handBack.push([msg.topics[i], 'BATCH_OVERFLOW']); else returnDeferredRecover(msg.topics[i], _keptAll.get(msg.topics[i]), 'BATCH_OVERFLOW'); }
									sendDeniedT(ws, msg.topics[i], ref, 'BATCH_OVERFLOW');
								}
							}
							const valid = [];
							for (const topic of msg.topics.slice(0, 256)) {
								if (!isValidWireTopic(topic, ALLOW_NON_ASCII_TOPICS_T)) {
									sendDeniedT(ws, topic, ref, 'INVALID_TOPIC');
									continue;
								}
								if (deniesWireSystemTopicSubscribe({ allowSystem: ALLOW_SYSTEM_TOPIC_SUBSCRIBE_T, topic })) {
									sendDeniedT(ws, topic, ref, 'INVALID_TOPIC');
									continue;
								}
								valid.push(topic);
							}
							// Wire-subscribe authorization (mirror, batch): pre-deny every valid
							// topic the server has not already authorized when no app hook is
							// present; with a hook, that hook decides.
							// Hoisted once per frame, so every topic in one frame is judged
							// against one reading of the app's hooks. The caller owns this
							// handler object and may mutate it, which is exactly why the
							// reading is taken once here rather than per topic.
							const _hasUserHookT = hasUserSubscribeHookT();
							const _wireAuthzT = SUBSCRIBE_AUTHZ_T && (SUBSCRIBE_AUTHZ_STRICT_T || !_hasUserHookT);
							const authzDeniedT = _wireAuthzT
								? valid.map((t) => deniesWireSubscribePreHook({ armed: SUBSCRIBE_AUTHZ_T, hasUserHook: _hasUserHookT && !SUBSCRIBE_AUTHZ_STRICT_T, held: ws.getUserData()[WS_SUBSCRIPTIONS].has(t) && !membershipUnconfirmed(ws.getUserData(), t), topic: t }))
								: null;
							// Track every topic in this batch as in-flight, for the same reason
							// the single path does: platform.unsubscribe cannot remove a
							// membership that does not exist yet, so it tombstones the topic
							// and the landing below discards the grant.
							//
							// This has to match the single path or the mismatch is worse than
							// either gap alone: with only the single path tracked, a client
							// sending BOTH frames for one topic made platform.unsubscribe
							// answer `true` - "I cancelled the in-flight grant" - while this
							// path went on to ack the topic and install the membership.
							const batchUd = ws.getUserData();
							// In-flight authorization capacity, mirroring production's
							// batch lane: topics beyond the pending-attempt budget are
							// answered RATE_LIMITED and take no further part in the frame.
							// A topic the grant gate already refused keeps its FORBIDDEN
							// verdict here: that answer is about the topic and costs no
							// hook work, while the client retries RATE_LIMITED and only
							// RATE_LIMITED, so the retryable reason must never stand in
							// for a permanent one.
							{
								const _headroom = MAX_PENDING_SUBSCRIBES_PER_CONNECTION - pendingSubscribeTotal(batchUd);
								if (_headroom < valid.length) {
									for (let i = Math.max(_headroom, 0); i < valid.length; i++) {
										if (_keptAll !== null) { if (valid.indexOf(valid[i]) < Math.max(_headroom, 0)) _handBack.push([valid[i], authzDeniedT?.[i] ? 'FORBIDDEN' : 'RATE_LIMITED']); else returnDeferredRecover(valid[i], _keptAll.get(valid[i]), authzDeniedT?.[i] ? 'FORBIDDEN' : 'RATE_LIMITED'); }
										sendDeniedT(ws, valid[i], ref, authzDeniedT?.[i] ? 'FORBIDDEN' : 'RATE_LIMITED');
									}
									valid.length = Math.max(_headroom, 0);
								}
							}
							const batchTokens = valid.map((t) => beginPendingSubscribe(batchUd, t, batchUd[WS_SUBSCRIPTIONS].has(t)));
							// A topic the grant gate already denied must not reach the
							// prefix gate or hook, exactly as on the single path.
							const prefixGateResults = hasAnyPrefixSubscribeGate()
								? await Promise.all(valid.map((t, i) =>
									(authzDeniedT !== null && authzDeniedT[i])
										? { denial: null, topic: t }
										: runPrefixSubscribeGate(ws, t, 'wire-batch', reportSubscribeHookError, ALLOW_NON_ASCII_TOPICS_T)))
								: null;
							const stopClosedBatch = (checkSocket = false) => {
								if (wsConnections.has(ws) && !isClosePending(ws) && !isSettledSubscriptionRegistry(batchUd[WS_SUBSCRIPTIONS]) && (!checkSocket || !isSubscriptionSettled(ws))) return false;
								for (let i = 0; i < valid.length; i++) settlePendingSubscribe(batchUd, valid[i], batchTokens[i], false);
								return true;
							};
							if (prefixGateResults !== null && stopClosedBatch(true)) return;
							// Keep the hook's mutable input separate from the landing
							// queue whose topics/tokens still have to settle.
							const hookTopics = [];
							const hookWireTopics = prefixGateResults === null ? undefined : [];
							for (let i = 0; i < valid.length; i++) {
								if (authzDeniedT !== null && authzDeniedT[i]) continue;
								if (prefixGateResults !== null) {
									if (prefixGateResults[i].denial !== null) continue;
									hookTopics.push(prefixGateResults[i].topic);
									hookWireTopics?.push(valid[i]);
								} else {
									hookTopics.push(valid[i]);
								}
							}
							const batchDenials = hookTopics.length > 0
								? await runSubscribeBatchHookT(ws, hookTopics, hookWireTopics)
								: null;
							if (stopClosedBatch()) return;
							const perTopicDenials = batchDenials === null && handler.subscribe
								? await Promise.all(valid.map((t, i) =>
									(authzDeniedT !== null && authzDeniedT[i]) || (prefixGateResults !== null && prefixGateResults[i].denial !== null)
										? null
										: runSubscribeHookT(ws, prefixGateResults !== null ? prefixGateResults[i].topic : t, t)))
								: null;
							if (perTopicDenials !== null && stopClosedBatch()) return;
							const udSubs = ws.getUserData()[WS_SUBSCRIPTIONS];
							assert(udSubs instanceof Set, 'subs.shape-batch', null);
							// Resume-on-subscribe (mirror, batch): gap-fill every recover-tagged topic
							// that passed the auth gate in one resume-hook call, before the subscribe loop.
							let _recoverSeqs = null;
							let _recoverEpochs = null;
							let _capDenied = null;
							let _batchCap = null;
							let _batchCovered;
							const _explicitRecover = msg.recover && typeof msg.recover === 'object' ? msg.recover : null;
							const _kept = _explicitRecover === null && msg.recover === undefined && ref !== null ? _keptAll : null;
							if (_explicitRecover !== null || _kept !== null) {
								/** @type {Set<string> | null} */
								let _plannedNew = null;
								for (let i = 0; i < valid.length; i++) {
									const _t = valid[i];
									const _batchSubsT = ws.getUserData()[WS_SUBSCRIPTIONS];
									const _heldT = _batchSubsT instanceof Set && _batchSubsT.has(_t);
									const _hookTopic = prefixGateResults !== null ? prefixGateResults[i].topic : _t;
									// Pre-hook decision first (a pre-denied topic is filtered out of the
									// hook pass, so nothing downstream would catch it), and both halves
									// of wireAuthz read exactly as the landing reads them.
									const _denial = (authzDeniedT !== null && authzDeniedT[i] ? 'FORBIDDEN' : null)
										?? (prefixGateResults !== null ? prefixGateResults[i].denial : null)
										?? (recoverIsRevoked({ held: _heldT && (!SUBSCRIBE_AUTHZ_T || (_hasUserHookT && !SUBSCRIBE_AUTHZ_STRICT_T) || heldSubscribeIsAuthorized(batchUd, _t, batchTokens[i])) && heldLandingWouldAck(batchUd, _t, batchTokens[i]), wireAuthz: SUBSCRIBE_AUTHZ_T && (SUBSCRIBE_AUTHZ_STRICT_T || !_hasUserHookT), cancelled: isPendingSubscribeCancelled(batchUd, _t, batchTokens[i]), topic: _t }) ? 'FORBIDDEN' : null)
										?? (batchDenials !== null ? (batchDenials[_hookTopic] ?? null) : (perTopicDenials !== null ? perTopicDenials[i] : null));
									if (_denial !== null) continue;
									const _alreadyPlanned = !_heldT && _plannedNew !== null && _plannedNew.has(_t);
									if (!_alreadyPlanned) {
										if (exceedsSubscriptionCap({ held: _heldT, size: _batchSubsT.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION, adding: _plannedNew !== null ? _plannedNew.size : 0 })) {
											if (_capDenied === null) _capDenied = Object.create(null);
											_capDenied[_t] = 'RATE_LIMITED';
											continue;
										}
										if (!_heldT) {
											if (_plannedNew === null) _plannedNew = new Set();
											_plannedNew.add(_t);
										}
									}
									const _rec = _explicitRecover !== null ? _explicitRecover[_t] : _kept.get(_t);
									if (wantsRecover({ hasResumeHook: handler.resume, recover: _rec })) {
										if (_recoverSeqs === null) _recoverSeqs = {};
										_recoverSeqs[_t] = _rec.offset;
										if (Number.isInteger(_rec.epoch)) { if (_recoverEpochs === null) _recoverEpochs = {}; _recoverEpochs[_t] = _rec.epoch; }
									}
								}
								if (_recoverSeqs !== null && handler.resume) {
								_batchCap = beginResumeCaptureT(Object.keys(_recoverSeqs), ws);
									try {
										_batchCovered = await handler.resume(ws, { sessionId: ws.getUserData()[WS_SESSION_ID], lastSeenSeqs: _recoverSeqs, lastSeenEpochs: _recoverEpochs || undefined, platform: ws.getUserData()[WS_PLATFORM] });
									} catch (err) { reportRecoverHookError(err); }
									if (stopClosedBatch()) {
										if (_batchCap) discardResumeCaptureT(_batchCap);
										return;
									}
								}
							}
							let pendingCohortJoins = null;
							const fanout = deliveryAuthorization.begin();
							try {
								for (let i = 0; i < valid.length; i++) {
									const topic = valid[i];
									const held = udSubs.has(topic);
									const hookTopic = prefixGateResults !== null ? prefixGateResults[i].topic : topic;
									const denial = (authzDeniedT?.[i] ? 'FORBIDDEN' : null)
										?? (prefixGateResults !== null ? prefixGateResults[i].denial : null)
										?? (deniesWireSubscribeLanding({ armed: SUBSCRIBE_AUTHZ_T, hasUserHook: _hasUserHookT && !SUBSCRIBE_AUTHZ_STRICT_T, held: held && heldSubscribeIsAuthorized(batchUd, topic, batchTokens[i]), topic }) ? 'FORBIDDEN' : null)
										?? (batchDenials !== null
											? (batchDenials[hookTopic] ?? null)
											: (perTopicDenials !== null ? perTopicDenials[i] : null))
										?? (_recoverSeqs !== null && _capDenied !== null ? (_capDenied[topic] ?? null) : null);
									if (denial !== null) {
										// The hook denied, but it may have installed tracked membership
										// (a plugin join) before deciding, and a revocation may have tombstoned
										// this attempt mid-await. Settling blindly here would leave that membership
										// standing: the held branch below defers to a sibling attempt still in
										// flight, so when that sibling's hook denies too, every attempt leaves
										// through this exit and nothing remains to judge the membership.
										// Refused for capacity after the hook admitted it: no membership,
										// but state the hook may have set up.
										const capped = !held && _capDenied !== null && _capDenied[topic] === denial;
										if (settleDeniedSubscribe(batchUd, topic, batchTokens[i], held || capped) === 'deny-unwind') {
											unwindRevokedMembership(ws, topic);
											runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: batchUd[WS_PLATFORM] });
										}
										if (_keptAll !== null) _handBack.push([topic, denial]);
										sendDeniedT(ws, topic, ref, denial);
										continue;
									}
									if (held) {
										// Same provenance read as the single lane: a revoked
										// attempt whose own hook installed the membership must
										// not ack it.
										const heldVerdict = settleHeldSubscribe(batchUd, topic, batchTokens[i]);
										if (heldVerdict === 'ack') {
											sendSubscribedT(ws, topic, ref);
											continue;
										}
										if (heldVerdict === 'deny-unwind') {
											unwindRevokedMembership(ws, topic);
											runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: batchUd[WS_PLATFORM] });
										}
										sendDeniedT(ws, topic, ref, 'FORBIDDEN');
										continue;
									}
									if (exceedsSubscriptionCap({ held, size: udSubs.size, max: MAX_SUBSCRIPTIONS_PER_CONNECTION })) {
										if (settleDeniedSubscribe(batchUd, topic, batchTokens[i], true) === 'deny-unwind') {
											runUnsubscribeHook(handler.unsubscribe, ws, topic, { platform: batchUd[WS_PLATFORM] });
										}
										if (_keptAll !== null) _handBack.push([topic, 'RATE_LIMITED']);
										sendDeniedT(ws, topic, ref, 'RATE_LIMITED');
										continue;
									}
									// Revocation tombstone: a platform.unsubscribe that landed during
									// the hook or resume awaits cancelled this topic - discard the
									// grant and answer the client truthfully rather than acking it.
									if (!landPendingSubscribe(ws, batchUd, topic, batchTokens[i])) {
										sendDeniedT(ws, topic, ref, 'FORBIDDEN');
										continue;
									}
									try { ws.subscribe(topic); }
									catch { closedWsAbortsT++; continue; }
									addWireSubscription(udSubs, topic, ref, SUBSCRIBE_AUTHZ_T);
									if (_batchCap) {
										// Batch: honor only a per-topic map watermark; a bare number is ambiguous
										// across topics (it would apply one floor to all and could wrongly skip a
										// lagging topic), so ignore it here - the pre-window floor covers that topic.
										const _cov = (_batchCovered !== null && typeof _batchCovered === 'object') ? coveredSeqForT(_batchCovered, topic) : undefined;
										flushResumeTopicT(_batchCap, topic, _cov);
										if (!wsConnections.has(ws) || isSettledSubscriptionRegistry(udSubs)) break;
									}
									const sharedEntry = resolveSharedTopicOnSubscribeT(topic);
									if (sharedEntry !== undefined) {
										if (batchUd[WS_CAPS]?.has(WIRE_ID_BATCH_CAP)) {
											(pendingCohortJoins ??= []).push({ topic, entry: sharedEntry });
										} else joinCohortT(ws, batchUd, topic, sharedEntry);
									}
									sendSubscribedT(ws, topic, ref);
								}
								if (pendingCohortJoins !== null && wsConnections.has(ws) && !isClosePending(ws) && !isSettledSubscriptionRegistry(udSubs)) {
									joinCohortsBatchT(ws, batchUd, pendingCohortJoins);
								}
							} finally {
								deliveryAuthorization.finish(fanout);
							}
							if (_batchCap) discardResumeCaptureT(_batchCap);
							// The refusals collected above hand their offsets back now that the frame
							// is done, except for a topic this frame recovered through another entry
							// and now holds: its history went out, and the retry would replay it again.
							for (let h = 0; h < _handBack.length; h++) {
								const _hb = _handBack[h][0];
								if (_recoverSeqs !== null && Object.hasOwn(_recoverSeqs, _hb) && ws.getUserData()[WS_SUBSCRIPTIONS]?.has(_hb)) continue;
								returnDeferredRecover(_hb, _keptAll.get(_hb), _handBack[h][1]);
							}
							return;
						}
						if (msg.type === 'reply' && hasRefT(msg.ref)) {
							const pending = ws.getUserData()[WS_PENDING_REQUESTS];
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
							// Mirror production: forward the per-topic epochs the
							// client presented (parallel to lastSeenSeqs) so
							// the hook can compare each to platform.topicEpoch and
							// choose gap-fill or cold-rehydrate. Absent for an old
							// client; the hook then treats every topic as a match.
							const lastSeenEpochs = (msg.lastSeenEpochs && typeof msg.lastSeenEpochs === 'object')
								? msg.lastSeenEpochs
								: undefined;
							// Mirror production: the keys are authorized synchronously
							// before the hook sees them, and each refused key is told.
							// This is a published test double: handing the app's replay
							// backend topics that production refuses would hide that bug
							// from the app's own tests.
							if (handler.resume) {
								const resumeUdT = ws.getUserData();
								const resumePlatformT = resumeUdT[WS_PLATFORM];
								const authorizedT = authorizeResumeTopics({
									ud: resumeUdT,
									seqs: msg.lastSeenSeqs,
									epochs: lastSeenEpochs,
									allowNonAscii: ALLOW_NON_ASCII_TOPICS_T,
									allowSystem: ALLOW_SYSTEM_TOPIC_SUBSCRIBE_T,
									authorizationInForce: SUBSCRIBE_AUTHZ_T || Boolean(handler.subscribe) || Boolean(handler.subscribeBatch)
								});
								for (let i = 0; i < authorizedT.refused.length; i++) {
									const abortsBefore = closedWsAbortsT;
									// Cut for blowing its control budget, or already closed: as in
									// production, nobody is left to answer.
									if (sendControlT(ws, replayDeniedFrame(authorizedT.refused[i][0], authorizedT.refused[i][1])) === 2 &&
										(resumeUdT[WS_CONTROL_BUDGET] === null || closedWsAbortsT !== abortsBefore)) return;
								}
								if (Object.keys(authorizedT.seqs).length > 0) {
									if (exceedsPendingResumeCap({ pending: resumeUdT[WS_PENDING_RESUMES] ?? 0, max: MAX_PENDING_RESUMES_PER_CONNECTION })) {
										try { ws.end(1013, 'Too many concurrent resumes'); } catch { closedWsAbortsT++; }
										return;
									}
									resumeUdT[WS_PENDING_RESUMES] = (resumeUdT[WS_PENDING_RESUMES] ?? 0) + 1;
									try {
										// Mirror production: await the user hook so
										// per-topic replay completes before the
										// `resumed` ack tells the client to switch
										// to live mode.
										await handler.resume(ws, {
											sessionId: msg.sessionId,
											lastSeenSeqs: authorizedT.seqs,
											lastSeenEpochs: authorizedT.epochs,
											platform: resumePlatformT
										});
									} catch (err) {
										reportResumeHookError(err);
									} finally {
										const prev = resumeUdT[WS_PENDING_RESUMES];
										resumeUdT[WS_PENDING_RESUMES] = typeof prev === 'number' && prev > 0 ? prev - 1 : 0;
									}
									if (!wsConnections.has(ws) || isClosePending(ws) || isSettledSubscriptionRegistry(resumeUdT[WS_SUBSCRIPTIONS])) return;
								}
							}
							sendControlT(ws, resumedFrame(msg.ref));
							return;
						}
						if (msg.type === 'request-n') {
							const slot = ws.getUserData()[WS_LEASE];
							if (slot) {
								slot.saturation = leaseReportedSaturation(msg.queued, slot.granted);
								sendControlT(ws, leaseGrantFrame(DEFAULT_GRANT.requestCount, DEFAULT_GRANT.ttlMs));
							}
							return;
						}
						if (msg.type === 'ingress-bind' && typeof msg.id === 'number' && typeof msg.kind === 'string') {
							// Client binds a client-allocated ingress id to a
							// decode+route destination (mirror of the production
							// handler). Unknown kind -> no bind, no ack, JSON fallback.
							const bindUd = ws.getUserData();
							if (!bindUd?.[WS_CAPS]?.has(WIRE_INGRESS_CAP)) return;
							const bound = bindIngress(bindUd, ws, msg.id, msg.kind, msg.target);
							if (bound === true) {
								sendControlT(ws, ingressBoundFrame(msg.id));
							} else if (bound === null) {
								sendControlT(ws, ingressRefusedFrame(msg.id));
							}
							return;
						}
						if (msg.type === 'game') {
							// Client-driven relay publish (the game lane). The topic is
							// the connection's publish grant, never client-supplied.
							// Ungranted or a non-string event -> game-denied; granted ->
							// stamp seq, fan out to the room excluding this sender, echo id.
							// `data` carries the raw frame so the byte-rate buckets
							// charge this lane like every other application-work
							// lane; the game work itself reads only `msg`.
							await runAdmittedMessageWork(messageAdmission, ws, { msg, platform, data: message }, runGameApplicationWorkT, rejectApplicationMessageT);
							return;
						}
					}
				}
			}

			for (const waiter of messageWaiters) {
				clearTimer(waiter.timer);
				waiter.resolve({ data: message.toString(), isBinary });
			}
			messageWaiters = [];

			// `msg` is the JSON-parsed envelope when the prefix matched + parsed
			// to an object + no control type matched; otherwise undefined.
			await runAdmittedMessageHook(messageAdmission, getMountedMessageHook(ws), ws, { data: message, isBinary, msg, platform: ws.getUserData()[WS_PLATFORM] }, rejectApplicationMessageT);
		},

		drain(ws) {
			if (!deliveryAuthorization.drain(ws)) return;
			// As production: resume any sendCoalesced traffic held back by
			// backpressure, then the app drain hook inside its boundary.
			flushCoalescedForT(ws);
			if (handler.drain) runDrainHook(handler, ws, { platform: ws.getUserData()[WS_PLATFORM] });
		},

		close(ws, code, message) {
			// Even the private slots may be missing on a failed open.
			if (failedOpenConnections.delete(ws)) return;
			firstMessage?.cancel(ws);
			const recovery = deliveryAuthorization.isRecoveryClose(ws) ? { recovery: true } : undefined;
			deliveryAuthorization.closed(ws);
			const ud = ws.getUserData() || {};
			messageAdmission.close(ws);
			const subscriptionSlot = ud[WS_SUBSCRIPTIONS];
			const subs = isSet(subscriptionSlot) ? subscriptionSlot : new Set();
			const pending = ud[WS_PENDING_REQUESTS];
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
					} catch {}
				}
				pending.clear();
			}
			const stats = ud[WS_STATS];
			const closePlatform = ud[WS_PLATFORM];
			const leave = code === LEAVE_CLOSE_CODE;
			const ctx = stats
				? {
					code,
					message,
					leave,
					...recovery,
					platform: closePlatform,
					subscriptions: subs,
					id: ud[WS_SESSION_ID],
					duration: monotonicNow() - stats.openedAt,
					messagesIn: stats.messagesIn,
					messagesOut: stats.messagesOut,
					bytesIn: stats.bytesIn,
					bytesOut: stats.bytesOut
				}
				: { code, message, leave, ...recovery, platform: closePlatform, subscriptions: subs };
			// Mirror production handler.js: the per-connection cleanup (cap
			// counts, wire-codec state, the connection set) sits in a finally,
			// so it runs whatever happens above it - otherwise a leaked cap count
			// would wedge a codec's JSON fast path on and a stateful codec's
			// per-connection state would never be freed. The close hook's own
			// throw is caught by its boundary before it gets here.
			try {
				// Mirror production: the app close hook stays silent for a
				// connection refused at open (a failed attribution) - its open
				// hook never ran, and a counter paired across open/close must
				// not go negative. The session id's absence marks exactly
				// those connections; the finally cleanup still runs.
				if (ud[WS_SESSION_ID] !== undefined && handler.close !== false) runCloseHook(handler, ws, ctx);
			} finally {
				wsConnections.delete(ws);
				gameFanoutSockets.delete(ws);
				capCountsT.adjust(ud[WS_CAPS], null);
				accountClosedLogicalSubscriptions(subs);
				const permit = connectionPermits?.get(ws);
				if (permit) {
					connectionPermits.delete(ws);
					admission.releaseConnection(permit);
					gConnectionHeadroomT?.set(admission.connectionHeadroom);
				}
				detachWireStatesT(ws, ud);
				ud[WS_TOPIC_IDS] = undefined;
				const sc = ud[WS_SHARED_COHORTS];
				// Emptied once released: the simulator's socket still answers
				// getUserData after close, so a late tracked leave would otherwise
				// find the topic here and release its reference a second time.
				if (sc) { for (const t of sc) { sharedWireIds.release(t); pruneSharedTopicT(t); } sc.clear(); }
				releaseSharedJsonCohortsT(ud);
				ud[WS_ANNOUNCED_SHARED_IDS]?.clear();
				ud[WS_ANNOUNCED_SHARED_IDS] = undefined;
				if (ud[WS_LEASE]) ud[WS_LEASE] = undefined;
			}
		}
	});

	// app.ws handles real handshakes; a GET the upgrade listener did not take
	// falls through to the routes. Mirrors the production handler: an
	// attempted upgrade among those is refused 400, always, and a browser
	// NAVIGATION gets the holding page or the accessible 503 at capacity when a
	// ceiling (perTickBudget included) is enabled. Without one it is answered
	// as any route this server does not serve.
	{
		const admissionCeiling = admission.maxConcurrent > 0 || admission.maxConnections > 0 || ADMISSION_PER_TICK_BUDGET > 0;
		// Mirrors the production handler: the navigation refusal backs off
		// exactly like the upgrade refusal, one number per condition.
		const navigationRetryAfter = () => {
			const lvl = postureLevelT();
			const spread = lvl === 'siege' ? 1.5 : lvl === 'elevated' ? 1.0 : 0.5;
			return WAITING_ROOM !== null
				? WAITING_ROOM.jitteredRetryAfter(spread)
				: jitterRetryAfter(REFUSAL_RETRY_AFTER_SECONDS, spread);
		};
		app.get(wsPath, (res, req) => {
			const refuseNavFraming = (upgradeAttempt) => {
				if (scanRawFraming(req.rawHeaders) === null) return false;
				if (upgradeAttempt) mUpgradeRejectedT?.inc({ reason: 'ambiguous_framing' });
				res.cork(() => {
					res.writeStatus('400 Bad Request');
					res.writeHeader('content-type', 'text/plain');
					res.writeHeader('connection', 'close');
					res.end('Bad Request');
				});
				return true;
			};
			if (isWebSocketUpgradeAttempt(readRawHandshake(req.rawHeaders))) {
				if (refuseNavFraming(true)) return;
				mUpgradeRejectedT?.inc({ reason: 'malformed_handshake' });
				res.cork(() => {
					res.writeStatus('400 Bad Request');
					res.writeHeader('content-type', 'text/plain');
					res.end('Bad Request');
				});
				return;
			}
			if (!admissionCeiling) {
				sendNotFoundT(res);
				return;
			}
			res.onAborted(() => {});
			const atCapacity = postureLevelT() === 'siege' || !admission.hasCapacity();
			if (!atCapacity) {
				if (refuseNavFraming(false)) return;
				res.cork(() => {
					res.writeStatus('426 Upgrade Required');
					res.writeHeader('upgrade', 'websocket');
					res.writeHeader('connection', 'Upgrade');
					res.writeHeader('content-type', 'text/plain');
					res.end('WebSocket upgrade required');
				});
				return;
			}
			if (negotiateRejection(req.getHeader('accept'), req.getHeader('upgrade')) === 'html') {
				if (WAITING_ROOM !== null) {
					sendWaitingRoomPageT(res, WAITING_ROOM.renderResponse(
						undefined,
						createWaitingRoomRequest(req)
					));
					return;
				}
				sendWaitingRoomPageT(res, {
					body: buildAccessibleCapacityRefusalPage(),
					lang: 'en',
					dir: 'ltr',
					headers: [['retry-after', String(navigationRetryAfter())]],
					varyAcceptLanguage: false
				}, '503 Service Unavailable');
				return;
			}
			if (refuseNavFraming(false)) return;
			const retryAfter = navigationRetryAfter();
			res.cork(() => {
				res.writeStatus('503 Service Unavailable');
				res.writeHeader('content-type', 'text/plain');
				res.writeHeader('retry-after', String(retryAfter));
				res.end('Server is at upgrade capacity, please retry');
			});
		});
	}

	// Waiting-room poll + holding page. Mirrors the production handler routes:
	// read-only, registered whenever the waiting room is enabled, and the poll
	// probes capacity via `admission.hasCapacity()` without consuming a slot.
	if (WAITING_ROOM !== null) {
		// The same pure window math the production handler uses, so stale
		// windows decay identically in both.
		const pollCounter = createPollCounter(WAITING_ROOM.pollIntervalMs);
		const currentQueueDepth = () => pollCounter.depth(now());

		app.get(WAITING_ROOM.admitCheckPath, (res) => {
			res.onAborted(() => {});
			pollCounter.record(now());
			// Siege always reports busy, even with free slots; normal/elevated
			// keep `hasCapacity()` as the source of truth. Mirrors production.
			if (postureLevelT() !== 'siege' && admission.hasCapacity()) {
				res.cork(() => {
					res.writeStatus('200 OK');
					res.writeHeader('content-type', 'application/json');
					res.writeHeader('cache-control', 'no-store');
					res.end('{"admit":true}');
				});
				return;
			}
			const queueDepth = currentQueueDepth();
			const estimatedSeconds = WAITING_ROOM.estimateSeconds(queueDepth);
			const pollAfterMs = postureLevelT() === 'siege'
				? WAITING_ROOM.pollIntervalMs * 2
				: WAITING_ROOM.pollIntervalMs;
			res.cork(() => {
				res.writeStatus('202 Accepted');
				res.writeHeader('content-type', 'application/json');
				res.writeHeader('cache-control', 'no-store');
				res.end(
					'{"admit":false,"queueDepth":' + queueDepth +
					',"estimatedSeconds":' + estimatedSeconds +
					',"pollAfterMs":' + pollAfterMs + '}'
				);
			});
		});

		app.get(WAITING_ROOM.path, (res, req) => {
			res.onAborted(() => {});
			const page = WAITING_ROOM.renderResponse(
				currentQueueDepth(),
				createWaitingRoomRequest(req)
			);
			sendWaitingRoomPageT(res, page);
		});
	}

	// Reserved admin / observability route, mirroring handler.js: when the app's
	// WS handler exports `admin(request)`, mount it at /__realtime/* and bridge
	// the transport request to the Web Request/Response contract the handler speaks.
	// All authorization lives in the app handler; this is pure plumbing. The
	// mirror buffers the request body fully before constructing the Request
	// (production streams it); both deliver the same Request to the handler.
	if (adminPath !== false && typeof handler.admin === 'function') {
		app.any(adminPath + '/*', (res, req) => {
			const method = req.getMethod().toUpperCase();
			const pathname = req.getUrl();
			const query = req.getQuery();
			// HEAD reaches this `any` mount too and takes headers without payload,
			// as the production admin lane does.
			const headOnly = method === 'HEAD';
			// Same refusal as the production admin route: this lane builds a
			// Request too, so a method the fetch specification forbids would throw
			// out of it, and the answer the RFC requires is 405 with Allow, not
			// the 400 the construction guard below would give.
			if (FORBIDDEN_METHODS.has(method)) {
				// The same 405 the production helper writes, in the response
				// shape this server mirrors.
				res.cork(() => {
					res.writeStatus('405 Method Not Allowed');
					res.writeHeader('allow', ALLOW_HEADER);
					res.writeHeader('content-type', 'text/plain');
					res.end('Method Not Allowed');
				});
				return;
			}
			// Repeated header lines are merged per header class, mirroring the
			// production admin route. An ambiguous framing / identity header is
			// refused below, as soon as the error writer exists.
			/** @type {Record<string, string>} */
			const adminHeaders = {};
			const ambiguousAdminHeader = collectRequestHeaders(req.rawHeaders, adminHeaders);
			const adminUrl = query ? `${pathname}?${query}` : pathname;

			let adminAborted = false;
			const adminReading = { cancelResponse: null };
			// Mirrors production: the handler's request.signal aborts when the client
			// goes away before the body has arrived - this lane buffers a body in
			// full before the handler runs, so that is a request without one.
			let adminBodyReceived = false;
			/** @type {AbortController | null} */
			let adminController = null;
			res.onAborted(() => { adminAborted = true; adminReading.cancelResponse?.(); if (!adminBodyReceived) adminController?.abort(); });

			const failAdmin = (status, closeConnection = false) => {
				if (adminAborted) return;
				res.cork(() => {
					res.writeStatus(String(status));
					res.writeHeader('content-type', 'application/json');
					res.writeHeader('cache-control', 'no-store');
					res.writeHeader('x-content-type-options', 'nosniff');
					if (closeConnection) res.writeHeader('connection', 'close');
					res.end(status === 400 ? '{"error":"bad request"}' : '{"error":"internal error"}');
				});
			};

			if (ambiguousAdminHeader !== null) {
				failAdmin(400, isFramingHeader(ambiguousAdminHeader));
				return;
			}

			// The Host value is the URL's authority, so one carrying a path or a
			// query would pick the pathname checked below. Refused as production
			// refuses it; node's parser has already refused a request with no Host.
			if (invalidHost(adminHeaders.host)) {
				failAdmin(400);
				return;
			}
			let adminParsed;
			try {
				adminParsed = new URL('http://' + adminHeaders.host + adminUrl);
			} catch { failAdmin(400); return; }
			// The route matched the RAW path and building a Request normalizes
			// dot segments, so `${adminPath}/../reflect` matches this route and
			// would hand `handler.admin` a request whose pathname is `/reflect`
			// - outside the prefix that was routed and outside the namespace the
			// handler dispatches on. Refused here, as production does, and
			// before any body is read.
			if (adminParsed.pathname !== adminPath &&
				!adminParsed.pathname.startsWith(adminPath + '/')) {
				failAdmin(400);
				return;
			}

			const writeAdmin = (response) => {
				Promise.resolve(response.body ? readResponseBytes(response.body, adminReading) : null)
					.then((body) => {
						if (adminAborted) return;
						const nominated = responseConnectionHeaders(response.headers);
						res.cork(() => {
							res.writeStatus(String(response.status));
							let hasCTO = false;
							for (const [k, v] of response.headers) {
								if (k === 'content-length' || k === 'set-cookie' || k === 'date' || isResponseHopHeader(k, nominated)) continue;
								if (k === 'x-content-type-options') hasCTO = true;
								res.writeHeader(k, v);
							}
							if (!hasCTO) res.writeHeader('x-content-type-options', 'nosniff');
							if (!nominated?.has('set-cookie')) {
								for (const c of response.headers.getSetCookie()) res.writeHeader('set-cookie', c);
							}
							if (body && body.byteLength) {
								if (headOnly) res.endWithoutBody(body.byteLength);
								else res.end(body);
							} else {
								const length = bodylessLength(response.status, responseContentLength(response.headers), headOnly);
								if (length === null) res.endWithoutBody();
								else res.endWithoutBody(length);
							}
						});
					})
					.catch(() => failAdmin(500));
			};

			const runAdmin = (body) => {
				let request;
				try {
					adminController = new AbortController();
					request = new Request(adminParsed, { method, headers: adminHeaders, body, signal: adminController.signal });
				} catch { failAdmin(400); return; }
				Promise.resolve()
					.then(() => handler.admin(request))
					.then((response) => {
						if (adminAborted) { discardResponseBody(response); return; }
						if (!(response instanceof Response)) { failAdmin(500); return; }
						try { assertResponseStatus(response.status); }
						catch (error) { discardResponseBody(response); throw error; }
						writeAdmin(response);
					})
					.catch(() => failAdmin(500));
			};

			if (method === 'GET' || method === 'HEAD') { runAdmin(undefined); return; }
			/** @type {Buffer[]} */
			const adminChunks = [];
			res.onData((chunk, isLast) => {
				adminChunks.push(Buffer.from(new Uint8Array(chunk)));
				if (isLast) {
					adminBodyReceived = true;
					runAdmin(adminChunks.length ? Buffer.concat(adminChunks) : undefined);
				}
			});
		});
	}

	// Liveness route, mirroring handler.js: always 200 while the process is up,
	// INCLUDING during a drain (a liveness probe must never restart a draining
	// instance mid-shutdown), so it does NOT consult the lifecycle state.
	// GET and HEAD, as production registers them: a HEAD-probing balancer reads
	// the same status with no body.
	if (probeMounted(healthCheckPath)) {
		const liveness = (res, req) => {
			const headOnly = req.getMethod() === 'head';
			res.onAborted(() => {});
			res.cork(() => {
				res.writeStatus('200 OK');
				if (headOnly) res.endWithoutBody(2);
				else res.end('OK');
			});
		};
		app.get(healthCheckPath, liveness);
		app.head(healthCheckPath, liveness);
	}

	// Readiness route, mirroring handler.js: 200 'ready' in the one ready state,
	// 503 in every other one with the state's name as the body - `starting`
	// during boot, `draining` from the start of close(), `closed` afterwards.
	if (readinessCheckPath !== false) {
		const readiness = (res, req) => {
			const headOnly = req.getMethod() === 'head';
			res.onAborted(() => {});
			if (lifecycleT !== 'ready') {
				const state = lifecycleT;
				res.cork(() => {
					res.writeStatus('503 Service Unavailable');
					if (headOnly) res.endWithoutBody(state.length);
					else res.end(state);
				});
			} else {
				res.cork(() => {
					res.writeStatus('200 OK');
					if (headOnly) res.endWithoutBody(5);
					else res.end('ready');
				});
			}
		};
		app.get(readinessCheckPath, readiness);
		app.head(readinessCheckPath, readiness);
	}

	const address = host === undefined ? 'localhost' : (host.includes(':') ? '[' + host + ']' : host);
	const endpoint = host === undefined ? '*' : address;
	return new Promise((resolve, reject) => {
		const onListen = async (listenSocket, cause) => {
			if (!listenSocket) return reject(testServerListenError(endpoint, port, cause));
			let boundPort;

			// Fire the user's `init` hook once the test server is listening,
			// before resolving createTestServer(). Mirrors production
			// handler.js semantics: throwing init rejects the createTestServer
			// promise so test setup failure is loud. An optional test `primaryInit`
			// runs once first (mirroring the production primary-thread hook) and its
			// result is surfaced as `workerData` - null when unset, matching
			// single-process mode which has no primary thread.
			try {
				boundPort = uWS.us_socket_local_port(listenSocket);
				advertiseReplayAuthority(platform);
				if (metrics != null) bindMetricsT(metrics);
				if (typeof init === 'function') {
					const testWorkerData = typeof primaryInit === 'function'
						? ((await primaryInit({ env: process.env })) ?? null)
						: null;
					await Reflect.apply(init, handler, [{ platform, workerData: testWorkerData }]);
				}
				noticeOpenSubscribe({
					handlers: handler,
					armed: SUBSCRIBE_AUTHZ_T,
					stated: options.authorizeWireSubscribe !== undefined
				});
			} catch (err) {
				lifecycleT = 'closed';
				detachPluginMetricMirror(activeMetricsT, metricMirrorT);
				releaseAdvertisedReplayAuthority(platform);
				relayEncoding.dispose();
				try { uWS.us_listen_socket_close(listenSocket); } catch {}
				return reject(err);
			}

			// Readiness commits HERE, not at the bind, exactly as production does:
			// the socket is open while `init` runs so arriving connections queue
			// rather than being refused, and /readyz answers 503 `starting` for that
			// whole window. An app whose init hook probes its own readiness sees the
			// same answer it would get from a real instance.
			lifecycleT = 'ready';

			resolve({
				url: `http://${address}:${boundPort}`,
				wsUrl: `ws://${address}:${boundPort}${wsPath}`,
				port: boundPort,
				platform,
				wsConnections,
				async close() {
					relayEncoding.dispose();
					// Enter the draining state at the start of graceful shutdown,
					// mirroring production's `beginDrain()` - the readiness route now
					// reports 503 `draining` while we drain.
					lifecycleT = 'draining';
					// Fire `shutdown` hook before kicking connections so the
					// hook sees a healthy platform. Throws are logged-and-
					// ignored (best-effort, mirrors production).
					//
					// THE HOOK GETS PRODUCTION'S CONTEXT AND PRODUCTION'S BUDGET.
					// The production runtime hands the ws shutdown hook `{ platform }`
					// and bounds the whole hook phase by the process shutdown budget:
					// a hook that never settles is cut off at SHUTDOWN_TIMEOUT with a
					// logged line saying its work did NOT finish. Same env knob, same
					// default, same 0-means-unbounded spelling, read at close() so a
					// test can set it per case. The one difference from production:
					// ENV_PREFIX is not applied here, the harness reads the bare name.
					const budgetMs = shutdownBudgetMs();
					const expiry = new AbortController();
					const budgetTimer = budgetMs > 0 ? setTimer(() => expiry.abort(), budgetMs) : null;
					// Null with no budget: the race's abort side then never wins.
					const signal = budgetMs > 0 ? expiry.signal : null;
					// The monotonic instant the budget runs out, handed to the hook so
					// it can decide how much work to attempt rather than only learning
					// it is too late when the signal fires.
					const hookDeadline = budgetMs > 0 ? monotonicNow() + budgetMs : null;
					if (typeof handler.shutdown === 'function') {
						const started = monotonicNow();
						try {
							// The rejection handler is attached BEFORE the race: once
							// the race is lost nothing awaits the hook any more, and a
							// late rejection would surface as an unhandled rejection in
							// the middle of teardown.
							const hook = Promise.resolve(
								handler.shutdown({ platform, signal, deadline: hookDeadline })
							).then(() => true, (err) => { reportShutdownHookError(err); return true; });
							// The hook keeps running after the budget expires - user
							// code cannot be interrupted - but it no longer holds the
							// close path.
							const settled = await Promise.race([hook, whenAbortedT(signal).then(() => false)]);
							if (!settled) {
								// The WS-hook-specific id, not the generic listeners one: an
								// operator reading this needs to know WHICH hook did not
								// finish, and the two have different next actions.
								console.error(adapterConsoleLine(
									ADAPTER_ERROR_IDS.WS_SHUTDOWN_HOOK_UNSETTLED,
									`${(monotonicNow() - started).toFixed(0)}ms and the shutdown budget is spent; ` +
									'closing anyway - whatever the hook was flushing did NOT finish.'
								));
							}
						} catch (err) {
							// A hook that threw synchronously, before it ever returned a
							// promise. Log-and-continue: shutdown is best-effort.
							reportShutdownHookError(err);
						}
					}
					// Advise clients to reconnect on a jittered schedule before closing
					// (opt-in via createTestServer({ reconnectDispersalMs }); 0 = no-op),
					// mirroring production shutdown() so the dispersal path is testable.
					if (options.reconnectDispersalMs > 0) {
						platform.adviseReconnect({ windowMs: options.reconnectDispersalMs, close: false });
					}
					// Terminate and JOIN every tracked client socket first: a
					// client dial or close handshake still in flight when the
					// next test binds is exactly the cross-test contention that
					// makes parallel suites flaky. Joining is bounded - a socket
					// that never reports terminal cannot wedge teardown.
					await Promise.allSettled([...trackedClients].map((sock) => new Promise((resolve) => {
						if (sock.readyState === 3 /* CLOSED */) return resolve(undefined);
						let guard = null;
						const done = () => {
							if (guard !== null) { clearTimer(guard); guard = null; }
							resolve(undefined);
						};
						guard = setTimer(done, 1000);
						try {
							sock.once('close', done);
							sock.once('error', done);
						} catch { return done(); }
						try {
							if (typeof sock.terminate === 'function') sock.terminate();
							else sock.close();
						} catch { done(); }
					})));
					trackedClients.clear();
					// Mirror production graceful shutdown: end() (graceful) flushes
					// buffered frames + sends a clean 1001 close frame; close() drops
					// them and sends no code. Snapshot first - end() fires the close
					// handler, which mutates wsConnections mid-iteration. Some tests
					// inject a lightweight fake ws implementing only close(), so fall
					// back to it when end() is absent.
					for (const ws of [...wsConnections]) {
						if (typeof ws.end === 'function') deliveryAuthorization.end(ws, 1001, 'Test server closing');
						else ws.close(1001, 'Test server closing');
					}
					const policyEnd = deliveryAuthorization.ended();
					if (policyEnd !== null) await Promise.race([policyEnd, whenAbortedT(signal)]);
					if (budgetTimer !== null) clearTimer(budgetTimer);
					// Join the close callbacks those kicks fire, so a resolved
					// close() means the sockets are gone, not merely told to go.
					// Bounded: injected fake sockets without a close handler
					// never empty the set and must not hang teardown.
					const kickDeadline = monotonicNow() + 1000;
					while ((wsConnections.size > 0 || (listenSocket.closingCount?.() ?? 0) > 0) && !signal?.aborted && monotonicNow() < kickDeadline) {
						await new Promise((r) => setTimer(r, 5));
					}
					wsConnections.clear();
					detachPluginMetricMirror(activeMetricsT, metricMirrorT);
					releaseAdvertisedReplayAuthority(platform);
					uWS.us_listen_socket_close(listenSocket);
					// Accepting stops HERE, not when readiness flipped: the window
					// between the two is what the drain delay exists for, and
					// production moves the same state at the same point.
					lifecycleT = 'closed';
				},
				/**
				 * Register a client socket (any `ws`-shaped object) this server
				 * owns for teardown: close() will terminate it and await its
				 * terminal event before releasing the port. Returns the socket
				 * for inline use: `const ws = server.track(new WebSocket(url))`.
				 */
				track(sock) {
					trackedClients.add(sock);
					return sock;
				},
				waitForConnection(timeout = 5000) {
					return new Promise((resolve, reject) => {
						const timer = setTimer(
							() => reject(new Error('waitForConnection timed out')),
							timeout
						);
						connectionWaiters.push(() => { clearTimer(timer); resolve(undefined); });
					});
				},
				waitForMessage(timeout = 5000) {
					return new Promise((resolve, reject) => {
						const timer = setTimer(
							() => {
								messageWaiters = messageWaiters.filter(w => w.timer !== timer);
								reject(new Error('waitForMessage timed out'));
							},
							timeout
						);
						messageWaiters.push({ resolve(v) { clearTimer(timer); resolve(v); }, timer });
					});
				}
			});
		};
		try {
			app.listen(port, onListen);
		} catch (error) {
			reject(testServerListenError(endpoint, port, error));
		}
	});
}
