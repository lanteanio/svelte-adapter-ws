// The JS topic registry: the pub/sub fan-out surface the native tier gets
// from uWS's topic tree. Two indexes kept in lockstep - per-socket topic sets
// for membership queries and close-time cleanup, and a per-topic socket set
// so a publish walks exactly the subscribers of that topic rather than every
// connection on the server.

/** @type {Map<import('ws').WebSocket, Set<string>>} */
const socketTopics = new Map();

/** @type {Map<string, Set<import('ws').WebSocket>>} */
const topicSockets = new Map();

/** @type {Map<string, number>} */
const topicOpenCounts = new Map();

/** @type {Set<import('ws').WebSocket>} */
const openSockets = new Set();

/** Monotone counter bumped whenever topic membership changes. */
export let topicRegistryVersion = 0;

const OPEN = 1;

/** @param {string} topic */
function decrementOpenCount(topic) {
	const next = (topicOpenCounts.get(topic) ?? 0) - 1;
	if (next > 0) topicOpenCounts.set(topic, next);
	else topicOpenCounts.delete(topic);
}

/** @param {import('ws').WebSocket} rawWs */
export function registerSocket(rawWs) {
	socketTopics.set(rawWs, new Set());
	if (rawWs.readyState === OPEN) openSockets.add(rawWs);
}

/**
 * Mark a socket as leaving OPEN (e.g. transitioning into CLOSING before the
 * transport's `'close'` event fires `unregisterSocket`). Idempotent: a repeat
 * call or later `unregisterSocket` never double-decrements topic counts.
 * @param {import('ws').WebSocket} rawWs
 */
export function markSocketClosing(rawWs) {
	if (!openSockets.delete(rawWs)) return;
	const topics = socketTopics.get(rawWs);
	if (!topics) return;
	for (const topic of topics) decrementOpenCount(topic);
}

/**
 * Remove a socket from both indexes. Returns the topics it held so close
 * accounting can walk them.
 * @param {import('ws').WebSocket} rawWs
 * @returns {Set<string>}
 */
export function unregisterSocket(rawWs) {
	const topics = socketTopics.get(rawWs) ?? new Set();
	const wasOpen = openSockets.delete(rawWs);
	for (const topic of topics) {
		const set = topicSockets.get(topic);
		if (set && set.delete(rawWs)) {
			topicRegistryVersion++;
			if (wasOpen) decrementOpenCount(topic);
			if (set.size === 0) topicSockets.delete(topic);
		}
	}
	socketTopics.delete(rawWs);
	return topics;
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {string} topic
 * @returns {boolean} false when the socket is not registered (already closed)
 */
export function subscribeSocket(rawWs, topic) {
	const topics = socketTopics.get(rawWs);
	if (!topics) return false;
	if (rawWs.readyState !== OPEN) markSocketClosing(rawWs);
	topics.add(topic);
	/** @type {any} */ (topics).joined = true;
	let set = topicSockets.get(topic);
	if (!set) {
		set = new Set();
		topicSockets.set(topic, set);
	}
	const before = set.size;
	set.add(rawWs);
	if (set.size !== before) {
		topicRegistryVersion++;
		if (openSockets.has(rawWs)) {
			topicOpenCounts.set(topic, (topicOpenCounts.get(topic) ?? 0) + 1);
		}
	}
	return true;
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {string} topic
 * @returns {boolean}
 */
export function unsubscribeSocket(rawWs, topic) {
	const topics = socketTopics.get(rawWs);
	if (!topics || !topics.delete(topic)) return false;
	const set = topicSockets.get(topic);
	if (set && set.delete(rawWs)) {
		topicRegistryVersion++;
		if (openSockets.has(rawWs)) decrementOpenCount(topic);
		if (set.size === 0) topicSockets.delete(topic);
	}
	return true;
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @param {string} topic
 * @returns {boolean}
 */
export function socketHolds(rawWs, topic) {
	return socketTopics.get(rawWs)?.has(topic) ?? false;
}

/**
 * @param {import('ws').WebSocket} rawWs
 * @returns {string[]}
 */
export function socketTopicList(rawWs) {
	return [...(socketTopics.get(rawWs) ?? [])];
}

/**
 * Whether the socket has ever been on a topic, also when it is on none now.
 * @param {import('ws').WebSocket} rawWs
 */
export function hasSubscribed(rawWs) {
	return /** @type {any} */ (socketTopics.get(rawWs))?.joined === true;
}

/**
 * An exclusion discounts only a socket still included in numSubscribers.
 * The close hook can still read its topics after the open count has fallen.
 * @param {import('ws').WebSocket} rawWs
 * @param {string} topic
 */
export function countedSubscriber(rawWs, topic) {
	return openSockets.has(rawWs) && socketHolds(rawWs, topic);
}

/**
 * Live subscriber count for one topic (open sockets only), in O(1).
 * @param {string} topic
 * @returns {number}
 */
export function numSubscribers(topic) {
	return topicOpenCounts.get(topic) ?? 0;
}

/** The topics with a subscriber that is still open. Callers must not mutate it. */
export const subscribedTopics = () => /** @type {ReadonlyMap<string, number>} */ (topicOpenCounts);

/**
 * The subscriber set of one topic, or null. Callers must not mutate it.
 * @param {string} topic
 * @returns {Set<import('ws').WebSocket> | null}
 */
export function subscribersOf(topic) {
	return topicSockets.get(topic) ?? null;
}

/**
 * All sockets currently registered. Callers must not mutate.
 * @returns {Map<import('ws').WebSocket, Set<string>>}
 */
export function allSockets() {
	return socketTopics;
}
