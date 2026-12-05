import { isValidWireTopic } from './topic.js';

const DERIVED_PREFIXES_KEY = Symbol.for('adapter-uws.derived-topic-prefixes');
const OWNED_PREFIXES_KEY = Symbol.for('adapter-uws.plugin-owned-topic-prefixes');

/**
 * Whether `value` starts with any registered prefix in `prefixes`.
 * @param {string} value
 * @param {unknown} prefixes
 * @returns {boolean}
 */
function startsWithAnyPrefix(value, prefixes) {
	if (!(prefixes instanceof Set) || prefixes.size === 0) return false;
	for (const prefix of prefixes) {
		if (typeof prefix === 'string' && prefix.length > 0 && value.startsWith(prefix)) return true;
	}
	return false;
}

/**
 * Whether `topic` carries a single registered plugin prefix followed by a valid
 * non-prefixed base topic.
 * @param {string} topic
 * @param {unknown} prefixes
 * @param {unknown} derivedPrefixes
 * @param {unknown} ownedPrefixes
 * @param {boolean} allowNonAscii
 * @returns {boolean}
 */
function hasValidRegisteredPrefix(topic, prefixes, derivedPrefixes, ownedPrefixes, allowNonAscii) {
	if (!(prefixes instanceof Set) || prefixes.size === 0) return false;
	for (const prefix of prefixes) {
		if (typeof prefix !== 'string' || prefix.length === 0 || !topic.startsWith(prefix)) continue;
		const base = topic.slice(prefix.length);
		if (startsWithAnyPrefix(base, derivedPrefixes) || startsWithAnyPrefix(base, ownedPrefixes)) continue;
		if (isValidWireTopic(prefix, allowNonAscii) && isValidWireTopic(base, allowNonAscii)) return true;
	}
	return false;
}

/**
 * Validate a server-named subscription topic. Ordinary names follow the
 * 256-code-unit wire cap; names prefixed by a registered derived or
 * plugin-owned prefix apply that cap to the non-empty base topic after the
 * prefix while still validating the prefix itself.
 * @param {unknown} topic
 * @param {boolean} [allowNonAscii=true]
 * @returns {boolean}
 */
export function isValidSubscriptionTopic(topic, allowNonAscii = true) {
	if (isValidWireTopic(topic, allowNonAscii)) return true;
	if (typeof topic !== 'string' || topic.length === 0) return false;
	const globals = /** @type {any} */ (globalThis);
	const derivedPrefixes = globals[DERIVED_PREFIXES_KEY];
	const ownedPrefixes = globals[OWNED_PREFIXES_KEY];
	return hasValidRegisteredPrefix(topic, derivedPrefixes, derivedPrefixes, ownedPrefixes, allowNonAscii) ||
		hasValidRegisteredPrefix(topic, ownedPrefixes, derivedPrefixes, ownedPrefixes, allowNonAscii);
}

/** @param {unknown} topic */
export function assertPublishTopic(topic) {
	if (!isValidSubscriptionTopic(topic, true)) throw new TypeError('Invalid WebSocket publish topic');
}

const transportPublish = new WeakMap();
const guardedPublishSockets = new WeakSet();

function guardedPublish(topic, message, isBinary, compress) {
	assertPublishTopic(topic);
	const publish = transportPublish.get(this) ?? transportPublish.get(Object.getPrototypeOf(this));
	return publish.call(this, topic, message, isBinary, compress);
}

const PUBLISH = Object.freeze({ value: guardedPublish, writable: true, configurable: true, enumerable: false });

/** Install the topic rules on raw APIs exposed to hooks. @param {any} ws */
export function guardSocketTopics(ws) {
	if (guardedPublishSockets.has(ws) || typeof ws?.publish !== 'function') return;
	const owner = Object.hasOwn(ws, 'publish') ? ws : Object.getPrototypeOf(ws);
	if (!transportPublish.has(owner)) transportPublish.set(owner, owner.publish);
	Object.defineProperty(ws, 'publish', PUBLISH);
	guardedPublishSockets.add(ws);
}
