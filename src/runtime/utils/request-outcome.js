import { REQUEST_CLOSED_DETAIL } from '../error-registry.js';

// The pending map belongs to the socket, including when independent module
// copies issue requests on it. Keep a floor after settlement so a late reply
// cannot be mistaken for the first request from another copy.
const NEXT_REF = Symbol.for('svelte-adapter-ws.nextRequestRef');

/** @param {Map<number, any>} pending @param {number} candidate */
export function reserveRequestRef(pending, candidate) {
	const state = /** @type {any} */ (pending);
	let ref = Math.max(candidate, state[NEXT_REF] ?? 1);
	// An earlier copy can have pending entries without a recorded floor.
	while (pending.has(ref)) ref++;
	state[NEXT_REF] = ref + 1;
	return ref;
}

/**
 * Register before serialization, which can run application code.
 * @param {Map<number, any>} pending
 * @param {number} ref
 * @param {any} entry
 * @param {string} event
 * @param {unknown} data
 */
export function registerRequest(pending, ref, entry, event, data) {
	pending.set(ref, entry);
	try {
		return JSON.stringify({ type: 'request', ref, event, data: data ?? null });
	} catch (error) {
		if (pending.delete(ref)) entry.cancelTimer(entry.timer);
		throw error;
	}
}

/**
 * An ended socket retains its user data, so use its transport state to
 * distinguish a request offered before close from one offered after it.
 * @param {{ getBufferedAmount(): number }} ws
 */
export function requestSendFailureDetail(ws) {
	try { ws.getBufferedAmount(); }
	catch { return REQUEST_CLOSED_DETAIL.NEVER_SENT; }
	return REQUEST_CLOSED_DETAIL.SEND_FAILED;
}

/**
 * The time a request may take. A longer delay than this ceiling makes a Node
 * timer fire at once.
 * @param {{ timeoutMs?: number } | undefined} options
 * @param {number} [fallback]
 */
export function requestTimeoutMs(options, fallback = 5000) {
	return Math.min((options && options.timeoutMs) || fallback, 0x7fffffff);
}
