import { monotonicNow, setImmediateTimer } from '../runtime.js';

// Node reads up to 32 times 64 KiB from a socket before the next one has a turn.
// That is 350,000 empty pings, and every further connection that sends without a
// pause adds its own 2 MiB to the same turn. No other socket, request or timer is
// served meanwhile, so the connection has to end.

/** How much of one connection is handled between two looks at the clock: 256 KiB. */
const LOOK_BYTES = 262144;

/** 1 MiB. A connection below that is not what holds the loop. */
const HOLD_BYTES = 1048576;

/**
 * 8 MiB. A burst with slow work can hold the loop for long too, but it ends, and
 * only its size tells it from a flood.
 */
const TURN_BYTES = 8388608;

/** 6.5 MiB. Three connections cannot send that much in one turn, so a few imports sent in parts stay below. */
const SHARED_BYTES = 6815744;

/** How long a turn of the loop may last once that much went by in it. */
export const LOOP_HOLD_MS = 250;

/** What a frame costs beside its payload: a small one is mostly header. */
const FRAME_BYTES = 8;

/**
 * What a ping or pong counts on top, 64 bytes in all. An empty one takes 6 bytes
 * on the wire but as much work as a small message, and nobody needs many.
 */
export const PING_BYTES = 56;

export const LOOP_HOLD_CLOSE_REASON = 'event loop held';

/**
 * Tells when frames keep the event loop from turning. An immediate runs once per
 * turn, so one that is still waiting after LOOP_HOLD_MS says how long the turn
 * lasts. The time and TURN_BYTES count for the whole turn, because several
 * connections can hold it one after the other, HOLD_BYTES for each of them.
 * A connection below LOOK_BYTES costs one compare and one addition per frame.
 *
 * @param {() => number} [clock]
 * @param {(callback: () => void) => unknown} [immediate]
 */
export function createLoopHold(clock = monotonicNow, immediate = setImmediateTimer) {
	/** @type {object | null} */
	let current = null;
	let bytes = 0;
	let held = -Infinity;
	let since = 0;
	let turnBytes = 0;
	/** What went by in the long turns right before this one. */
	let carried = 0;
	let waiting = false;
	/** When the last long turn ended. */
	let ended = -Infinity;
	const turned = () => {
		waiting = false;
		const now = clock();
		ended = now - since >= LOOP_HOLD_MS && turnBytes >= SHARED_BYTES ? now : -Infinity;
	};

	const look = () => {
		held += bytes;
		turnBytes += bytes;
		bytes = 0;
		if (waiting && held >= 0) return held >= HOLD_BYTES && carried + turnBytes >= TURN_BYTES && clock() - since >= LOOP_HOLD_MS;
		held = 0;
		if (!waiting) {
			waiting = true;
			since = clock();
			// Four connections fill a turn just below TURN_BYTES, so long turns right
			// behind each other count as one when each took SHARED_BYTES.
			carried = since - ended < LOOP_HOLD_MS ? carried + turnBytes : 0;
			turnBytes = 0;
			immediate(turned);
		}
		return false;
	};

	return {
		/** @param {object} ws @param {number} length of the payload @returns {boolean} whether to close `ws` */
		holds(ws, length) {
			if (ws !== current) {
				current = ws;
				bytes = 0;
				held = -Infinity;
			}
			bytes += length + FRAME_BYTES;
			return bytes >= LOOK_BYTES && look();
		},
		/** @param {object} ws */
		closed(ws) {
			if (ws === current) current = null;
		}
	};
}

// Node reads up to 2 MiB of a connection's requests before the next connection
// has a turn, and the parser hands them over one after another inside that read.
// Handling tens of thousands of them keeps the loop for seconds, even though the
// turn ends afterwards: nobody else is served meanwhile. So a connection that has
// a turn of the loop to itself with its requests is closed, like the one above.

/** What one HTTP request counts. Everything below is in this unit. */
export const REQUEST_COST = 32;

/** 32 requests, how many are handled between two looks. */
const LOOK_COST = 1024;

/**
 * 64 requests. A connection with fewer in one turn stays, however slow they are:
 * the few clients that do not wait for each answer send about ten ahead.
 */
const HOLD_LOOKS = 2;

/**
 * How long one connection may have a turn of the loop to itself with its requests.
 * A visitor who connects waits for two turns, one to be let in and one to be read.
 */
export const REQUEST_HOLD_MS = 25;

/**
 * The HTTP counterpart of createLoopHold, where the parser hands over request
 * after request of one connection inside a read. Browsers and proxies wait for
 * each answer, so a connection of theirs has one request in a turn of the loop,
 * however many visitors it carries; the limits can therefore be much lower than
 * for WebSockets. The connection is its socket, which stays the same across its
 * requests, so this keys on the socket as the one above keys on the connection.
 * An immediate ends a turn; two looks of one socket within a turn mean that
 * everything handled between them was that socket's own.
 *
 * @param {() => number} [clock]
 * @param {(callback: () => void) => unknown} [immediate]
 */
export function createRequestHold(clock = monotonicNow, immediate = setImmediateTimer) {
	let sum = 0;
	let looks = 0;
	/** @type {object | null} */
	let current = null;
	/** The last look was a different connection: its run starts at the next look, not here. */
	let fresh = false;
	let since = 0;
	let waiting = false;
	const turned = () => { waiting = false; };

	const look = (/** @type {object} */ socket) => {
		sum = 0;
		if (socket !== current) {
			current = socket;
			fresh = true;
			return false;
		}
		if (!fresh && waiting) return ++looks >= HOLD_LOOKS && clock() - since >= REQUEST_HOLD_MS;
		fresh = false;
		looks = 0;
		since = clock();
		if (!waiting) {
			waiting = true;
			immediate(turned);
		}
		return false;
	};

	return (/** @type {object} */ socket, /** @type {number} */ cost) => {
		sum += cost;
		return sum >= LOOK_COST && look(socket);
	};
}
