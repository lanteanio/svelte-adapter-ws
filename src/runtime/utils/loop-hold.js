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

// HTTP has no such guard here. Every connection has a turn again after the 2 MiB, so
// requests in a row do not keep the loop inside one read.
