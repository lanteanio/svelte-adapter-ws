import { clearTimer, setTimer } from '../runtime.js';

const OPEN = 1;
const DRAIN_CHECK_MS = 25;

/** Observe pressure until the write queue empties, including callback-less pong writes. */
export function observeWsDrain(raw, onDrain, arg) {
	let timer = null;
	let pressured = false;
	let watching = false;
	function cancel() {
		if (timer !== null) clearTimer(timer);
		timer = null;
		pressured = false;
		watching = false;
	}
	function check() {
		if (!pressured) return;
		if (raw.readyState !== OPEN) { cancel(); return; }
		if (raw.bufferedAmount > 0) {
			if (watching && timer === null) {
				timer = setTimer(() => { timer = null; check(); }, DRAIN_CHECK_MS);
				timer?.unref?.();
			}
			return;
		}
		cancel();
		onDrain(arg);
	}
	function amount() {
		const buffered = raw.bufferedAmount || 0;
		if (buffered > 0 && !watching) {
			pressured = true;
			watching = true;
			check();
		}
		return buffered;
	}
	function noteWritePressure() {
		pressured = true;
	}
	return { amount, noteWritePressure, check, cancel };
}

/**
 * A ws write can finish before its drain callback runs. A new value may
 * flush the queue then, unless the delivery policy owns the next retry.
 * @param {{getBufferedAmount(): number}} ws
 * @param {boolean} armed
 */
export function transportDrained(ws, armed) {
	if (armed) return false;
	try { return ws.getBufferedAmount() === 0; }
	catch { return true; } // Let the flush discard the closed socket's queue.
}
