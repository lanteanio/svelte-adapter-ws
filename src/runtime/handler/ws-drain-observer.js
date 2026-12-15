import { clearTimer, setTimer } from '../runtime.js';

const OPEN = 1;
const DRAIN_CHECK_MS = 25;
const waiting = new Set();
let timer = null;

function arm() {
	if (timer !== null || !waiting.size) return;
	timer = setTimer(sweep, DRAIN_CHECK_MS);
	timer?.unref?.();
}

function sweep() {
	timer = null;
	// A callback can cancel a peer, re-enlist itself or throw. Finish the
	// current group and restore the timer before surfacing a failure.
	let failed = false;
	let failure;
	for (const check of [...waiting]) {
		try { check(); }
		catch (err) {
			if (!failed) failure = err;
			failed = true;
		}
	}
	arm();
	if (failed) throw failure;
}

/** Observe pressure until the write queue empties, including callback-less pong writes. */
export function observeWsDrain(raw, onDrain, arg) {
	let pressured = false;
	let watching = false;
	function cancel() {
		if (watching && waiting.delete(check) && !waiting.size && timer !== null) {
			clearTimer(timer);
			timer = null;
		}
		pressured = false;
		watching = false;
	}
	function check() {
		if (!pressured) return;
		if (raw.readyState !== OPEN) { cancel(); return; }
		if (raw.bufferedAmount > 0) return;
		cancel();
		onDrain(arg);
	}
	function amount() {
		const buffered = raw.bufferedAmount || 0;
		if (buffered > 0 && !watching) {
			pressured = true;
			watching = true;
			check();
			if (watching) {
				waiting.add(check);
				try { arm(); }
				catch (err) { cancel(); throw err; }
			}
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
