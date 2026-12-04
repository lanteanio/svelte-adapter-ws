import { clearTimer, setTimer } from '../runtime.js';

const OPEN = 1;
const DRAIN_CHECK_MS = 25;

/** Observe pressure until the write queue empties, including callback-less pong writes. */
export function observeWsDrain(raw, onDrain) {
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
		onDrain();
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
	function sent() {
		if (raw.bufferedAmount === 0) return 1;
		pressured = true;
		return 0;
	}
	return { amount, sent, check, cancel };
}
