import v8 from 'node:v8';
import { monotonicNow } from '../runtime.js';
import { diagnosticError, emitOperationalEvent } from '../diagnostic.js';

// Last successful process.memoryUsage() reading. Retained across transient
// failures (such as Linux EMFILE on /proc/self/statm inside libuv's
// uv_resident_set_memory) so memoryMB and resident_memory_bytes never drop to
// zero during descriptor exhaustion and falsely relax memory pressure.
/** @type {{ rss: number, heapUsed: number } | null} */
let lastGoodMemory = null;
/** @type {{ memory: number | null, os: number | null, tick: number | null }} */
const lastSampleErrorWarnAt = { memory: null, os: null, tick: null };
const SAMPLE_ERROR_WARN_INTERVAL_MS = 60_000;

/**
 * Emit a per-phase rate-limited diagnostic when a 1 Hz pressure sample fails
 * (for example, EMFILE from process.memoryUsage() on Linux). Uses monotonic
 * time so backward wall-clock steps cannot silence diagnostics, and contains
 * any clock or diagnostic failure so nothing escapes the 1 Hz timer.
 *
 * @param {'memory' | 'os' | 'tick'} phase
 * @param {unknown} err
 */
export function reportPressureSampleFailure(phase, err) {
	try {
		const t = monotonicNow();
		const last = lastSampleErrorWarnAt[phase];
		if (last !== null && t - last < SAMPLE_ERROR_WARN_INTERVAL_MS) return;
		lastSampleErrorWarnAt[phase] = t;
		emitOperationalEvent({
			source: 'svelte-adapter-ws',
			component: 'runtime.pressure',
			event: 'pressure.sample-failed',
			severity: 'warn',
			dataClass: 'pseudonymous',
			message: 'The pressure sampler encountered a sampling error; the worker continues with fallback or prior readings.',
			attributes: { phase, error: diagnosticError(err) }
		});
	} catch {
		// Never allow a diagnostic or clock-seam error to escape the 1 Hz timer.
	}
}

/**
 * Fallback memory reading when process.memoryUsage() throws or yields a
 * non-positive resident size. Uses v8.getHeapStatistics() (in-process V8 call,
 * zero file descriptors) and takes the greater of lastGoodMemory.rss and the
 * committed V8 heap plus external memory floor so memoryMB never drops to zero
 * and still reflects external-memory or heap growth during descriptor storms.
 *
 * @returns {{ rss: number, heapUsed: number, stale: boolean }}
 */
function fallbackProcessMemory() {
	let heapUsed = lastGoodMemory ? lastGoodMemory.heapUsed : 0;
	let heapFloor = heapUsed;
	try {
		const stats = v8.getHeapStatistics();
		if (Number.isFinite(stats?.used_heap_size) && stats.used_heap_size >= 0) {
			heapUsed = stats.used_heap_size;
		}
		const totalHeap = Number.isFinite(stats?.total_heap_size) && stats.total_heap_size >= 0 ? stats.total_heap_size : 0;
		const external = Number.isFinite(stats?.external_memory) && stats.external_memory >= 0 ? stats.external_memory : 0;
		heapFloor = Math.max(heapUsed, totalHeap) + external;
	} catch {
		// Fall back to lastGoodMemory (or zeroes if never sampled) without throwing.
	}
	const rss = lastGoodMemory !== null
		? Math.max(lastGoodMemory.rss, heapFloor)
		: heapFloor;
	return { rss, heapUsed, stale: true };
}

/**
 * Read process memory for the 1 Hz pressure tick without letting transient OS
 * failures (notably EMFILE on Linux /proc/self/statm inside libuv's
 * uv_resident_set_memory) crash the worker timer.
 *
 * When process.memoryUsage() throws, process.memoryUsage.rss() is not called
 * because it opens the same proc file. Non-finite or non-positive rss readings
 * also fall back rather than overwriting lastGoodMemory with zero.
 *
 * @returns {{ rss: number, heapUsed: number, stale: boolean }}
 */
export function readProcessMemory() {
	try {
		const mem = process.memoryUsage();
		if (Number.isFinite(mem?.rss) && mem.rss > 0) {
			const heapUsed = Number.isFinite(mem?.heapUsed) && mem.heapUsed >= 0
				? mem.heapUsed
				: (lastGoodMemory ? lastGoodMemory.heapUsed : 0);
			lastGoodMemory = { rss: mem.rss, heapUsed };
			return { ...lastGoodMemory, stale: false };
		}
		return fallbackProcessMemory();
	} catch (err) {
		reportPressureSampleFailure('memory', err);
		return fallbackProcessMemory();
	}
}

export function resetPressureMemory() {
	lastGoodMemory = null;
	lastSampleErrorWarnAt.memory = null;
	lastSampleErrorWarnAt.tick = null;
	lastSampleErrorWarnAt.os = null;
}
