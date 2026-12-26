import v8 from 'node:v8';
import { afterEach, describe, expect, it, vi } from 'vitest';

const wallFixture = vi.hoisted(() => ({ limit: 'max', failWith: null }));

vi.mock('../src/runtime/handler/config.js', () => ({ closeHookRegistered: false }));
vi.mock('../src/runtime/utils/memory-wall.js', async (original) => {
	const actual = await original();
	return {
		...actual,
		createMemoryWallReader: () => actual.createMemoryWallReader({
			readFile(path) {
				if (wallFixture.failWith !== null) throw wallFixture.failWith;
				if (path === '/proc/self/cgroup') return '0::/';
				if (path === '/sys/fs/cgroup/memory.max') return wallFixture.limit;
				throw Object.assign(new Error('absent'), { code: 'ENOENT' });
			}
		})
	};
});

import { startPressureSampling, stopPressureSampling } from '../src/runtime/handler/pressure-metrics.js';
import { counters, pressureSnapshot } from '../src/runtime/handler/state.js';
import { setOperationalEventSink } from '../src/runtime/diagnostic.js';
import { ADAPTER_ERROR_IDS, ADAPTER_ERROR_REGISTRY } from '../src/runtime/error-registry.js';
import { processResourceProbes, createResourceGrowthAuditor } from '../src/runtime/leak-probes.js';
import { setRuntimeEnv } from '../src/runtime/runtime.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from './_helpers.js';

const MIB = 1024 * 1024;

function emfileError() {
	return Object.assign(new Error('EMFILE: too many open files, uv_resident_set_memory'), { code: 'EMFILE' });
}

afterEach(() => {
	wallFixture.limit = 'max';
	wallFixture.failWith = null;
	stopPressureSampling();
	counters.metricsSampleHook = null;
	setOperationalEventSink(null);
	releaseRuntimeClock();
	vi.restoreAllMocks();
	vi.useRealTimers();
});

describe('pressure sampler EMFILE containment', () => {

	it('preserves lastGoodMemory when process.memoryUsage() returns zero or non-finite rss', () => {
		vi.useFakeTimers();
		installFakeRuntimeClock();

		let reading = { rss: 120 * MIB, heapUsed: 30 * MIB, heapTotal: 40 * MIB, external: 2 * MIB, arrayBuffers: 0 };
		vi.spyOn(process, 'memoryUsage').mockImplementation(() => {
			if (reading === null) throw emfileError();
			return reading;
		});
		vi.spyOn(v8, 'getHeapStatistics').mockReturnValue({
			heap_size_limit: 512 * MIB,
			used_heap_size: 30 * MIB,
			total_heap_size: 48 * MIB,
			external_memory: 2 * MIB
		});

		startPressureSampling({ sampleIntervalMs: 1000 }, { psi: false, cpuThrottle: false });

		vi.advanceTimersByTime(1000);
		expect(pressureSnapshot.memoryMB).toBe(120);

		reading = { rss: 0, heapUsed: 30 * MIB, heapTotal: 40 * MIB, external: 2 * MIB, arrayBuffers: 0 };
		vi.advanceTimersByTime(1000);
		expect(pressureSnapshot.memoryMB).toBe(120);
		expect(counters.lastResidentBytes).toBe(120 * MIB);

		reading = { rss: Number.NaN, heapUsed: 30 * MIB, heapTotal: 40 * MIB, external: 2 * MIB, arrayBuffers: 0 };
		vi.advanceTimersByTime(1000);
		expect(pressureSnapshot.memoryMB).toBe(120);

		// A subsequent EMFILE still sees the preserved 120 MiB baseline rather than 0.
		reading = null;
		vi.advanceTimersByTime(1000);
		expect(pressureSnapshot.memoryMB).toBe(120);
	});

	it('falls back to V8 heap statistics when EMFILE occurs before any baseline sample', () => {
		vi.useFakeTimers();
		installFakeRuntimeClock();
		const events = [];
		setOperationalEventSink((record) => { events.push(record); });

		let failing = true;
		vi.spyOn(process, 'memoryUsage').mockImplementation(() => {
			if (failing) throw emfileError();
			return { rss: 88 * MIB, heapUsed: 20 * MIB, heapTotal: 32 * MIB, external: MIB, arrayBuffers: 0 };
		});
		vi.spyOn(v8, 'getHeapStatistics').mockReturnValue({
			heap_size_limit: 512 * MIB,
			used_heap_size: 32 * MIB,
			total_heap_size: 48 * MIB,
			external_memory: 4 * MIB
		});

		startPressureSampling({ sampleIntervalMs: 1000 }, { psi: false, cpuThrottle: false });

		expect(() => vi.advanceTimersByTime(1000)).not.toThrow();
		expect(pressureSnapshot.memoryMB).toBe(52);
		expect(counters.lastResidentBytes).toBe(52 * MIB);
		expect(events).toHaveLength(1);
		expect(events[0].attributes.error.code).toBe('EMFILE');

		failing = false;
		expect(() => vi.advanceTimersByTime(1000)).not.toThrow();
		expect(pressureSnapshot.memoryMB).toBe(88);
		expect(counters.lastResidentBytes).toBe(88 * MIB);
	});

	it('indexes pressure.sample-failed in the error registry', () => {
		const entry = ADAPTER_ERROR_REGISTRY.find((candidate) => candidate.id === ADAPTER_ERROR_IDS.PRESSURE_SAMPLE);
		expect(entry).toBeTruthy();
		expect(entry.event).toBe('pressure.sample-failed');
		expect(entry.component).toBe('runtime.pressure');
		expect(entry.severity).toBe('warn');
		expect(entry.sources).toContain('src/runtime/handler/pressure-metrics.js');
	});
});

describe('leak-probes EMFILE containment', () => {
	it('keeps processResourceProbes alive on EMFILE, reflects external-memory growth, and recovers', () => {
		let mode = 'baseline';
		vi.spyOn(process, 'memoryUsage').mockImplementation(() => {
			if (mode === 'emfile') throw emfileError();
			if (mode === 'recovered') {
				return { rss: 72 * MIB, heapUsed: 18 * MIB, heapTotal: 28 * MIB, external: 2 * MIB, arrayBuffers: 512 * 1024 };
			}
			return { rss: 80 * MIB, heapUsed: 20 * MIB, heapTotal: 32 * MIB, external: 3 * MIB, arrayBuffers: MIB };
		});
		let heapStats = {
			heap_size_limit: 512 * MIB,
			used_heap_size: 25 * MIB,
			total_heap_size: 36 * MIB,
			external_memory: 4 * MIB
		};
		vi.spyOn(v8, 'getHeapStatistics').mockImplementation(() => heapStats);

		const probes = processResourceProbes();
		const readAll = () => Object.fromEntries(probes.map((probe) => [probe.name, probe.read()]));

		expect(readAll()).toMatchObject({
			rss: 80 * MIB,
			heapUsed: 20 * MIB,
			external: 3 * MIB,
			arrayBuffers: MIB
		});

		mode = 'emfile';
		expect(readAll()).toMatchObject({
			rss: 80 * MIB,
			heapUsed: 25 * MIB,
			external: 4 * MIB,
			arrayBuffers: MIB
		});

		// External-memory growth pushing total_heap_size + external_memory past prior RSS raises rss probe.
		heapStats = { ...heapStats, total_heap_size: 40 * MIB, external_memory: 90 * MIB };
		expect(readAll()).toMatchObject({
			rss: 130 * MIB,
			heapUsed: 25 * MIB,
			external: 90 * MIB,
			arrayBuffers: MIB
		});

		mode = 'recovered';
		expect(readAll()).toMatchObject({
			rss: 72 * MIB,
			heapUsed: 18 * MIB,
			external: 2 * MIB,
			arrayBuffers: 512 * 1024
		});
	});

	it('isolates a throwing probe inside createResourceGrowthAuditor so sibling probes stay synchronized and still detect leaks', () => {
		let beforeCount = 0;
		let afterCount = 0;
		let middleTick = 0;
		const reports = [];
		const auditor = createResourceGrowthAuditor({
			probes: [
				{ name: 'leakyBefore', read: () => ++beforeCount },
				{
					name: 'flakyMiddle',
					read: () => {
						middleTick++;
						if (middleTick === 1) return 10;
						throw emfileError();
					}
				},
				{ name: 'leakyAfter', read: () => ++afterCount }
			],
			onGrowth: (report) => { reports.push(report); }
		});

		expect(() => {
			for (let i = 0; i < 12; i++) auditor.runOnce();
		}).not.toThrow();

		expect(auditor.stats.ticks).toBe(12);
		expect(auditor.stats.samples).toBe(12);

		const beforeReports = reports.filter((r) => r.name === 'leakyBefore');
		const afterReports = reports.filter((r) => r.name === 'leakyAfter');
		const middleReports = reports.filter((r) => r.name === 'flakyMiddle');

		expect(beforeReports.length).toBeGreaterThan(0);
		expect(afterReports.length).toBe(beforeReports.length);
		expect(afterReports.map((r) => r.n)).toEqual(beforeReports.map((r) => r.n));
		expect(afterReports[afterReports.length - 1]).toMatchObject({ n: 12, leaking: true });
		expect(middleReports).toEqual([]);
	});
});
