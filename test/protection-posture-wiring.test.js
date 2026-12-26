import { createServer, request } from 'node:http';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { reportingRuntime } from './helpers/reporting-runtime.js';
import { normalizePressureThresholds, samplePressureOnce } from '../src/runtime/handler/pressure.js';
import { counters, pressureListeners, pressureSnapshot, publishRateListeners, topicPublishStats } from '../src/runtime/handler/state.js';
import { createPosture } from '../src/runtime/utils/pressure.js';
import { createUpgradeAdmission } from '../src/runtime/utils/upgrade-admission.js';

// Publish rate is the cheapest signal to drive from outside: one counter, no
// connection set to populate. Every other signal is disabled so the sample's
// reason is exactly what this test put there.
const THRESHOLDS = normalizePressureThresholds({
	publishRatePerSec: 1,
	memoryHeapUsedRatio: false,
	subscriberRatio: false,
	psiCpuSome: false,
	psiMemoryFull: false,
	psiIoFull: false,
	cpuThrottledRatio: false
});

/** Drive one sample with (or without) publish load. */
function sample(active) {
	counters.publishCountWindow = active ? 10 : 0;
	samplePressureOnce(THRESHOLDS);
}

beforeEach(() => {
	counters.activePosture = null;
	counters.postureExportHook = null;
	counters.lastBasePressureReason = 'NONE';
	counters.publishCountWindow = 0;
	counters.totalSubscriptions = 0;
	counters.leaseSaturationPeak = 0;
	counters.droppedFramesWindow = 0;
	counters.droppedBytesWindow = 0;
	counters.egressDeliveriesWindow = 0;
	counters.egressBytesWindow = 0;
	counters.egressRefusedTopicWindow = 0;
	counters.egressRefusedTenantWindow = 0;
	topicPublishStats.clear();
	pressureListeners.clear();
	publishRateListeners.clear();
	pressureSnapshot.reason = 'NONE';
	pressureSnapshot.active = false;
});

describe('the live sampler carries the posture', () => {
	it('leaves the snapshot untouched while no posture is engaged', () => {
		sample(true);
		expect(pressureSnapshot.reason).toBe('PUBLISH_RATE');
		sample(false);
		expect(pressureSnapshot.reason).toBe('NONE');
	});

	it('layers CAPACITY onto the reported reason once the posture is engaged', () => {
		counters.activePosture = createPosture({
			admission: createUpgradeAdmission({ maxConcurrent: 2 }),
			getThresholds: () => THRESHOLDS,
			pin: 'elevated'
		});
		sample(false);
		// The base reason is NONE on an idle worker; the engaged posture is what
		// makes the snapshot report CAPACITY.
		expect(counters.lastBasePressureReason).toBe('NONE');
		expect(pressureSnapshot.reason).toBe('CAPACITY');
		expect(pressureSnapshot.active).toBe(true);
	});

	it('keeps MEMORY ahead of CAPACITY, and records the base reason unlayered', () => {
		counters.activePosture = createPosture({
			admission: createUpgradeAdmission({ maxConcurrent: 2 }),
			getThresholds: () => THRESHOLDS,
			pin: 'siege'
		});
		// A zero memory threshold fires on any reading, which is the cheapest
		// way to force the MEMORY branch without filling a heap.
		const memoryThresholds = normalizePressureThresholds({
			memoryHeapUsedRatio: 0,
			publishRatePerSec: false,
			subscriberRatio: false,
			psiCpuSome: false,
			psiMemoryFull: false,
			psiIoFull: false,
			cpuThrottledRatio: false
		});
		samplePressureOnce(memoryThresholds);
		expect(counters.lastBasePressureReason).toBe('MEMORY');
		expect(pressureSnapshot.reason).toBe('MEMORY');
	});

	it('ticks the posture from the BASE reason, so an auto level can still relax', () => {
		counters.activePosture = createPosture({
			admission: createUpgradeAdmission({ maxConcurrent: 2 }),
			getThresholds: () => THRESHOLDS
		});
		// Sustained publish load escalates to elevated.
		for (let i = 0; i < 5; i++) sample(true);
		expect(counters.activePosture.level).toBe('elevated');
		// From here the REPORTED reason is CAPACITY on every sample. Ticking on
		// that layered reason would mean the machine never sees a calm sample
		// and the level could never come back down; ticking on the base reason
		// relaxes it. A long quiet stretch is the discriminator.
		sample(false);
		expect(pressureSnapshot.reason).toBe('CAPACITY');
		expect(counters.lastBasePressureReason).toBe('NONE');
		for (let i = 0; i < 20; i++) sample(false);
		expect(counters.activePosture.level).toBe('normal');
		expect(pressureSnapshot.reason).toBe('NONE');
	});

	it('pushes the export heartbeat once per sample, and only when one is configured', () => {
		let pushes = 0;
		sample(false);
		expect(pushes).toBe(0);
		counters.postureExportHook = () => { pushes++; };
		sample(false);
		sample(true);
		sample(false);
		expect(pushes).toBe(3);
	});
});

// Exercise the emitted HTTP upgrade handler over loopback. Keep the queue
// and permission checks real, including handshakes refused before admission.
function upgrade(port) {
	return new Promise((resolve, reject) => {
		const req = request({
			host: '127.0.0.1', port, path: '/ws',
			headers: {
				Origin: 'https://example.test', Upgrade: 'websocket', Connection: 'Upgrade',
				'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==', 'Sec-WebSocket-Version': '13'
			}
		});
		req.on('error', reject);
		req.on('response', response => {
			response.resume();
			resolve([response.statusCode, response.headers['retry-after']]);
		});
		req.on('upgrade', (_response, socket) => {
			socket.destroy();
			reject(new Error('Unexpected successful upgrade'));
		});
		req.end();
	});
}

it('separates handshake, connection and queue pressure from per-IP rate limits', async () => {
	let factory;
	const runtime = await reportingRuntime({
		total: 0,
		options: {
			protection: 'auto', upgradeRateLimit: 1,
			upgradeAdmission: { maxConcurrent: 1, maxConnections: 1, waitingRoom: { retryAfterSeconds: 8 } }
		},
		configure: async load => {
			factory = vi.spyOn(await load('utils/upgrade-admission'), 'createUpgradeAdmission');
		}
	});
	const server = createServer();
	try {
		const { load } = runtime;
		const { platform } = await load('handler/platform');
		const { handleUpgrade } = await load('handler/realtime');
		const { counters } = await load('handler/state');
		const machine = counters.activePosture;
		const capacity = vi.spyOn(machine, 'recordCapacityReject');
		const rateLimit = vi.spyOn(machine, 'recordRateLimitReject');
		const admission = factory.mock.results[0].value;
		server.on('upgrade', handleUpgrade);
		await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
		const { port } = server.address();
		expect(platform.protection).toBe('normal');
		expect(admission.tryAcquire()).toBe(true);
		expect(await upgrade(port)).toEqual([503, '9']);
		admission.release();
		expect(capacity).toHaveBeenCalledOnce();

		// With the same RNG draw an elevated worker widens the retry band.
		for (let i = 0; i < 5; i++) machine.tick({ active: true });
		expect(platform.protection).toBe('elevated');
		expect(admission.tryAcquireConnection()).toBe(true);
		expect(await upgrade(port)).toEqual([503, '10']);
		admission.releaseConnection();
		expect(capacity).toHaveBeenCalledTimes(2);

		// Emulate a full deferred queue at the gate. The production handler
		// must release the permits held for that upgrade and charge capacity.
		vi.spyOn(admission, 'admit').mockReturnValueOnce(null);
		expect(await upgrade(port)).toEqual([503, '10']);
		expect(capacity).toHaveBeenCalledTimes(3);
		expect((await upgrade(port))[0]).toBe(429);
		expect(rateLimit).toHaveBeenCalledOnce();
		expect(capacity).toHaveBeenCalledTimes(3);
		expect(admission.inFlight).toBe(0);
	} finally {
		server.closeAllConnections();
		await new Promise(resolve => server.close(resolve));
		runtime.cleanup();
	}
}, 60000);

it('refuses under siege before acquiring a slot, then stops auditors before releasing the posture listener', async () => {
	let factory, consistency, growth;
	const runtime = await reportingRuntime({
		total: 0,
		options: {
			protection: 'siege', postureExport: '/local', resourceGrowthAuditIntervalMs: 1000,
			upgradeAdmission: { maxConcurrent: 1, waitingRoom: { retryAfterSeconds: 8 } }
		},
		configure: async load => {
			factory = vi.spyOn(await load('utils/upgrade-admission'), 'createUpgradeAdmission');
			consistency = vi.spyOn(await load('auditor'), 'createConsistencyAuditor');
			growth = vi.spyOn(await load('leak-probes'), 'createResourceGrowthAuditor');
		}
	});
	const server = createServer();
	try {
		const { load, sockets } = runtime;
		const lifecycle = await load('handler/lifecycle');
		const { handleUpgrade } = await load('handler/realtime');
		const { counters } = await load('handler/state');
		const { platform } = await load('handler/platform');
		const acquire = vi.spyOn(factory.mock.results[0].value, 'tryAcquire');
		const capacity = vi.spyOn(counters.activePosture, 'recordCapacityReject');
		server.on('upgrade', handleUpgrade);
		await lifecycle.start(server, '127.0.0.1', 0);
		expect(platform.protection).toBe('siege');
		expect(await upgrade(server.address().port)).toEqual([503, '11']);
		expect(capacity).not.toHaveBeenCalled();
		expect(acquire).not.toHaveBeenCalled();

		const { snapshot } = consistency.mock.calls[0][0];
		counters.totalSubscriptions = 3;
		expect(snapshot({ offset: 0, limit: 16 }).totalSubscriptions).toBe(3);
		counters.totalSubscriptions = 0;
		const names = growth.mock.calls[0][0].probes.map(probe => probe.name);
		expect(names).toEqual(expect.arrayContaining([
			'wsConnections', 'topicPublishStats', 'lastPublishWarnAt', 'decodeCache', 'envelopePrefixCache', 'staticCache'
		]));
		expect(names).not.toContain('topicSeqs');
		expect(names).not.toContain('sharedTopics');

		const stopAudit = vi.spyOn(counters.consistencyAuditor, 'stop');
		const stopGrowth = vi.spyOn(counters.resourceGrowthAuditor, 'stop');
		const closed = vi.fn();
		server.once('close', closed);
		const stopping = lifecycle.shutdown();
		// The listener stays for a moment, for connections that are already on their way.
		await vi.waitFor(() => [...runtime.timers].find((timer) => !timer.repeat && timer.delay === 20).fire());
		await stopping;
		expect(stopAudit).toHaveBeenCalledOnce();
		expect(stopGrowth).toHaveBeenCalledOnce();
		expect(sockets[0].close).not.toHaveBeenCalled();
		await lifecycle.closeConnections();
		expect(closed).toHaveBeenCalledBefore(sockets[0].close);
		expect(counters.postureExporter).toBeNull();
		expect(counters.postureExportHook).toBeNull();
	} finally {
		server.closeAllConnections();
		if (server.listening) await new Promise(resolve => server.close(resolve));
		runtime.cleanup();
	}
}, 60000);
