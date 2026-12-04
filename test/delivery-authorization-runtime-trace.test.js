import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { exploreDeliveryConformance, runDeliveryConformanceTrace } from '../src/sim.js';
import { createDeliveryConformanceDriver } from '../src/sim-delivery-conformance.js';
import { createWorkerDeliveryBoundary } from '../src/runtime/handler/delivery-authorization.js';

const bundle = JSON.parse(readFileSync(new URL('../test-vectors/delivery-authorization-traces.json', import.meta.url), 'utf8'));

function sutFactory(cfg, scheduler) {
	const worker = createWorkerDeliveryBoundary({
		maxBackpressure: cfg.maxPendingBytes,
		closeOnBackpressureLimit: cfg.closeOnOverflow
	});
	return createDeliveryConformanceDriver(cfg, scheduler, worker);
}

describe('conformance at the production worker delivery boundary', () => {
	for (const trace of bundle.traces) {
		it(`replays ${trace.id}`, async () => {
			const result = await runDeliveryConformanceTrace(trace, { sutFactory });
			expect(result.firstMismatch, result.firstMismatch?.detail).toBeNull();
			expect(result.ok).toBe(true);
		});
	}

	it('explores 120 histories against the worker delivery boundary', async () => {
		const result = await exploreDeliveryConformance({ sutFactory, count: 120, startSeed: 2587 });
		expect(result.firstMismatch).toBeNull();
		expect(result.historiesChecked).toBe(120);
	});
});
