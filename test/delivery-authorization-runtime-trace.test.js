import { readFileSync } from 'node:fs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { exploreDeliveryConformance, runDeliveryConformanceTrace } from '../src/sim.js';
import { buildProductionDeliveryTraceFactory } from './helpers/production-delivery-trace.js';

const bundle = JSON.parse(readFileSync(new URL('../test-vectors/delivery-authorization-traces.json', import.meta.url), 'utf8'));

describe('conformance through the built worker delivery paths', () => {
	let worker;
	// Building each distinct worker configuration loads a separate generated runtime.
	beforeAll(async () => {
		const generatedConfigs = [224, 384, 512].flatMap((maxPendingBytes) =>
			[false, true].map((closeOnOverflow) => ({ maxPendingBytes, closeOnOverflow })));
		worker = await buildProductionDeliveryTraceFactory([...bundle.traces.map((trace) => trace.config), ...generatedConfigs]);
	}, 120_000);
	afterAll(() => worker?.cleanup());

	for (const trace of bundle.traces) {
		it(`replays ${trace.id}`, async () => {
			const result = await runDeliveryConformanceTrace(trace, { sutFactory: worker.sutFactory });
			expect(result.firstMismatch, JSON.stringify(result.firstMismatch)).toBeNull();
			expect(result.ok).toBe(true);
		});
	}

	it('explores 120 histories against the worker delivery boundary', async () => {
		const result = await exploreDeliveryConformance({ sutFactory: worker.sutFactory, count: 120, startSeed: 2587 });
		expect(result.firstMismatch, JSON.stringify(result.firstMismatch)).toBeNull();
		expect(result.historiesChecked).toBe(120);
	});
});
