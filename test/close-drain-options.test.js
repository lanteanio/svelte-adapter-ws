import { expect, it } from 'vitest';
import { serializeWsOptions } from '../src/index.js';
import { createTestServer } from '../src/testing.js';
import realtime from '../src/vite.js';

it('uses a five second close drain by default and preserves explicit values', () => {
	expect(serializeWsOptions(null, false).closeDrainTimeoutMs).toBe(5000);
	expect(serializeWsOptions({ closeDrainTimeoutMs: 400 }, false).closeDrainTimeoutMs).toBe(400);
	expect(serializeWsOptions({ closeDrainTimeoutMs: 0x7fffffff }, false).closeDrainTimeoutMs).toBe(0x7fffffff);
});

it.each([0, -1, 0.5, 400.5, '400', NaN, Infinity, 0x80000000])(
	'refuses invalid close drain timeout %s on every surface',
	async (closeDrainTimeoutMs) => {
		const options = { closeDrainTimeoutMs };
		expect(() => serializeWsOptions(options, false)).toThrow('websocket.closeDrainTimeoutMs');
		await expect(createTestServer(options)).rejects.toThrow('createTestServer option closeDrainTimeoutMs');
		expect(() => realtime(options)).toThrow('dev plugin option closeDrainTimeoutMs');
	}
);

it('refuses a zero outbound backpressure ceiling in the harness', async () => {
	await expect(createTestServer({ maxBackpressure: 0 })).rejects.toThrow('createTestServer option maxBackpressure');
});
