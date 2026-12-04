import { expect, it, vi } from 'vitest';
import { serializeWsOptions } from '../src/index.js';
import { createTestServer } from '../src/testing.js';
import realtime from '../src/vite.js';

it('uses a five second close drain by default and preserves explicit values', () => {
	expect(serializeWsOptions(null, false).closeDrainTimeoutMs).toBe(5000);
	expect(serializeWsOptions({ closeDrainTimeoutMs: 400 }, false).closeDrainTimeoutMs).toBe(400);
	expect(serializeWsOptions({ closeDrainTimeoutMs: 0x7fffffff }, false).closeDrainTimeoutMs).toBe(0x7fffffff);
});

it.each([0, -1, 0.5, 400.5, '400', NaN, Infinity, 0x80000000])(
	'refuses invalid close drain timeout %s on the adapter and the test server',
	async (closeDrainTimeoutMs) => {
		const options = { closeDrainTimeoutMs };
		expect(() => serializeWsOptions(options, false)).toThrow('websocket.closeDrainTimeoutMs');
		await expect(createTestServer(options)).rejects.toThrow('createTestServer option closeDrainTimeoutMs');
	}
);

it.each([0, 0x80000000])('refuses the outbound backpressure ceiling %s in the harness', async (maxBackpressure) => {
	await expect(createTestServer({ maxBackpressure })).rejects.toThrow('createTestServer option maxBackpressure');
});

it.each([0, 400])('ignores the adapter close drain option in dev (%s)', (closeDrainTimeoutMs) => {
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	try {
		expect(() => realtime({ closeDrainTimeoutMs })).not.toThrow();
		expect(warn).toHaveBeenCalledWith(expect.stringContaining('closeDrainTimeoutMs - not recognized by the dev plugin and ignored'));
	} finally {
		warn.mockRestore();
	}
});
