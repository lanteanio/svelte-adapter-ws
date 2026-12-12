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

it('validates close drain values in dev even though the transport owns the deadline', () => {
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	let plugin;
	try {
		for (const closeDrainTimeoutMs of [0, -1, 0.5, '400', NaN, Infinity, 0x80000000]) {
			expect(() => realtime({ closeDrainTimeoutMs })).toThrow('closeDrainTimeoutMs');
		}
		expect(warn).not.toHaveBeenCalled();
		plugin = realtime({ closeDrainTimeoutMs: 400 });
		realtime({ closeDrainTimeoutMs: 801 }).closeBundle();
		expect(warn).toHaveBeenCalledTimes(1);
		const message = warn.mock.calls[0][0];
		expect(message).toContain('not recognized by the dev plugin and ignored');
		expect(message).toContain('UWSPluginOptions');
		expect(message).not.toMatch(/closeDrainTimeoutMs|400|801/);
	} finally {
		plugin?.closeBundle();
		warn.mockRestore();
	}
});
