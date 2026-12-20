import { describe, expect, it, vi } from 'vitest';
import { connectRealClient } from './helpers/real-runtime.js';
import { serializeWsOptions } from '../src/index.js';
import { createTestServer } from '../src/testing.js';
import uws from '../src/vite.js';

describe.each(['closeOnBackpressureLimit', 'sendPingsAutomatically'])('%s', (option) => {
	it.each(['true', 'false', 1, 0, null])('requires a boolean on all option intake surfaces (%j)', async (value) => {
		const options = { [option]: value };
		const message = new RegExp(option + ' must be true or false');
		expect(() => serializeWsOptions(options, false)).toThrow(message);
		expect(() => uws(options)).toThrow(message);
		await expect(createTestServer(options).then(async (server) => {
			await server.close();
		})).rejects.toThrow(message);
	});

	it.each([true, false])('keeps an explicit boolean in production configuration (%j)', (value) => {
		expect(serializeWsOptions({ [option]: value }, false)[option]).toBe(value);
	});
});

it.each(['sendPingsAutomatically', 'closeOnBackpressureLimit'])('reports %s without rendering its value', async (key) => {
	const circular = {};
	circular.self = circular;
	const toJSON = vi.fn(() => 'secret');
	for (const value of [2n, circular, { toJSON }]) {
		const options = { [key]: value };
		const message = new RegExp(key + ' must be true or false');
		expect(() => serializeWsOptions(options, false)).toThrow(message);
		expect(() => uws(options)).toThrow(message);
		await expect(createTestServer(options).then(server => server.close())).rejects.toThrow(message);
	}
	expect(toJSON).not.toHaveBeenCalled();
});

it.each([1, 2, 3, 4, 5, 6, 7, 8.5, 961])('refuses idleTimeout %s on every surface', async idleTimeout => {
	const options = { idleTimeout };
	const range = /idleTimeout.*8 through 960/;
	await expect(createTestServer(options).then(server => server.close())).rejects.toThrow(range);
	expect(() => uws(options)).toThrow(range);
	expect(() => serializeWsOptions(options, false)).toThrow(/idleTimeout/);
});

it.each([0, 8, 960, undefined])('accepts idleTimeout %s on every surface', async idleTimeout => {
	const options = { idleTimeout };
	expect(serializeWsOptions(options, false).idleTimeout).toBe(idleTimeout ?? 120);
	expect(() => uws(options)).not.toThrow();
	const server = await createTestServer(options);
	try {
		const client = await connectRealClient(server.wsUrl);
		try {
			client.send({ type: 'subscribe', topic: 'idle', ref: 1 });
			expect(await client.waitFor(frame => frame?.type === 'subscribed' && frame.ref === 1)).toBeTruthy();
		} finally { client.close(); }
	} finally { await server.close(); }
});

describe.each(['maxBackpressure', 'compression'])('%s transport limits', (option) => {
	it.each(['0', 'false', 'shared', 1.5, -1, NaN, 2 ** 31, 2 ** 32, 2 ** 32 + 1, 2 ** 32 + 1024,
		...(option === 'maxBackpressure' ? [0] : [])])('rejects %s on every surface', async (value) => {
		const options = { [option]: value };
		expect(() => serializeWsOptions(options, false)).toThrow(option);
		expect(() => uws(options)).toThrow(option);
		await expect(createTestServer(options).then(server => server.close())).rejects.toThrow(option);
	});

	it('accepts the largest signed 32-bit value', async () => {
		const options = { [option]: 0x7fffffff };
		expect(serializeWsOptions(options, false)[option]).toBe(0x7fffffff);
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			expect(() => uws(options)).not.toThrow();
		} finally {
			warn.mockRestore();
		}
		const server = await createTestServer(options);
		await server.close();
	});
});

it.each([true, false, 0, 1])('preserves compression %s', (compression) => {
	expect(serializeWsOptions({ compression }, false).compression).toBe(compression);
});
