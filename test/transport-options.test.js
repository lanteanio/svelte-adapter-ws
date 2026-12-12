import { describe, expect, it, vi } from 'vitest';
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

// The ws timer has no native route registration range restriction.
it.each([1, 7, 961])('preserves an existing ws idle timeout of %i seconds', async (idleTimeout) => {
	expect(serializeWsOptions({ idleTimeout }, false).idleTimeout).toBe(idleTimeout);
	const server = await createTestServer({ idleTimeout });
	await server.close();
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
