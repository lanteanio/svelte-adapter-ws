import { Server } from 'node:net';
import { afterEach, expect, it, vi } from 'vitest';
import { connectRealClient, startRealRuntime } from './helpers/real-runtime.js';

let server;
afterEach(async () => {
	await server?.stop();
	vi.unstubAllEnvs();
});

it('lets the kernel choose a distinct port for each live fixture', async () => {
	vi.stubEnv('ADDRESS_HEADER', 'x-before');
	const listen = vi.spyOn(Server.prototype, 'listen');
	const boots = await Promise.allSettled([
		startRealRuntime({ variant: 'default' }),
		startRealRuntime({ variant: 'hookcrash', env: { ADDRESS_HEADER: 'x-fixture-address' } })
	]);
	try {
		const ports = new Set();
		for (const boot of boots) {
			if (boot.status === 'rejected') throw boot.reason;
			const { port, handler } = boot.value;
			const index = listen.mock.contexts.indexOf(handler.server);
			expect(listen.mock.calls[index]?.[0]).toBe(0);
			expect(port).toBeGreaterThan(0);
			expect(handler.server.address().port).toBe(port);
			ports.add(port);
		}
		expect(ports.size).toBe(2);
		const first = await import('./fixture/build/handler/config.js');
		const second = await import('./fixture/build-hook-crash/handler/config.js');
		expect(first.address_header).toBe('');
		expect(second.address_header).toBe('x-fixture-address');
	} finally {
		listen.mockRestore();
		for (const boot of boots) {
			if (boot.status === 'fulfilled') await boot.value.stop();
		}
	}
	expect(process.env.ADDRESS_HEADER).toBe('x-before');
}, 120000);

it('restores the environment when a cached fixture rejects another configuration', async () => {
	vi.stubEnv('ADDRESS_HEADER', 'x-before');
	server = await startRealRuntime({ variant: 'default' });
	await server.stop();
	await expect(startRealRuntime({ variant: 'default', env: { ADDRESS_HEADER: 'x-other' } }))
		.rejects.toThrow(/ADDRESS_HEADER/);
	expect(process.env.ADDRESS_HEADER).toBe('x-before');
}, 120000);

it('restores the original accounting owner when a cached fixture boots again', async () => {
	server = await startRealRuntime({ variant: 'default' });
	const original = globalThis[Symbol.for('adapter-uws.subscription-accounting-hook')];
	expect(typeof original).toBe('function');
	await server.stop();

	server = await startRealRuntime({ variant: 'hookcrash', env: { ADDRESS_HEADER: 'x-fixture-address' } });
	const other = await import('./fixture/build-hook-crash/handler/state.js');
	expect(globalThis[Symbol.for('adapter-uws.subscription-accounting-hook')]).not.toBe(original);
	await server.stop();
	const otherTotal = other.counters.totalSubscriptions;

	server = await startRealRuntime({ variant: 'default' });
	const state = await import('./fixture/build/handler/state.js');
	const client = await connectRealClient(server.wsUrl);
	try {
		const before = state.counters.totalSubscriptions;
		client.send({ type: 'membership-probe', mode: 'tracked', topic: '__probe:restart', nonce: 1 });
		expect(await client.waitFor((frame) => frame?.event === 'membership-done' && frame.data?.nonce === 1)).not.toBeNull();
		expect(state.counters.totalSubscriptions).toBe(before + 1);
		expect(other.counters.totalSubscriptions).toBe(otherTotal);
		expect(globalThis[Symbol.for('adapter-uws.subscription-accounting-hook')]).toBe(original);

		client.send({ type: 'membership-probe', mode: 'tracked-leave', topic: '__probe:restart', nonce: 2 });
		expect(await client.waitFor((frame) => frame?.event === 'membership-done' && frame.data?.nonce === 2)).not.toBeNull();
		expect(state.counters.totalSubscriptions).toBe(before);
		expect(other.counters.totalSubscriptions).toBe(otherTotal);
	} finally {
		client.close();
	}
}, 120000);
