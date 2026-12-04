import { once } from 'node:events';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { WebSocket } from 'ws';
import { expect, it, vi } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { DEFAULT_DELIVERY_PENDING_BYTES } from '../src/runtime/utils/delivery-authorization.js';
import { WS_CAPS } from '../src/runtime/utils/ws-symbols.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';

const topic = 'fanout-identity';
const capability = 'test.fanout-identity:1';
const codec = { capability, schemaVersion: 1, encode: () => Uint8Array.of(1) };

async function built(hooks) {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		files: { 'test-hooks.js': 'export const hooks = {};' },
		wsHandlerSource: `
			import { hooks } from '../test-hooks.js';
			export function init(context) { hooks.init(context); }
			export function open(ws) { hooks.open(ws); }
		`
	});
	try {
		const { hooks: installed } = await import(pathToFileURL(path.join(payload.dir, 'test-hooks.js')).href);
		Object.assign(installed, hooks);
		const server = await bootRuntime(payload);
		return {
			url: `ws://127.0.0.1:${server.port}/ws`,
			async close() { try { await server.close(); } finally { payload.cleanup(); } }
		};
	} catch (error) {
		payload.cleanup();
		throw error;
	}
}

async function harness(hooks) {
	const server = await createTestServer({ handler: hooks });
	return { url: server.wsUrl, close: server.close };
}

async function vite(hooks) {
	const server = await bootViteDev({ handler: hooks, pluginOptions: { allowedOrigins: '*' } });
	return { url: `ws://127.0.0.1:${server.port}/ws`, close: server.close };
}

async function exercise(boot, run) {
	let platform;
	const sockets = [];
	const peers = [];
	const server = await boot({
		init(context) { platform = context.platform; },
		open(ws) { sockets.push(ws); }
	});
	try {
		async function connect(caps = []) {
			const index = peers.length;
			const client = new WebSocket(server.url);
			const frames = [];
			client.on('message', (frame, binary) => {
				if (!binary) frames.push(JSON.parse(frame.toString()));
			});
			peers.push(client);
			await once(client, 'open');
			await expect.poll(() => sockets[index]).toBeDefined();
			const socket = sockets[index];
			client.send(JSON.stringify({ type: 'hello', caps }));
			if (caps.length) await expect.poll(() => socket.getUserData()[WS_CAPS]?.has(caps[0])).toBe(true);
			expect(await platform.subscribe(socket, topic)).toBeNull();
			return { client, socket, frames };
		}
		await run({ platform, connect, sockets });
	} finally {
		for (const peer of peers) peer.terminate();
		await server.close();
	}
}

it.each([
	['built stateless wire', built, codec],
	['built stateful wire', built, { ...codec, state: { onAttach: () => ({}) } }],
	['harness stateless wire', harness, codec],
	['harness stateful wire', harness, { ...codec, state: { onAttach: () => ({}) } }]
])('shares the JSON fallback across recipients on %s', async (_label, boot, wire) => {
	await exercise(boot, async ({ platform, connect, sockets }) => {
		await connect();
		await connect([capability]);
		await connect();
		const calls = [];
		platform.authorizeDelivery((socket, delivery) => { calls.push([socket, delivery]); return true; });
		platform.publishWire(topic, 'fallback', { value: 1 }, wire, { seq: false, relay: false });
		expect(calls.map(([socket, delivery]) => [sockets.indexOf(socket), delivery.binary])).toEqual([[0, false], [1, true], [2, false]]);
		expect(calls[0][1].data).toEqual({ value: 1 });
		expect(calls[2][1]).toBe(calls[0][1]);
	});
});

it.each(['publishWire', 'deliverReceived', 'publishBatched'])('shares each Vite %s envelope across recipients', async (lane) => {
	await exercise(vite, async ({ platform, connect, sockets }) => {
		await connect();
		await connect(['batch']);
		await connect();
		await connect(['batch']);
		const calls = new Map();
		platform.authorizeDelivery((socket, delivery) => {
			let events = calls.get(socket);
			if (!events) calls.set(socket, events = []);
			events.push(delivery);
			return true;
		});
		if (lane === 'publishBatched') {
			platform.publishBatched([{ topic, event: 'first', data: 1 }, { topic, event: 'second', data: 2 }]);
		} else if (lane === 'publishWire') {
			platform.publishWire(topic, 'first', 1, codec);
		} else {
			platform.deliverReceived(topic, 'first', 1);
		}
		expect(calls.size).toBe(4);
		const events = lane === 'publishBatched' ? ['first', 'second'] : ['first'];
		for (const socket of sockets) expect(calls.get(socket).map(({ event }) => event)).toEqual(events);
		for (let i = 0; i < events.length; i++) {
			expect(calls.get(sockets[0])[i]).toBe(calls.get(sockets[2])[i]);
			expect(calls.get(sockets[1])[i]).toBe(calls.get(sockets[3])[i]);
		}
	});
});

it.each([
	['production', built],
	['test harness', harness],
	['Vite', vite]
])('finishes the %s fan-out before a policy armed during serialization publishes again', async (_label, boot) => {
	await exercise(boot, async ({ platform, connect, sockets }) => {
		const a = await connect();
		const b = await connect();
		const calls = [];
		const data = {
			toJSON() {
				platform.authorizeDelivery((socket, delivery) => {
					calls.push([sockets.indexOf(socket), delivery.event]);
					if (socket === a.socket && delivery.event === 'outer') {
						platform.publish(topic, 'nested', 2, { seq: false, relay: false });
					}
					return true;
				});
				return 1;
			}
		};
		platform.publish(topic, 'outer', data, { seq: false, relay: false });
		expect(calls).toEqual([[0, 'outer'], [1, 'outer'], [0, 'nested'], [1, 'nested']]);
		for (const peer of [a, b]) {
			await expect.poll(() => peer.frames.filter((frame) => frame.topic === topic).map(({ event }) => event)).toEqual(['outer', 'nested']);
		}
	});
});

it('queues a Vite write at the backpressure limit and drops one byte above it', async () => {
	await exercise(vite, async ({ platform, connect }) => {
		const { client, socket, frames } = await connect();
		let buffered = DEFAULT_DELIVERY_PENDING_BYTES;
		const getBufferedAmount = Object.getOwnPropertyDescriptor(WebSocket.prototype, 'bufferedAmount').get;
		const pressure = vi.spyOn(WebSocket.prototype, 'bufferedAmount', 'get').mockImplementation(function () {
			return this === client ? getBufferedAmount.call(this) : buffered;
		});
		try {
			expect(platform.send(socket, topic, 'at-limit', 1)).toBe(0);
			buffered++;
			expect(platform.send(socket, topic, 'over-limit', 2)).toBe(2);
			buffered = 0;
			await expect.poll(() => frames.filter((frame) => frame.topic === topic).map(({ event }) => event)).toEqual(['at-limit']);
		} finally {
			pressure.mockRestore();
		}
	});
});
