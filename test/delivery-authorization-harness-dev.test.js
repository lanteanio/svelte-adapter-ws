import { once } from 'node:events';
import { createServer } from 'node:http';
import WebSocket from 'ws';
import { expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import realtime from '../src/vite.js';

async function openHarness(handler) {
	const server = await createTestServer({ handler });
	return { url: server.wsUrl, close: server.close };
}

async function openDev(handler) {
	const httpServer = createServer();
	httpServer.listen(0, '127.0.0.1');
	await once(httpServer, 'listening');
	const close = () => new Promise((resolve) => httpServer.close(resolve));
	try {
		await realtime({ allowedOrigins: '*', handler: '/virtual-ws-handler' }).configureServer({
			httpServer,
			middlewares: { stack: [], use() {} },
			config: { root: process.cwd(), logger: { warn() {}, info() {}, error() {} }, server: {} },
			async ssrLoadModule() { return { default: handler, ...handler }; }
		});
		return { url: `ws://127.0.0.1:${httpServer.address().port}/ws`, close };
	} catch (error) {
		await close();
		throw error;
	}
}

it.each([
	['test harness', openHarness],
	['development', openDev]
])('uses the installed delivery policy for ordered platform sends on %s', async (_name, open) => {
	let platform;
	let socket;
	const decision = Promise.withResolvers();
	const calls = [];
	const frames = [];
	const hooks = {
		init({ platform: activePlatform }) {
			platform = activePlatform;
			platform.authorizeDelivery((recipient, delivery) => {
				expect(recipient).toBe(socket);
				calls.push(delivery);
				return delivery.event === 'first' ? decision.promise : true;
			});
		},
		open(ws) { socket = ws; }
	};
	const server = await open(hooks);
	let client;
	try {
		client = new WebSocket(server.url);
		client.on('message', (frame) => frames.push(JSON.parse(frame.toString())));
		await once(client, 'open');
		await expect.poll(() => socket).toBeDefined();
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		expect(platform.send(socket, 'room', 'first', 1)).toBe(0);
		platform.publish('room', 'second', 2);
		expect(platform.bufferedAmount(socket)).toBeGreaterThan(0);
		expect(calls.map(({ event }) => event)).toEqual(['first']);
		expect(frames.filter((frame) => frame.topic === 'room')).toEqual([]);
		decision.resolve(true);
		await expect.poll(() => frames.at(-1)?.event).toBe('second');
		expect(frames.filter((frame) => frame.topic === 'room').map(({ event }) => event)).toEqual(['first', 'second']);
		expect(calls.map(({ event }) => event)).toEqual(['first', 'second']);
		expect(platform.bufferedAmount(socket)).toBe(0);
	} finally {
		client?.terminate();
		await server.close();
	}
});
