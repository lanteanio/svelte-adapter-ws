import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import WebSocket from 'ws';
import { expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';
import { createTestServer } from '../src/testing.js';

async function start(surface) {
	if (surface === 'built') {
		const payload = buildRuntime({
			replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
			wsHandlerSource: 'export const peers = []; export function open(ws) { peers.push(ws); }'
		});
		try {
			const runtime = await bootRuntime(payload);
			const { peers } = await import(pathToFileURL(join(payload.dir, 'server/ws-handler.js')).href);
			return {
				peers, url: 'ws://127.0.0.1:' + runtime.port + '/ws',
				async close() { try { await runtime.close(); } finally { payload.cleanup(); } }
			};
		} catch (error) { payload.cleanup(); throw error; }
	}
	const peers = [];
	const handler = { open(ws) { peers.push(ws); } };
	if (surface === 'testing') {
		const server = await createTestServer({ handler });
		return { peers, url: server.wsUrl, close: () => server.close() };
	}
	const dev = await bootViteDev({ handler });
	return {
		peers, url: 'ws://127.0.0.1:' + dev.port + '/ws',
		origin: 'http://127.0.0.1:' + dev.port, close: () => dev.close()
	};
}

it.each(['built', 'testing', 'vite'])('exposes socket control and binary range operations on %s', async surface => {
	const server = await start(surface);
	const clients = [];
	try {
		for (let i = 0; i < 2; i++) {
			const client = new WebSocket(server.url, { origin: server.origin });
			clients.push(client);
			await once(client, 'open');
		}
		const [socket, other] = server.peers;
		expect(socket.getRemotePort()).toBe(clients[0]._socket.localPort);
		const bytes = new Uint8Array([0, 10, 11, 12, 13, 14, 15, 0]);
		const view = new DataView(bytes.buffer, 1, 2);
		const ping = once(clients[0], 'ping');
		expect(socket.cork(() => { expect(socket.ping(view)).toBe(1); })).toBe(socket);
		expect([...(await ping)[0]]).toEqual([10, 11]);
		expect(() => socket.ping('a'.repeat(126))).toThrow(RangeError);
		expect(socket.sendFirstFragment(view, true)).toBe(1);
		bytes[1] = 99;
		expect(socket.sendFragment(new Uint16Array(bytes.buffer, 4, 1))).toBe(1);
		const separate = once(clients[0], 'message');
		socket.send('independent');
		expect((await separate)[0].toString()).toBe('independent');
		const message = once(clients[0], 'message');
		const shared = new SharedArrayBuffer(1);
		new Uint8Array(shared)[0] = 15;
		expect(socket.sendLastFragment(shared)).toBe(1);
		const [frame, binary] = await message;
		expect(binary).toBe(true);
		expect([...frame]).toEqual([10, 11, 13, 14, 15]);
		expect(() => socket.sendFragment('orphan')).toThrow(TypeError);
		const name = new TextEncoder().encode('!room?');
		const range = new DataView(name.buffer, 1, 4);
		socket.subscribe('room');
		expect(socket.isSubscribed(name)).toBe(false);
		expect(socket.isSubscribed(range)).toBe(true);
		expect(socket.unsubscribe(name.subarray(1, 5))).toBe(true);
		expect(socket.isSubscribed('room')).toBe(false);
		expect(socket.getTopics()).not.toContain('room');
		expect(socket.unsubscribe('room')).toBe(false);

		const sharedTopic = new SharedArrayBuffer(4);
		new Uint8Array(sharedTopic).set(name.subarray(1, 5));
		socket.subscribe('room');
		expect(socket.isSubscribed(sharedTopic)).toBe(true);
		expect(socket.unsubscribe(new Uint16Array(sharedTopic))).toBe(true);
		expect(socket.isSubscribed(range)).toBe(false);
		socket.subscribe('�');
		expect(socket.isSubscribed(new Uint8Array([0xff]))).toBe(false);
		expect(socket.unsubscribe(new Uint8Array([0xff]))).toBe(false);
		expect(socket.unsubscribe(new TextEncoder().encode('�').buffer)).toBe(true);

		other.subscribe('payload');
		const broadcast = once(clients[1], 'message');
		expect(socket.publish('payload', view, true)).toBe(true);
		expect([...(await broadcast)[0]]).toEqual([99, 11]);
	} finally {
		clients.forEach(client => client.terminate());
		await server.close();
	}
}, 30000);
