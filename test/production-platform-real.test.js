// What the platform members answer on the built runtime, beside the two
// development servers that share their contract.

import { createRequire } from 'node:module';
import { afterEach, describe, expect, it } from 'vitest';
import { connectRealClient } from './helpers/real-runtime.js';
import { serverSurfaces } from './helpers/server-surfaces.js';

const { version } = createRequire(import.meta.url)('../package.json');

const open = [];
afterEach(async () => {
	for (const stop of open.splice(0).reverse()) await stop();
});

async function start(boot, topic, count) {
	const server = await boot();
	open.push(() => server.stop());
	const clients = [];
	for (let i = 0; i < count; i++) {
		const client = await connectRealClient(server.wsUrl);
		open.push(() => client.close());
		client.send({ type: 'subscribe', topic, ref: 1 });
		expect(await client.waitFor((frame) => frame?.type === 'subscribed', 2000)).not.toBeNull();
		clients.push(client);
	}
	return { platform: server.platform, clients };
}

/** @param {any} platform @param {string} topic */
function socketsOf(platform, topic) {
	const sockets = [];
	platform.forEachSubscriber(topic, (ws) => { sockets.push(ws); });
	return sockets;
}

it('introspects the same members on the built server and createTestServer', async () => {
	const shapes = [];
	for (const [surface, boot] of serverSurfaces.slice(0, 2)) {
		const { platform } = await start(boot, 'shape', 1);
		const snapshot = platform.introspect();
		expect(snapshot.versions.adapter, surface).toBe(version);
		expect(snapshot.versions, surface).not.toBe(platform.introspect().versions);
		expect(snapshot.diagnostics, surface).toEqual({ retained: 0, recent: [] });
		shapes.push([Object.keys(snapshot), Object.keys(snapshot.pressure), Object.keys(snapshot.versions)]);
	}
	expect(shapes[0]).toEqual(shapes[1]);
});

describe.each(serverSurfaces)('platform on %s', (surface, boot) => {
	it('hands an error of the forEachSubscriber callback to the caller', async () => {
		const { platform } = await start(boot, 'walk', 3);
		const aborts = platform.closedWsAborts;
		const failure = new Error('slice failed');
		let calls = 0;
		expect(() => platform.forEachSubscriber('walk', () => { calls++; throw failure; })).toThrow(failure);
		expect(calls).toBe(1);
		expect(platform.closedWsAborts).toBe(aborts);
	});

	it.skipIf(surface === 'Vite dev')('skips a subscriber that is closing and visits the others', async () => {
		const { platform, clients } = await start(boot, 'leaving', 3);
		const [first, ...rest] = socketsOf(platform, 'leaving');
		first.close();
		const seen = [];
		platform.forEachSubscriber('leaving', (ws) => {
			ws.send(JSON.stringify({ type: 'walked', buffered: ws.getBufferedAmount() }));
			seen.push(ws);
		});
		expect(seen).toEqual(rest);
		for (const client of clients.slice(1)) {
			expect(await client.waitFor((frame) => frame?.type === 'walked', 2000)).not.toBeNull();
		}
	});

	it('grants no publish topic that subscribe refuses', async () => {
		const { platform, clients: [client] } = await start(boot, 'room', 1);
		const [socket] = socketsOf(platform, 'room');
		for (const [i, topic] of ['', 'a"b', 'a\\b', 'x'.repeat(257), 'a\nb', 'a' + String.fromCharCode(0xd800)].entries()) {
			expect(await platform.subscribe(socket, topic)).toBe('INVALID_TOPIC');
			expect(platform.grantPublish(socket, topic)).toBe(false);
			expect(platform.publishGrant(socket)).toBe(null);
			client.send({ type: 'game', event: 'move', data: 1, id: i });
			const denied = await client.waitFor((frame) => frame?.type === 'game-denied' && frame.id === i, 2000);
			expect(denied?.parsed.reason).toBe('FORBIDDEN');
		}
		expect(platform.grantPublish(socket, 'x'.repeat(256))).toBe(true);
		expect(platform.grantPublish(socket, 'a"b')).toBe(false);
		expect(platform.publishGrant(socket)).toBe('x'.repeat(256));
		expect(client.ws.readyState).toBe(1);
	});
});
