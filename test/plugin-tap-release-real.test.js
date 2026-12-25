// A connection that gives a presence channel back, or loses it, stops observing
// the topic, also when a request for the channel still waits.
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished, vi } from 'vitest';
import * as handler from './fixture/src/hooks.ws.plugin-taps.js';
import { connectRealClient, hasUWS, startRealRuntime } from './helpers/real-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';
import { createPresence } from '../src/plugins/presence/server.js';

const surfaces = [
	...(hasUWS ? [
		['built production', async () => {
			const runtime = await startRealRuntime({ variant: 'plugintaps' });
			return { url: runtime.wsUrl, stop: () => runtime.stop() };
		}],
		['createTestServer', async () => {
			const { createTestServer } = await import('../src/testing.js');
			const server = await createTestServer({ handler, authorizeWireSubscribe: false });
			return { url: server.wsUrl, stop: () => server.close() };
		}]
	] : []),
	['Vite dev', async () => {
		const dev = await bootViteDev({ handler: { ...handler }, pluginOptions: { allowedOrigins: '*', authorizeWireSubscribe: false } });
		return { url: 'ws://127.0.0.1:' + dev.port + '/ws', stop: () => dev.close() };
	}]
];

const wait = (check, ms = 4000) => vi.waitFor(check, { timeout: ms, interval: 10 });

describe.each(surfaces)('leaving presence with an open socket on %s', (name, start) => {
	let server, room = 0;
	const peers = [];
	beforeAll(async () => { server = await start(); }, 400_000);
	afterAll(() => server?.stop());
	afterEach(() => { for (const peer of peers.splice(0)) peer.close(); });
	const newRoom = () => 'left-' + ++room;

	it.each([
		['is dropped when the page gives the channel back', 'unsubscribe', '__presence:', 0],
		['still comes when only the member leaves', 'presence-leave', '', 1]
	])('a presence snapshot that waits for its authorization %s', async (how, type, prefix, states) => {
		const topic = newRoom(), page = await connectRealClient(server.url);
		peers.push(page);
		const count = name => page.frames.map(raw => JSON.parse(raw)).filter(frame => frame.topic === '__presence:' + name && frame.event === 'state').length;
		if (type === 'presence-leave') {
			page.send({ type: 'presence-join', topic });
			await wait(() => expect(count(topic)).toBe(1));
			page.frames.length = 0;
		}
		page.send({ type: 'hold', topic });
		page.send({ type: 'presence-snapshot', topic });
		await wait(() => expect(page.frames.some(raw => raw.includes('"waiting"'))).toBe(true));
		page.send({ type, topic: prefix + topic });
		page.send({ type: 'release', topic, answer: true });
		const after = newRoom();
		page.send({ type: 'presence-snapshot', topic: after });
		await wait(() => expect(count(after)).toBe(1));
		expect(count(topic)).toBe(states);
	});
});

(hasUWS ? it : it.skip)('releases a presence tap again after an earlier observer gave it back', async () => {
	const presence = createPresence({ key: 'id', maxConnections: 1, select: data => ({ id: data.id }) });
	onTestFinished(() => presence.clear());
	const { createTestServer } = await import('../src/testing.js');
	const sockets = [];
	const server = await createTestServer({ authorizeWireSubscribe: false, handler: {
		upgrade: () => ({ id: 'user-' + sockets.length }),
		open(ws) { sockets.push(ws); },
		message: (ws, ctx) => { presence.hooks.message(ws, ctx); }
	} });
	const clients = [await connectRealClient(server.wsUrl), await connectRealClient(server.wsUrl)];
	try {
		await wait(() => expect(sockets).toHaveLength(2));
		const [first, second] = sockets, tap = '__presence:room';
		clients[0].send({ type: 'presence-snapshot', topic: 'room' });
		await wait(() => expect(first.isSubscribed(tap)).toBe(true));
		clients[0].send({ type: 'unsubscribe', topic: tap });
		await wait(() => expect(first.isSubscribed(tap)).toBe(false));

		presence.join(first, 'room', server.platform);
		expect(first.isSubscribed(tap)).toBe(true);
		presence.join(second, 'room', server.platform);
		expect([first.isSubscribed(tap), second.isSubscribed(tap)]).toEqual([false, true]);
	} finally {
		for (const client of clients) client.close();
		await server.close();
	}
});
