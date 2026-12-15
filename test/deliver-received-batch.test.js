import { once } from 'node:events';
import { createServer } from 'node:http';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, onTestFinished } from 'vitest';
import { createTestServer } from '../src/testing.js';
import realtime from '../src/vite.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

async function open(surface) {
	const egress = { windowMs: 60000, topic: { messages: 1 } };
	if (surface === 'production') {
		const payload = buildRuntime({
			native: true,
			replace: {
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', compression: true, egress })
			}
		});
		onTestFinished(() => payload.cleanup());
		const runtime = await bootRuntime(payload);
		onTestFinished(() => runtime.close());
		const load = file => import(pathToFileURL(path.join(payload.dir, 'handler', file)).href);
		return {
			wsUrl: `ws://127.0.0.1:${runtime.port}/ws`, platform: runtime.handler.platform,
			state: await load('state.js')
		};
	}
	if (surface === 'testing') {
		const relayed = [];
		const server = await createTestServer({ handler: {}, egress, __onPublish: frame => relayed.push(frame) });
		onTestFinished(() => server.close());
		return { ...server, relayed };
	}
	const httpServer = createServer();
	httpServer.listen(0, '127.0.0.1');
	await once(httpServer, 'listening');
	onTestFinished(() => new Promise(resolve => httpServer.close(resolve)));
	let platform;
	await realtime({ allowedOrigins: '*', handler: '/virtual-ws-handler', egress }).configureServer({
		httpServer,
		middlewares: { stack: [], use() {} },
		config: { root: process.cwd(), logger: { warn() {}, info() {}, error() {} }, server: {} },
		async ssrLoadModule() { return { init(ctx) { platform = ctx.platform; } }; }
	});
	await expect.poll(() => platform).toBeDefined();
	return { wsUrl: `ws://127.0.0.1:${httpServer.address().port}/ws`, platform };
}

async function subscribe(wsUrl, topics = ['room'], caps = ['batch']) {
	const client = await connectRealClient(wsUrl);
	onTestFinished(() => client.close());
	if (caps.length) client.send({ type: 'hello', caps });
	for (const topic of topics) {
		client.send({ type: 'subscribe', topic, ref: 1 });
		expect(await client.waitFor(f => f?.type === 'subscribed' && f.topic === topic, 3000)).not.toBeNull();
	}
	client.frames.length = 0;
	return client;
}

const surfaces = ['production', 'testing', 'development'];

it.each(surfaces)('delivers an external batch atomically without local admission or sequencing on %s', async surface => {
	const { wsUrl, platform, state, relayed } = await open(surface);
	const client = await subscribe(wsUrl);
	expect(platform.publish('room', 'seed', 0)).toBe(true);
	expect(platform.publish('room', 'blocked', 0)).toBe(false);
	expect(await client.waitFor(f => f?.event === 'seed', 3000)).not.toBeNull();
	client.frames.length = 0;
	// Keep both batches above the text compression floor. Observe the frames
	// at the receiving peer, including sends that bypass the raw ws method.
	const large = 'a'.repeat(256);
	const compressed = [];
	if (state) client.ws.on('message', () => compressed.push(client.ws._receiver._compressed));
	const local = state?.topicSeqs.get('room');
	const count = state?.counters.publishCountWindow;
	const first = { topic: 'room', event: 'bad', data: 1, options: { seq: 500 } };
	for (const invalid of [{ topic: 1 }, { options: { seq: true } }, { options: { epoch: -1 } }, { data: 1n }]) {
		expect(() => platform.deliverReceivedBatch([first, { ...first, ...invalid }])).toThrow();
	}
	const last = { topic: 'room', event: 'moved', data: large, options: { seq: 32n, epoch: 7, jitterMs: 25 } };
	platform.deliverReceivedBatch([
		{ ...first, coalesceKey: 'key', options: { compress: false } },
		{ topic: 'room', event: 'plain', data: { toJSON() { last.topic = 'other'; return 1; } }, coalesceKey: 'key' },
		last
	], { compress: true });
	platform.deliverReceivedBatch([
		{ topic: 'room', event: 'a', data: large, options: { seq: false } },
		{ topic: 'room', event: 'b', data: 4, options: { compress: false } }
	], { compress: true });
	if (state) {
		expect(state.topicSeqs.get('room')).toBe(local);
		expect(state.maxSeenSeq.get('room')).toBe(32);
		expect(state.counters.publishCountWindow).toBe(count);
	}
	if (relayed) expect(relayed).toHaveLength(1);
	expect(await client.waitFor(f => f?.events?.at(-1)?.event === 'b', 3000)).not.toBeNull();
	if (state) expect(compressed).toEqual([true, false]);
	expect(client.frames.map(JSON.parse)).toEqual([
		{ type: 'batch', events: [
			{ topic: 'room', event: 'plain', data: 1 },
			{ topic: 'room', event: 'moved', data: large, seq: 32, epoch: 7, j: 25 }
		] },
		{ type: 'batch', events: [
			{ topic: 'room', event: 'a', data: large },
			{ topic: 'room', event: 'b', data: 4 }
		] }
	]);
});

it.each(surfaces)('keeps partial subscriptions separate and defers policy-issued batches on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const all = await subscribe(wsUrl, ['room', 'other']);
	const legacy = await subscribe(wsUrl, ['room'], []);
	const calls = [];
	platform.authorizeDelivery((_recipient, delivery) => {
		calls.push(delivery.event);
		if (delivery.event === 'private') {
			const data = { value: 3 };
			platform.deliverReceivedBatch([{ topic: 'room', event: 'last', data }]);
			data.value = 4;
		}
		return true;
	});
	const privateEvent = { topic: 'other', event: 'private', data: 1 };
	const publicEvent = { topic: 'room', event: 'common', data: 2 };
	platform.deliverReceivedBatch([privateEvent, publicEvent]);
	for (const client of [all, legacy]) {
		expect(await client.waitFor(f => (f?.events?.at(-1) ?? f)?.event === 'last', 3000)).not.toBeNull();
		const expected = [publicEvent, { topic: 'room', event: 'last', data: { value: 3 } }];
		if (client === all) expected.unshift(privateEvent);
		expect(client.frames.map(JSON.parse).flatMap(f => f.events ?? f)).toEqual(expected);
	}
	expect(calls).toEqual(['private', 'common', 'common', 'last', 'last']);
});

it.each(surfaces)('checks every member of a shared frame before writing any on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const client = await subscribe(wsUrl, ['room'], ['batch', 'batch.hoist:1']);
	const seen = [];
	platform.authorizeDelivery((_recipient, delivery) => {
		seen.push([delivery.topic, delivery.event, delivery.data]);
		return delivery.data !== 2;
	});
	const closed = once(client.ws, 'close');
	platform.deliverReceivedBatch([
		{ topic: 'room', event: 'tick', data: 1 },
		{ topic: 'room', event: 'tick', data: 2 }
	]);
	expect((await closed)[0]).toBe(1013);
	expect(seen).toEqual([['room', 'tick', 1], ['room', 'tick', 2]]);
	expect(client.frames).toEqual([]);
});
