import { once } from 'node:events';
import { createServer } from 'node:http';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, onTestFinished } from 'vitest';
import { createTestServer } from '../src/testing.js';
import realtime from '../src/vite.js';
import { WS_STATS } from '../src/runtime/utils/ws-symbols.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

async function open(surface) {
	const egress = { windowMs: 60000, topic: { messages: 1 } };
	if (surface === 'production') {
		const payload = buildRuntime({
			native: true,
			// Out counters are kept for apps that export a close hook.
			wsHandlerSource: 'export function close() {}\n',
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

/** The frames each client got, in order, after a marker that closes the case. */
async function framesOf(platform, topic, clients) {
	platform.deliverReceived(topic, 'end', null);
	return Promise.all(clients.map(async client => {
		expect(await client.waitFor(f => f?.event === 'end', 5000)).not.toBeNull();
		const frames = client.frames.map(JSON.parse).slice(0, -1);
		client.sizes = client.frames.map(frame => frame.length);
		client.frames.length = 0;
		return frames;
	}));
}

it.each(surfaces)('gives every subscriber its own topics in one frame on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const full = await subscribe(wsUrl, ['room:a', 'room:b']);
	const partial = await subscribe(wsUrl, ['room:a'], ['batch', 'batch.hoist:1']);
	const legacy = await subscribe(wsUrl, ['room:a'], []);
	const clients = [full, partial, legacy];
	let reads = 0;
	let encodes = 0;
	const last = {
		topic: 'room:a',
		event: 'tick',
		get data() {
			if (++reads !== 1) throw new Error('second payload read');
			return { toJSON() { encodes++; return 2; } };
		},
		options: { seq: 11n, epoch: 5, jitterMs: 21, compress: false }
	};
	platform.deliverReceivedBatch([
		{ topic: 'room:a', event: 'tick', data: 1, options: { seq: 10, epoch: 5, jitterMs: 7 } },
		last
	], { compress: true });
	expect([reads, encodes]).toEqual([1, 1]);

	// A serializer can change a later entry or remove it from the caller's array.
	const tail = { topic: 'room:a', event: 'tail', data: 5, options: { seq: 13, epoch: 5 } };
	const messages = [
		{ topic: 'room:a', event: 'tick', data: { toJSON() {
			tail.topic = 'room:b';
			tail.event = 'changed';
			tail.data = 0;
			tail.options.seq = 99;
			messages.pop();
			return 3;
		} }, options: { seq: 12, epoch: 5 } },
		{ topic: 'room:b', event: 'private', data: 4, options: { seq: false } },
		tail
	];
	platform.deliverReceivedBatch(messages);
	const received = await framesOf(platform, 'room:a', clients);

	const first = { topic: 'room:a', event: 'tick', data: 1, seq: 10, epoch: 5, j: 7 };
	const second = { topic: 'room:a', event: 'tick', data: 2, seq: 11, epoch: 5, j: 21 };
	const third = { topic: 'room:a', event: 'tick', data: 3, seq: 12, epoch: 5 };
	const fifth = { topic: 'room:a', event: 'tail', data: 5, seq: 13, epoch: 5 };
	expect(received[0]).toEqual([
		{ type: 'batch', events: [first, second] },
		{ type: 'batch', events: [third, { topic: 'room:b', event: 'private', data: 4 }, fifth] }
	]);
	expect(received[1]).toEqual([
		{ type: 'batch', topic: 'room:a', event: 'tick', events: [
			{ data: 1, seq: 10, epoch: 5, j: 7 },
			{ data: 2, seq: 11, epoch: 5, j: 21 }
		] },
		{ type: 'batch', topic: 'room:a', events: [
			{ event: 'tick', data: 3, seq: 12, epoch: 5 },
			{ event: 'tail', data: 5, seq: 13, epoch: 5 }
		] }
	]);
	expect(received[2]).toEqual([first, second, third, fifth]);
});

it.each(surfaces)('batches for subscribers of the later topics when nobody holds the first on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const both = await subscribe(wsUrl, ['two', 'three']);
	const one = await subscribe(wsUrl, ['three']);
	const equal = await subscribe(wsUrl, ['two', 'three']);
	const [two, three] = ['two', 'three'].map((topic, data) => ({ topic, event: 'e', data }));
	platform.deliverReceivedBatch([{ topic: 'one', event: 'e', data: 9 }, two, three]);
	expect(await framesOf(platform, 'three', [both, one, equal])).toEqual([
		[{ type: 'batch', events: [two, three] }],
		[{ type: 'batch', events: [three] }],
		[{ type: 'batch', events: [two, three] }]
	]);
});

it.each(surfaces)('reads the topics again before every further frame of a split batch on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const legacy = await subscribe(wsUrl, ['split:a'], []);
	const peer = await subscribe(wsUrl, ['split:a', 'split:b']);
	const decisions = [];
	platform.authorizeDelivery((ws, delivery) => {
		if (delivery.event === 'first' && ws.isSubscribed('split:b')) ws.unsubscribe('split:b');
		decisions.push(delivery.event);
		return true;
	}, { maxPendingBytes: 4 * 1024 * 1024 });
	const data = 'x'.repeat(540000);
	platform.deliverReceivedBatch([
		{ topic: 'split:a', event: 'first', data },
		// One whole frame disappears and the last frame loses only its first entry.
		{ topic: 'split:b', event: 'removed', data },
		{ topic: 'split:b', event: 'later', data },
		{ topic: 'split:a', event: 'tail', data: 3, options: { seq: 10, epoch: 5 } }
	]);
	const [frames] = await framesOf(platform, 'split:a', [peer, legacy]);
	// One event that is left of a batch goes out as it is.
	expect(frames.map(f => f.event ?? f.events.map(e => e.event))).toEqual([['first'], 'tail']);
	expect(frames[0].events[0].data.length).toBe(540000);
	expect(frames[1]).toEqual({ topic: 'split:a', event: 'tail', data: 3, seq: 10, epoch: 5 });
	expect(decisions).not.toContain('removed');
	expect(decisions).not.toContain('later');
});

it.each(surfaces)('reads the topics again for a policy whose only peer holds everything on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const peer = await subscribe(wsUrl, ['split:a', 'split:b']);
	platform.authorizeDelivery((ws, delivery) => {
		if (delivery.event === 'first') ws.unsubscribe('split:b');
		return true;
	}, { maxPendingBytes: 4 * 1024 * 1024 });
	const data = 'x'.repeat(540000);
	platform.deliverReceivedBatch([
		{ topic: 'split:a', event: 'first', data },
		{ topic: 'split:b', event: 'removed', data },
		{ topic: 'split:a', event: 'tail', data: 3 }
	]);
	const [frames] = await framesOf(platform, 'split:a', [peer]);
	expect(frames.map(f => f.event ?? f.events.map(e => e.event))).toEqual([['first'], 'tail']);
});

it.each([false, true])('compresses a frame when every entry in it opts in, with a delivery policy: %s', async armed => {
	const { wsUrl, platform } = await open('production');
	if (armed) platform.authorizeDelivery(() => true);
	const clients = [
		await subscribe(wsUrl, ['room', 'other']),
		await subscribe(wsUrl, ['room']),
		await subscribe(wsUrl, ['room', 'other'], [])
	];
	const flags = clients.map(({ ws }) => {
		const compressed = [];
		ws.on('message', () => compressed.push(ws._receiver._compressed));
		return compressed;
	});
	const data = 'a'.repeat(2048);
	platform.deliverReceivedBatch([
		{ topic: 'room', event: 'a', data },
		{ topic: 'room', event: 'b', data },
		{ topic: 'other', event: 'c', data, options: { compress: false } }
	], { compress: true });
	await framesOf(platform, 'room', clients);
	expect(flags.map(compressed => compressed.slice(0, -1))).toEqual([[false], [true], [true, true, false]]);
});

it('reports one outcome per batch and counts each slice as sent on production', async () => {
	const { wsUrl, platform, state } = await open('production');
	const statsOf = topic => {
		const all = [];
		platform.forEachSubscriber(topic, ws => all.push(ws.getUserData()[WS_STATS]));
		return all;
	};
	const full = await subscribe(wsUrl, ['room', 'other']);
	const [fullStats] = statsOf('room');
	const legacy = await subscribe(wsUrl, ['room'], []);
	const legacyStats = statsOf('room').find(stats => stats !== fullStats);
	const outcomes = [];
	state.counters.publishOutcomeHook = reached => outcomes.push(reached);
	const before = [fullStats, legacyStats].map(stats => ({ ...stats }));
	const batch = topic => [{ topic, event: 'a', data: 1 }, { topic, event: 'b', data: 2 }];
	platform.deliverReceivedBatch([...batch('room'), { topic: 'other', event: 'c', data: 3 }]);
	const sent = [fullStats, legacyStats].map((stats, i) => [
		stats.messagesOut - before[i].messagesOut, stats.bytesOut - before[i].bytesOut
	]);
	// A policy sends a batch nobody holds through the same walk.
	platform.authorizeDelivery(() => true);
	platform.deliverReceivedBatch(batch('nobody'));
	expect(outcomes).toEqual([true, false]);
	state.counters.publishOutcomeHook = null;
	await framesOf(platform, 'room', [full, legacy]);
	const size = client => client.sizes.slice(0, -1).reduce((sum, n) => sum + n, 0);
	expect(sent).toEqual([[1, size(full)], [2, size(legacy)]]);
});

it.each(surfaces)('passes over a subscriber that is closing on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const leaving = await subscribe(wsUrl, ['room', 'other']);
	const sockets = [];
	platform.forEachSubscriber('room', ws => sockets.push(ws));
	const staying = await subscribe(wsUrl, ['room']);
	const aborts = platform.closedWsAborts;
	sockets[0].close();
	platform.deliverReceivedBatch([{ topic: 'room', event: 'a', data: 1 }, { topic: 'other', event: 'b', data: 2 }]);
	expect(platform.closedWsAborts).toBe(aborts);
	expect(await framesOf(platform, 'room', [staying])).toEqual([[
		{ type: 'batch', events: [{ topic: 'room', event: 'a', data: 1 }] }
	]]);
	expect(leaving.frames).toEqual([]);
});

it.each(surfaces)('rejects a payload it cannot serialize before any peer receives a prefix on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const legacy = await subscribe(wsUrl, ['room'], []);
	const capable = await subscribe(wsUrl);
	const good = { topic: 'room', event: 'first', data: 1 };
	expect(() => platform.deliverReceivedBatch([
		good, { topic: 'room', event: 'bad', get data() { throw new Error('cannot read payload'); } }
	])).toThrow('cannot read payload');
	expect(() => platform.deliverReceivedBatch([good, { topic: 'room', event: 'bad', data: 2n }])).toThrow(TypeError);
	expect(await framesOf(platform, 'room', [legacy, capable])).toEqual([[], []]);
});

it.each(surfaces)('serializes each payload getter before the next one reuses its object on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const peer = await subscribe(wsUrl);
	const shared = { n: 0 };
	const reads = [];
	platform.deliverReceivedBatch([1, 2].map(n => ({
		topic: 'room',
		event: 'value',
		get data() { reads.push(n); shared.n = n; return shared; }
	})));
	expect(reads).toEqual([1, 2]);
	expect(await framesOf(platform, 'room', [peer])).toEqual([[{ type: 'batch', events: [
		{ topic: 'room', event: 'value', data: { n: 1 } },
		{ topic: 'room', event: 'value', data: { n: 2 } }
	] }]]);
});

it.each(surfaces)('authorizes only the visible entries and withholds a denied frame on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	const seen = [];
	platform.authorizeDelivery((_ws, delivery) => {
		seen.push(delivery.data);
		return delivery.event !== 'denied';
	});
	const allowed = await subscribe(wsUrl, ['room']);
	const denied = await subscribe(wsUrl, ['room', 'other']);
	const closed = once(denied.ws, 'close');
	platform.deliverReceivedBatch([
		{ topic: 'room', event: 'tick', data: 1 },
		{ topic: 'other', event: 'denied', data: 2 }
	]);
	expect((await closed)[0]).toBe(1013);
	expect(denied.frames).toEqual([]);
	expect((await allowed.waitFor(f => f?.type === 'batch', 3000))?.parsed).toEqual({
		type: 'batch', events: [{ topic: 'room', event: 'tick', data: 1 }]
	});
	expect(seen.sort()).toEqual([1, 1, 2]);
});

it.each(surfaces)('reads the topics of a client without batch again after each decision on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	platform.authorizeDelivery((ws, delivery) => {
		if (delivery.event === 'first') ws.unsubscribe('other');
		return true;
	});
	const peer = await subscribe(wsUrl, ['room', 'other'], []);
	const first = { topic: 'room', event: 'first', data: 1 };
	const last = { topic: 'room', event: 'last', data: 3 };
	platform.deliverReceivedBatch([first, { topic: 'other', event: 'later', data: 2 }, last]);
	expect(await framesOf(platform, 'room', [peer])).toEqual([[first, last]]);
});

it.each(surfaces)('queues the serialized bytes and the receiver epoch while a policy decides on %s', async surface => {
	const { wsUrl, platform } = await open(surface);
	let nested = false;
	let reads = 0;
	let encodes = 0;
	platform.authorizeDelivery((_ws, delivery) => {
		if (delivery.event === 'outer' && !nested) {
			nested = true;
			const payload = { n: 1, toJSON() { encodes++; return this.n; } };
			const receiver = { topicEpoch() { return this.generation; }, generation: 42 };
			platform.deliverReceivedBatch.call(receiver, [
				{ topic: 'room', event: 'old', coalesceKey: 'key', get data() { throw new Error('superseded'); } },
				{ topic: 'room', event: 'inner', coalesceKey: 'key', get data() { reads++; return payload; }, options: { seq: 23 } }
			]);
			receiver.generation++;
			payload.n++;
		}
		return true;
	});
	const legacy = await subscribe(wsUrl, ['room'], []);
	const capable = await subscribe(wsUrl);
	platform.deliverReceived('room', 'outer', 0);
	const outer = { topic: 'room', event: 'outer', data: 0 };
	const inner = { topic: 'room', event: 'inner', data: 1, seq: 23, epoch: 42 };
	expect(await framesOf(platform, 'room', [legacy, capable])).toEqual([
		[outer, inner], [outer, { type: 'batch', events: [inner] }]
	]);
	expect([reads, encodes]).toEqual([1, 1]);
});

it('captures a received event once while a subscriber is resuming', async () => {
	const server = await createTestServer({
		handler: {
			resume() {
				server.platform.deliverReceivedBatch([
					{ topic: 'room', event: 'tick', data: 7, options: { seq: 44, epoch: 5, jitterMs: 8 } },
					{ topic: 'other', event: 'tick', data: 8, options: { seq: 45, epoch: 7 } }
				]);
			}
		}
	});
	onTestFinished(() => server.close());
	const peer = await subscribe(server.wsUrl, []);
	peer.send({ type: 'subscribe', topic: 'room', ref: 1, recover: { offset: 43 } });
	expect(await peer.waitFor(f => f?.type === 'subscribed', 3000)).not.toBeNull();
	expect(peer.frames.map(JSON.parse).filter(f => f.event === 'tick' || f.type === 'batch')).toEqual([
		{ topic: 'room', event: 'tick', data: 7, seq: 44, epoch: 5, j: 8 }
	]);
});
