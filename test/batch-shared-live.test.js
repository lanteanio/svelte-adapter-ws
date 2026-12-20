import { afterAll, beforeAll, expect, it } from 'vitest';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import WebSocket from 'ws';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

let payload, server, platform, relayPublishBatched, registry, counters;
const peers = [];
const outcomes = [];

beforeAll(async () => {
	payload = buildRuntime({
		native: true,
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, compression: true })
		},
		wsHandlerSource: 'export function message() {}'
	});
	server = await bootRuntime(payload);
	const dir = pathToFileURL(payload.dir).href;
	({ platform, relayPublishBatched } = await import(dir + '/handler/platform.js'));
	registry = await import(dir + '/handler/topic-registry.js');
	({ counters } = await import(dir + '/handler/state.js'));
	counters.publishOutcomeHook = reached => outcomes.push(reached);
}, 30000);

afterAll(async () => {
	for (const { ws } of peers) ws.terminate();
	await server?.close();
	payload?.cleanup();
});

async function join(topics, bits = 0, caps = ['batch']) {
	const ws = new WebSocket(server.origin.replace('http:', 'ws:') + '/ws', {
		perMessageDeflate: bits ? { serverMaxWindowBits: bits } : false
	});
	const peer = { ws, messages: [], writes: [] };
	peers.push(peer);
	ws.on('message', data => peer.messages.push(JSON.parse(data.toString())));
	await once(ws, 'open');
	ws.send(JSON.stringify({ type: 'hello', caps }));
	for (const topic of topics) ws.send(JSON.stringify({ type: 'subscribe', topic, ref: 1 }));
	await expect.poll(() => peer.messages.filter(m => m.type === 'subscribed').length).toBe(topics.length);
	peer.messages.length = 0;
	// Observe the actual buffers submitted to ws. Always run the real sender.
	const raw = [...registry.subscribersOf(topics[0])].find(s => s._socket.remotePort === ws._socket.localPort);
	peer.raw = raw;
	const sendFrame = raw._sender.sendFrame;
	raw._sender.sendFrame = function (parts, cb) {
		peer.writes.push(parts.at(-1));
		return sendFrame.call(this, parts, cb);
	};
	return peer;
}

function publish(messages, relay, compress = false) {
	if (relay) {
		relayPublishBatched(messages.map(m => ({ topic: m.topic, env: JSON.stringify(m), seq: null })), compress);
	} else {
		platform.publishBatched(messages, { compress });
	}
}

for (const relay of [false, true]) {
	const lane = relay ? 'relay' : 'origin';
	it(lane + ' only visits subscribers and preserves outcomes when the first topic is empty', async () => {
		const other = await join([lane + '-other']);
		const active = await join([lane + '-active']);
		const all = registry.allSockets();
		const iterate = all[Symbol.iterator];
		let scans = 0;
		all[Symbol.iterator] = function () { scans++; return iterate.call(this); };
		outcomes.length = 0;
		const first = { topic: lane + '-empty', event: 'first', data: 1 };
		const second = { topic: lane + '-active', event: 'second', data: 2 };
		try {
			publish([first, first], relay);
			publish([first, second], relay);
			publish([second, second], relay);
		} finally {
			delete all[Symbol.iterator];
		}
		await expect.poll(() => active.messages.length).toBe(2);
		expect(active.messages[0].event).toBe('second');
		expect(active.messages[1].events.map(e => e.data)).toEqual([2, 2]);
		expect(other.writes).toHaveLength(0);
		expect(outcomes).toEqual([false, false, true, true]);
		expect(scans).toBe(0);
	});

	it(lane + ' falls back for equal-size disjoint sets and a peer without batch support', async () => {
		const a = lane + '-a', b = lane + '-b';
		const left = await join([a]);
		const right = await join([b]);
		const both = await join([a, b], 0, []);
		publish([{ topic: a, event: 'x', data: 1 }, { topic: b, event: 'x', data: 2 }], relay);
		await expect.poll(() => both.messages.length).toBe(2);
		expect(both.messages.map(m => m.data)).toEqual([1, 2]);
		expect(left.messages.map(m => m.data)).toEqual([1]);
		expect(right.messages.map(m => m.data)).toEqual([2]);
	});

	it(lane + ' shares each frame by representation and window, including queued compression', async () => {
		const room = lane + '-all';
		const group = [];
		for (const bits of [0, 0, 10, 10, 15, 15]) group.push(await join([room], bits));
		const hoist = await join([room], 0, ['batch', 'batch.hoist:1']);
		const sizes = [2000, 50000, 30000, 5000];
		outcomes.length = 0;
		for (const size of sizes) {
			publish([1, 2].map(n => ({ topic: room, event: 'x', data: String(n).repeat(size) })), relay, true);
		}
		await expect.poll(() => group.every(p => p.messages.length === sizes.length)).toBe(true);
		expect(outcomes).toEqual(sizes.map(() => true));
		for (const p of [...group, hoist]) {
			expect(p.messages.map(m => m.events.map(e => e.data.length))).toEqual(sizes.map(n => [n, n]));
			expect(p.messages.map(m => m.events.map(e => e.data[0]))).toEqual(sizes.map(() => ['1', '2']));
		}
		for (let i = 0; i < sizes.length; i++) {
			for (const j of [0, 2, 4]) {
				expect(group[j].writes[i] === group[j + 1].writes[i], 'same window at ' + sizes[i] + '/' + j).toBe(true);
			}
			expect(new Set([group[0], group[2], group[4], hoist].map(p => p.writes[i])).size).toBe(4);
		}
	});
}

it.each([0, 1])('rechecks subscriptions changed by serialization of topic %i', async removed => {
	const topics = ['one-' + removed, 'two-' + removed];
	const both = await join(topics);
	const changed = await join(topics);
	const { wsWrappers } = await import(pathToFileURL(payload.dir).href + '/handler/state.js');
	let calls = 0;
	outcomes.length = 0;
	platform.publishBatched(topics.map((topic, i) => ({
		topic, event: 'evt', data: i === 1 ? i : {
			toJSON() {
				calls++;
				platform.unsubscribe(wsWrappers.get(changed.raw), topics[removed]);
				return 0;
			}
		}
	})));
	await expect.poll(() => both.messages.reduce((n, m) => n + (m.events?.length ?? 1), 0)).toBe(2);
	expect(calls).toBe(1);
	expect(changed.writes.length).toBe(1);
	await expect.poll(() => changed.messages.length).toBe(1);
	expect(changed.messages[0].data).toBe(1 - removed);
	expect(outcomes).toEqual([true]);
});

it.each([0, 1])('checks remaining memberships after a send removes topic %i', async removed => {
	const topics = ['left-' + removed, 'right-' + removed];
	const first = await join(topics);
	const second = await join(topics);
	const { wsWrappers } = await import(pathToFileURL(payload.dir).href + '/handler/state.js');
	const facade = wsWrappers.get(first.raw);
	const send = facade.send;
	facade.send = function (...args) {
		platform.unsubscribe(wsWrappers.get(second.raw), topics[removed]);
		return send.apply(this, args);
	};
	try {
		outcomes.length = 0;
		publish(topics.map((topic, i) => ({ topic, event: 'x', data: i })), false);
		expect(second.writes.length).toBe(1);
		await expect.poll(() => second.messages.length).toBe(1);
		expect(second.messages[0].data).toBe(1 - removed);
		expect(outcomes).toEqual([true]);
	} finally {
		delete facade.send;
	}
});

it('sends a batch once to a socket that leaves and rejoins during delivery', async () => {
	const first = await join(['again']);
	const second = await join(['again']);
	const { wsWrappers } = await import(pathToFileURL(payload.dir).href + '/handler/state.js');
	const facade = wsWrappers.get(second.raw);
	const send = facade.send;
	facade.send = function (...args) {
		const other = wsWrappers.get(first.raw);
		other.unsubscribe('again');
		other.subscribe('again');
		return send.apply(this, args);
	};
	try {
		const event = { topic: 'again', event: 'x', data: 1 };
		publish([event, event], false);
		await expect.poll(() => second.messages.length).toBe(1);
		expect(first.writes).toHaveLength(1);
		expect(second.writes).toHaveLength(1);
	} finally {
		delete facade.send;
	}
});

it('counts open subscribers without a second walk on a single publish', async () => {
	const topic = 'count-open';
	const peer = await join([topic]);
	const subscribers = registry.subscribersOf(topic);
	const iterate = subscribers[Symbol.iterator];
	let walks = 0;
	subscribers[Symbol.iterator] = function () { walks++; return iterate.call(this); };
	try {
		expect(platform.publish(topic, 'once', 42)).toBe(true);
	} finally {
		delete subscribers[Symbol.iterator];
	}
	await expect.poll(() => peer.messages.length).toBe(1);
	expect(peer.messages[0].data).toBe(42);
	expect(walks).toBe(1);
});
