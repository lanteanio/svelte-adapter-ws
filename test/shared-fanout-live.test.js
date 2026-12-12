// Shared binary fan-out on the PRODUCTION runtime, read off frames real
// clients receive. A stateless codec marked `shared: true` fans a topic out
// by cohort: every binary-capable subscriber is announced ONE server-wide
// odd wire id (private IDs are even) and receives the
// byte-identical 0x03 frame, everyone else receives the JSON envelope. The
// first shared publish migrates the topic's current subscribers into cohorts;
// a later joiner is cohorted at subscribe time, on the wire and on the
// programmatic lane alike; an unsubscribe leaves the cohort; a publish that
// excludes a socket falls back to the per-connection walk.
//
// The test server mirrors this lane; this file drives the built handler, so
// a production regression cannot hide behind a green harness.

import WebSocket from 'ws';
import { setOperationalEventSink } from '../src/runtime/diagnostic.js';
import { join as joinPath } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { parseBinaryFrame } from '../src/runtime/wire.js';

const WS_OPTS = {
	maxPayloadLength: 64 * 1024,
	idleTimeout: 120,
	maxBackpressure: 1024 * 1024,
	closeOnBackpressureLimit: false,
	sendPingsAutomatically: true,
	compression: false,
	allowedOrigins: '*',
	upgradeTimeout: 5,
	upgradeRateLimit: 0,
	upgradeRateLimitWindow: 10,
	authPathRateLimit: 0,
	authPathRateLimitWindow: 10,
	allowSystemTopicSubscribe: false,
	authorizeWireSubscribe: false,
	allowNonAsciiTopics: false,
	authPathRequireOrigin: true,
	compressCredentialedResponses: false,
	unsafeSameOriginWithoutHostPin: false
};

const CAP = 'test.shared:1';

// The shared codec's payload is the UTF-8 JSON of { event, data }. Commands
// arrive as JSON text without a `type` field, which the control demux does
// not parse, so the hook decodes them from `data` itself.
const WS_HANDLER = `
const sharedCodec = {
	capability: ${JSON.stringify(CAP)},
	schemaVersion: 1,
	shared: true,
	encode(event, data) {
		return new TextEncoder().encode(JSON.stringify({ event, data }));
	}
};

export async function message(ws, { data, msg, platform }) {
	if (msg !== undefined) return;
	let cmd;
	try { cmd = JSON.parse(new TextDecoder().decode(data)); } catch { return; }
	msg = cmd;
	if (msg.cmd === 'publishShared') {
		platform.publishWire(msg.topic, msg.event, msg.data, sharedCodec, msg.options);
	} else if (msg.cmd === 'sendWire') {
		platform.sendWire(ws, msg.topic, msg.event, msg.data, sharedCodec, msg.options);
	} else if (msg.cmd === 'publishSharedExcludingMe') {
		platform.publishWire(msg.topic, msg.event, msg.data, sharedCodec, { excludeWs: ws });
	} else if (msg.cmd === 'subscribeMe') {
		await platform.subscribe(ws, msg.topic);
		ws.send(JSON.stringify({ type: 'test-subscribed', topic: msg.topic }));
	} else if (msg.cmd === 'unsubscribeMe') {
		platform.unsubscribe(ws, msg.topic);
		ws.send(JSON.stringify({ type: 'test-unsubscribed', topic: msg.topic }));
	} else if (msg.cmd === 'registerShared') {
		platform.registerWireCodec(sharedCodec);
		ws.send(JSON.stringify({ type: 'test-registered' }));
	}
}

// The wire unsubscribe sends no ack of its own; the app hook runs after the
// cohort leave, so this frame is the anchor a test waits for.
export function unsubscribe(ws, topic) {
	try { ws.send(JSON.stringify({ type: 'test-wire-unsubscribed', topic })); } catch { /* gone */ }
}
`;

/** @type {ReturnType<typeof buildRuntime>} */
let payload;
/** @type {Awaited<ReturnType<typeof bootRuntime>>} */
let rt;

beforeAll(async () => {
	payload = buildRuntime({
		replace: { WS_ENABLED: JSON.stringify(true), WS_OPTIONS: JSON.stringify(WS_OPTS) },
		wsHandlerSource: WS_HANDLER
	});
	rt = await bootRuntime(payload);
}, 60000);

afterAll(async () => {
	await rt?.close();
	payload?.cleanup();
});

const dec = new TextDecoder();
/** @param {Uint8Array} payloadBytes */
const decodePayload = (payloadBytes) => JSON.parse(dec.decode(payloadBytes));
const sleep = (/** @type {number} */ ms) => new Promise((r) => setTimeout(r, ms));

function connect() {
	const ws = new WebSocket(`ws://127.0.0.1:${rt.port}/ws`);
	/** @type {Array<{ json?: any, binary?: Uint8Array }>} */
	const frames = [];
	/** @type {Array<(f: any) => void>} */
	const waiters = [];
	ws.on('message', (raw, isBinary) => {
		/** @type {any} */
		let frame;
		if (isBinary) {
			frame = { binary: new Uint8Array(/** @type {Buffer} */ (raw)) };
		} else {
			try { frame = { json: JSON.parse(raw.toString()) }; } catch { frame = { raw: raw.toString() }; }
		}
		frames.push(frame);
		for (const waiter of waiters.splice(0)) waiter(frame);
	});
	const client = {
		ws,
		frames,
		open: () => new Promise((resolve, reject) => {
			ws.once('open', resolve);
			ws.once('error', reject);
		}),
		/** @param {(f: any) => boolean} match */
		next: (match) => new Promise((resolve, reject) => {
			const existing = frames.find(match);
			if (existing) { resolve(existing); return; }
			const timer = setTimeout(() => reject(new Error('frame timeout: ' + JSON.stringify(frames))), 3000);
			const check = (frame) => {
				if (match(frame)) { clearTimeout(timer); resolve(frame); }
				else waiters.push(check);
			};
			waiters.push(check);
		}),
		/** @param {any} obj */
		send: (obj) => ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj)),
		close: () => ws.close(),
		binaries: () => frames.filter((f) => f.binary !== undefined).map((f) => parseBinaryFrame(f.binary)),
		announces: () => frames.filter((f) => f.json?.type === 'wire-id').map((f) => f.json),
		/** @param {string} topic @param {string} event */
		envelopes: (topic, event) => frames.filter((f) => f.json?.topic === topic && f.json?.event === event).map((f) => f.json)
	};
	return client;
}

/**
 * Open a client, optionally advertise the shared capability, and subscribe
 * to `topic` over the wire so the server's own subscribe landing runs.
 * @param {string} topic
 * @param {boolean} capable
 */
async function join(topic, capable, capability = CAP) {
	const c = connect();
	await c.open();
	if (capable) c.send({ type: 'hello', caps: [capability] });
	c.send({ type: 'subscribe', topic, ref: 1 });
	await c.next((f) => f.json?.type === 'subscribed' && f.json?.topic === topic);
	return c;
}

describe('shared binary fan-out via cohorts on the production runtime', () => {
	it('announces one server-wide id to the binary cohort and delivers the same seq on both forms', async () => {
		const topic = 'shared.world';
		const bin = await join(topic, true);
		const json = await join(topic, false);

		json.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 1, n: 42 } });

		const binary = await bin.next((f) => f.binary !== undefined);
		const announces = bin.announces();
		expect(announces.length, 'exactly one announce precedes the first shared frame').toBe(1);
		expect(announces[0].topic).toBe(topic);
		expect(announces[0].id % 2).toBe(1);
		expect(bin.frames.findIndex((f) => f.json?.type === 'wire-id')).toBeLessThan(bin.frames.indexOf(binary));
		const frame = parseBinaryFrame(binary.binary);
		expect(frame).toBeTruthy();
		expect(frame.schemaVersion).toBe(1);
		expect(frame.topicId, 'the frame carries the shared id, not a per-connection one').toBe(announces[0].id);
		expect(decodePayload(frame.payload)).toEqual({ event: 'snapshot', data: { tick: 1, n: 42 } });

		const envelope = await json.next((f) => f.json?.topic === topic && f.json?.event === 'snapshot');
		expect(json.binaries().length, 'the JSON cohort never receives a binary frame').toBe(0);
		expect(envelope.json.data).toEqual({ tick: 1, n: 42 });
		expect(frame.seq, 'both cohorts carry the one stamped seq').toBe(envelope.json.seq);
		bin.close();
		json.close();
	});

	it('two binary subscribers receive byte-identical frames under one server-wide id', async () => {
		// `a` holds two shared topics, `b` only the second: a per-connection
		// allocator would hand `b` its FIRST id for the second topic and the
		// two clients would disagree; the server-wide table hands both the
		// same id for the second topic, distinct from the first topic's.
		const first = 'shared.identical.first';
		const topic = 'shared.identical';
		const a = await join(first, true);
		a.send({ type: 'subscribe', topic, ref: 2 });
		await a.next((f) => f.json?.type === 'subscribed' && f.json?.topic === topic);
		const b = await join(topic, true);
		a.send({ cmd: 'publishShared', topic: first, event: 'snapshot', data: { tick: 1 } });
		await a.next((f) => f.binary !== undefined);
		a.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 7 } });
		const fa = await a.next((f) => f.binary !== undefined && decodePayload(parseBinaryFrame(f.binary).payload).data.tick === 7);
		const fb = await b.next((f) => f.binary !== undefined);
		expect(Buffer.from(fa.binary).equals(Buffer.from(fb.binary))).toBe(true);
		const idOf = (c, t) => c.announces().find((x) => x.topic === t)?.id;
		expect(idOf(a, first) % 2).toBe(1);
		expect(idOf(a, topic) % 2).toBe(1);
		expect(idOf(a, topic), 'two shared topics take two ids').not.toBe(idOf(a, first));
		expect(idOf(b, topic), 'the second topic carries one id for every client').toBe(idOf(a, topic));
		expect(parseBinaryFrame(fb.binary).topicId).toBe(idOf(b, topic));
		a.close();
		b.close();
	});

	it('cohorts a binary joiner that subscribes over the wire after the topic is already shared', async () => {
		const topic = 'shared.late';
		const first = await join(topic, true);
		first.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 1 } });
		await first.next((f) => f.binary !== undefined);

		// Subscribing after the promotion must announce the shared id at
		// subscribe time, before any publish reaches the new joiner.
		const late = await join(topic, true);
		const lateAnnounce = await late.next((f) => f.json?.type === 'wire-id' && f.json?.topic === topic);
		expect(lateAnnounce.json.id).toBe(first.announces()[0].id);

		first.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 2 } });
		const lateFrame = await late.next((f) => f.binary !== undefined);
		expect(decodePayload(parseBinaryFrame(lateFrame.binary).payload)).toEqual({ event: 'snapshot', data: { tick: 2 } });
		expect(parseBinaryFrame(lateFrame.binary).topicId).toBe(lateAnnounce.json.id);
		await first.next((f) => f.binary !== undefined && decodePayload(parseBinaryFrame(f.binary).payload).data.tick === 2);
		expect(first.binaries().length).toBe(2);
		first.close();
		late.close();
	});

	it('cohorts a joiner on the programmatic platform.subscribe lane too', async () => {
		const topic = 'shared.programmatic';
		const first = await join(topic, true);
		first.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 1 } });
		await first.next((f) => f.binary !== undefined);

		const late = connect();
		await late.open();
		late.send({ type: 'hello', caps: [CAP] });
		await late.next((f) => f.json?.type === 'welcome');
		late.send({ cmd: 'subscribeMe', topic });
		await late.next((f) => f.json?.type === 'test-subscribed');
		const announce = await late.next((f) => f.json?.type === 'wire-id' && f.json?.topic === topic);
		expect(announce.json.id).toBe(first.announces()[0].id);

		first.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 2 } });
		const frame = await late.next((f) => f.binary !== undefined);
		expect(parseBinaryFrame(frame.binary).topicId).toBe(announce.json.id);

		// And the programmatic leave drops it from the cohort.
		late.send({ cmd: 'unsubscribeMe', topic });
		await late.next((f) => f.json?.type === 'test-unsubscribed');
		first.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 3 } });
		await first.next((f) => f.binary !== undefined && decodePayload(parseBinaryFrame(f.binary).payload).data.tick === 3);
		await sleep(80);
		expect(late.binaries().length).toBe(1);
		first.close();
		late.close();
	});

	it('an unsubscribed client leaves its cohort and stops receiving shared publishes', async () => {
		const topic = 'shared.leave';
		const a = await join(topic, true);
		const b = await join(topic, true);
		a.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 1 } });
		await a.next((f) => f.binary !== undefined);
		await b.next((f) => f.binary !== undefined);
		expect(b.announces()[0].id % 2, 'b was cohorted under the shared id').toBe(1);

		b.send({ type: 'unsubscribe', topic });
		// The app's unsubscribe hook runs after the cohort leave, so its ack
		// proves the landing completed before the next publish is sent.
		await b.next((f) => f.json?.type === 'test-wire-unsubscribed' && f.json?.topic === topic);
		a.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 2 } });
		await a.next((f) => f.binary !== undefined && decodePayload(parseBinaryFrame(f.binary).payload).data.tick === 2);
		await sleep(80);
		expect(b.binaries().length, 'b left the cohort and must not hear the second publish').toBe(1);
		a.close();
		b.close();
	});

	it('a JSON-only subscriber of a shared topic keeps receiving envelopes after a binary peer leaves', async () => {
		const topic = 'shared.jsonstays';
		const bin = await join(topic, true);
		const json = await join(topic, false);
		bin.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 1 } });
		await json.next((f) => f.json?.topic === topic && f.json?.data?.tick === 1);
		await bin.next((f) => f.binary !== undefined);
		expect(bin.announces()[0].id % 2, 'the binary peer was cohorted under the shared id').toBe(1);
		// The booted runtime's own id table: the close path must release the
		// peer's reference, or the topic keeps a binary cohort nobody is in.
		const ids = await import(pathToFileURL(joinPath(payload.dir, 'handler', 'shared-wire-id.js')).href);
		expect(ids.sharedWireIdRefs(topic)).toBe(1);
		bin.close();
		for (let i = 0; i < 100 && ids.sharedWireIdRefs(topic) !== 0; i++) await sleep(10);
		expect(ids.sharedWireIdRefs(topic), 'the closed peer still holds a shared wire-id reference').toBe(0);
		expect(ids.getSharedWireId(topic), 'the last leave retires the topic\'s id').toBeUndefined();
		json.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 2 } });
		const second = await json.next((f) => f.json?.topic === topic && f.json?.data?.tick === 2);
		expect(second.json.data).toEqual({ tick: 2 });
		expect(json.binaries().length).toBe(0);
		json.close();
	});

	it('falls back to the per-connection walk when the publish excludes a socket', async () => {
		const topic = 'shared.exclude';
		const author = await join(topic, true);
		const audience = await join(topic, true);
		author.send({ cmd: 'publishSharedExcludingMe', topic, event: 'snapshot', data: { tick: 1 } });
		const frame = await audience.next((f) => f.binary !== undefined);
		expect(decodePayload(parseBinaryFrame(frame.binary).payload)).toEqual({ event: 'snapshot', data: { tick: 1 } });
		await sleep(80);
		expect(author.binaries().length, 'the excluded author hears nothing').toBe(0);
		expect(author.envelopes(topic, 'snapshot').length).toBe(0);

		// The same on a topic ALREADY promoted to shared: an excluding publish
		// still takes the walk, which reaches the audience under a
		// per-connection id (announced on the way) and skips the author.
		audience.send({ cmd: 'publishShared', topic, event: 'snapshot', data: { tick: 2 } });
		await author.next((f) => f.binary !== undefined && decodePayload(parseBinaryFrame(f.binary).payload).data.tick === 2);
		expect(author.announces().find((x) => x.topic === topic)?.id % 2).toBe(1);
		author.send({ cmd: 'publishSharedExcludingMe', topic, event: 'snapshot', data: { tick: 3 } });
		const third = await audience.next((f) => f.binary !== undefined && decodePayload(parseBinaryFrame(f.binary).payload).data.tick === 3);
		const privateId = parseBinaryFrame(third.binary).topicId;
		expect(privateId).toBeGreaterThan(0);
		expect(privateId % 2).toBe(0);
		expect(privateId).toBe(parseBinaryFrame(frame.binary).topicId);
		expect(audience.announces()).toContainEqual(expect.objectContaining({ topic, id: privateId }));
		await sleep(80);
		expect(author.binaries().map((f) => decodePayload(f.payload).data.tick), 'the author hears the shared tick, never its own excluding one').toEqual([2]);
		author.close();
		audience.close();
	});

	it('a relayed shared publish re-runs the cohort split on the receiving worker', async () => {
		const topic = 'shared.relayed';
		const bin = await join(topic, true);
		const json = await join(topic, false);
		bin.send({ cmd: 'registerShared' });
		await bin.next((f) => f.json?.type === 'test-registered');

		// A sibling worker's frame carrying the codec fields: this worker
		// re-derives the shared codec from its registry and cohorts locally.
		const envelope = JSON.stringify({ topic, event: 'snapshot', data: { tick: 9 }, seq: 77 });
		rt.handler.relayPublish(topic, envelope, false, 77, CAP, 'snapshot', { tick: 9 });

		const frame = await bin.next((f) => f.binary !== undefined);
		const parsed = parseBinaryFrame(frame.binary);
		expect(parsed.topicId % 2).toBe(1);
		expect(parsed.seq, 'the origin seq is preserved across the relay').toBe(77);
		expect(decodePayload(parsed.payload)).toEqual({ event: 'snapshot', data: { tick: 9 } });
		const env = await json.next((f) => f.json?.topic === topic && f.json?.event === 'snapshot');
		expect(env.json.data).toEqual({ tick: 9 });
		expect(json.binaries().length).toBe(0);
		bin.close();
		json.close();
	});
});

it.each(['stateless', 'baseline', 'stateful', 'shared'])('contains a relayed %s encode failure before delivery', async kind => {
	const topic = 'failed.' + kind;
	const capability = topic + ':1';
	const { platform } = await import(pathToFileURL(joinPath(payload.dir, 'handler/platform.js')).href);
	const client = await join(topic, true, capability);
	const events = [];
	const dispose = setOperationalEventSink(record => {
		if (record.event === 'relay.codec.failed') events.push(record.attributes);
	});
	try {
		const codec = {
			capability, schemaVersion: 1, shared: kind === 'shared',
			encode(_event, value) {
				if (value === 1) {
					if (kind === 'baseline' || kind === 'shared') return {};
					throw new Error('private data');
				}
				return Uint8Array.of(value);
			}
		};
		if (kind === 'stateful' || kind === 'baseline') codec.state = { onAttach: () => kind === 'baseline' ? null : {} };
		platform.registerWireCodec(codec);
		const relay = seq => rt.handler.relayPublish(topic, JSON.stringify({ topic, event: 'update', data: seq, seq }),
			false, seq, capability, 'update', seq);
		relay(1);
		await client.next(f => f.json?.event === 'update' && f.json.data === 1);
		expect(events).toHaveLength(1);
		expect(events[0]).toMatchObject({
			errorId: 'ADAPTER-ERR-RELAY-CODEC-FAILED', capability, connections: 1, repeated: 0,
			failure: kind === 'baseline' || kind === 'shared' ? 'invalid-payload' : 'encode-threw'
		});
		expect(JSON.stringify(events[0])).not.toContain('private data');
		relay(2);
		if (kind === 'stateful') {
			await client.next(f => f.json?.event === 'update' && f.json.data === 2);
			expect(client.binaries()).toHaveLength(0);
		} else {
			const delivered = await client.next(f => f.binary !== undefined);
			expect([...parseBinaryFrame(delivered.binary).payload]).toEqual([2]);
			expect(client.envelopes(topic, 'update')).toHaveLength(1);
		}
	} finally {
		dispose();
		client.close();
	}
});

it('delivers JSON on the receiving worker while every shared-topic slot is occupied', async () => {
	const load = name => import(pathToFileURL(joinPath(payload.dir, 'handler', name)).href);
	const { sharedTopics } = await load('state.js');
	const { acquireSharedWireId, releaseSharedWireId, MAX_SHARED_TOPICS } = await load('shared-wire-id.js');
	const initial = new Set(sharedTopics.keys());
	const pinned = [];
	const topic = 'saturated.new';
	const client = await join(topic, true);
	const events = [];
	const dispose = setOperationalEventSink(record => {
		if (record.event === 'wire.shared-topics.full') events.push(record.attributes);
	});
	try {
		client.send({ cmd: 'registerShared' });
		await client.next(f => f.json?.type === 'test-registered');
		for (let i = 0; sharedTopics.size < MAX_SHARED_TOPICS; i++) sharedTopics.set('saturated.' + i, CAP);
		for (const held of sharedTopics.keys()) {
			acquireSharedWireId(held);
			pinned.push(held);
		}
		const envelope = JSON.stringify({ topic, event: 'snapshot', data: 5, seq: 90 });
		rt.handler.relayPublish(topic, envelope, false, 90, CAP, 'snapshot', 5);
		const delivered = await client.next(f => f.json?.event === 'snapshot');
		expect(delivered.json).toEqual(JSON.parse(envelope));
		expect(client.announces()).toHaveLength(0);
		expect(client.binaries()).toHaveLength(0);
		expect(sharedTopics.has(topic)).toBe(false);
		expect(sharedTopics.size).toBe(MAX_SHARED_TOPICS);
		expect(events).toHaveLength(1);
		expect(events[0]).toMatchObject({ errorId: 'ADAPTER-ERR-SHARED-TOPICS-FULL', limit: 4096, active: 4096 });
	} finally {
		for (const held of pinned) {
			releaseSharedWireId(held);
			if (!initial.has(held)) sharedTopics.delete(held);
		}
		dispose();
		client.close();
	}
});

it('keeps ordinary and epoch-stamped frames separate across successive shared publications', async () => {
	const topic = 'shared.generations';
	const clients = [];
	const wire = {
		capability: CAP, schemaVersion: 1, shared: true,
		encode(event, data) { return new TextEncoder().encode(JSON.stringify({ event, data })); }
	};
	try {
		// Two peers of each spelling exercise all four shared fan-outs.
		for (const binary of [true, false]) {
			for (const modern of [true, false]) {
				const caps = [...(binary ? [CAP] : []), ...(modern ? ['seq.epoch:1'] : [])];
				for (let n = 0; n < 2; n++) {
					const client = connect();
					clients.push({ client, binary, modern });
					await client.open();
					if (caps.length) client.send({ type: 'hello', caps });
					client.send({ type: 'subscribe', topic, ref: 1 });
					await client.next(f => f.json?.type === 'subscribed' && f.json.topic === topic);
				}
			}
		}
		for (const seq of [1, 2]) {
			expect(rt.handler.platform.publishWire(topic, 'update', { tick: seq }, wire, { seq, epoch: 41 + seq })).toBe(true);
		}
		await Promise.all(clients.map(async ({ client, binary, modern }) => {
			await client.next(f => binary ? f.binary && parseBinaryFrame(f.binary)?.seq === 2 : f.json?.seq === 2);
			const frames = binary ? client.binaries() : client.envelopes(topic, 'update');
			expect(frames).toHaveLength(2);
			for (const [i, frame] of frames.entries()) {
				expect(frame.seq).toBe(i + 1);
				expect(frame.epoch).toBe(modern ? 42 + i : undefined);
				expect(binary ? decodePayload(frame.payload).data : frame.data).toEqual({ tick: i + 1 });
			}
			expect(binary ? client.envelopes(topic, 'update') : client.binaries()).toEqual([]);
		}));
	} finally {
		for (const { client } of clients) client.close();
	}
}, 30000);

it('separates shared JSON writes and explicit binary sends by negotiated generation', async () => {
	const topic = 'mixed.explicit-epoch';
	const clients = [];
	try {
		for (const modern of [false, true, true, false]) {
			const client = connect();
			clients.push({ client, modern });
			await client.open();
			client.send({ type: 'hello', caps: [CAP, 'wire.noseq:1', ...(modern ? ['seq.epoch:1'] : [])] });
			client.send({ type: 'subscribe', topic, ref: 1 });
			await client.next(f => f.json?.type === 'subscribed' && f.json.topic === topic);
		}
		for (const epoch of [0, 0xffffffff]) {
			const seq = epoch === 0 ? 1 : 2;
			expect(rt.handler.platform.publish(topic, 'plain', { seq }, { seq, epoch })).toBe(true);
			await Promise.all(clients.map(async ({ client, modern }) => {
				await client.next(f => f.json?.event === 'plain' && f.json.seq === seq);
				expect(client.envelopes(topic, 'plain')[seq - 1].epoch).toBe(modern ? epoch : undefined);
				client.send({ cmd: 'sendWire', topic, event: 'direct', data: { seq }, options: { seq, epoch } });
				await client.next(f => f.binary && parseBinaryFrame(f.binary)?.seq === seq);
				const direct = client.binaries()[seq - 1];
				expect(direct.epoch).toBe(modern ? epoch : undefined);
				expect(decodePayload(direct.payload)).toEqual({ event: 'direct', data: { seq } });
			}));
		}
	} finally {
		for (const { client } of clients) client.close();
	}
}, 30000);
