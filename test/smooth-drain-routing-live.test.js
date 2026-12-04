import { once } from 'node:events';
import { expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { SMOOTH_CAPABILITY, SMOOTH_TOPIC_PREFIX, SmoothDecodeDict, decodeSmooth } from '../src/plugins/smooth/codec.js';
import { parseBinaryFrame } from '../src/runtime/wire.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const topic = `${SMOOTH_TOPIC_PREFIX}room`;
const probeTopic = 'smooth-drain-probe';
const smoothModule = new URL('../src/plugins/smooth/server.js', import.meta.url).href;

const wsHandlerSource = `
import { createSmoothAuthority, createSmoothWireCodec, SmoothDrainError } from ${JSON.stringify(smoothModule)};

const failure = new Error('injection failed');
const topic = ${JSON.stringify(topic)};
const probeTopic = ${JSON.stringify(probeTopic)};
const tickTime = 1000;
const codec = createSmoothWireCodec({ timeSource: () => tickTime });
let injectedFailed = false;
const authority = createSmoothAuthority({
	apply(state, command, ctx) {
		ctx.emitEvent('applied', command.delta, { toAuthor: command.toAuthor });
		if (command.injected && !injectedFailed) {
			injectedFailed = true;
			throw failure;
		}
		return { x: state.x + command.delta };
	}
});

function deliver(tick, platform) {
	for (const update of tick.updates) {
		platform.publishWire(topic, 'update', { key: update.key, data: update.state }, codec,
			update.commanded ? { excludeWs: update.ws } : undefined);
	}
	for (const ack of tick.acks) {
		platform.sendWire(ack.ws, topic, 'ack', { id: ack.id, state: ack.state, t: tickTime }, codec);
	}
	for (const event of tick.events) {
		platform.publishWire(topic, 'event', { key: event.key, data: event.data }, codec,
			event.commanded && !event.opts?.toAuthor ? { excludeWs: event.ws } : undefined);
	}
}

export async function message(ws, { msg, platform }) {
	if (msg?.type !== 'smooth-drain-probe') return;
	let reply = {};
	if (msg.operation === 'watch') {
		reply.denial = await platform.subscribe(ws, topic);
		reply.subscribed = ws.isSubscribed(topic);
	} else if (msg.operation === 'enqueue') {
		authority.ensure('owner', ws, { x: 0 });
		authority.enqueue('owner', [
			{ id: 1, cmd: { delta: 1 } },
			{ id: 2, cmd: { delta: 2, toAuthor: true } }
		]);
		authority.inject('owner', { delta: 4, injected: true });
	} else if (msg.operation === 'tick') {
		let tick;
		try { tick = authority.drain(); }
		catch (error) {
			if (!(error instanceof SmoothDrainError)) throw error;
			tick = error.partial;
			reply = { code: error.code, causeMatches: error.cause === failure };
		}
		deliver(tick, platform);
	}
	platform.send(ws, probeTopic, 'reply', { ...reply, nonce: msg.nonce });
}
`;

function connect(port) {
	const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
	const ready = once(ws, 'open');
	const messages = [];
	const replies = new Map();
	const topics = new Map();
	const dictionary = new SmoothDecodeDict();
	let nonce = 0;
	ws.on('message', (raw, binary) => {
		if (binary) messages.push({ binary: raw });
		else {
			const frame = JSON.parse(raw.toString());
			if (frame.topic === probeTopic && frame.event === 'reply') replies.set(frame.data.nonce, frame.data);
			else messages.push({ frame });
		}
	});
	async function ask(operation) {
		const id = ++nonce;
		ws.send(JSON.stringify({ type: 'smooth-drain-probe', operation, nonce: id }));
		await expect.poll(() => replies.get(id), { timeout: 3000 }).toBeDefined();
		return replies.get(id);
	}
	return {
		ws,
		async watch() {
			await ready;
			ws.send(JSON.stringify({ type: 'hello', caps: [SMOOTH_CAPABILITY] }));
			expect(await ask('watch')).toMatchObject({ denial: null, subscribed: true });
		},
		ask,
		read() {
			const deliveries = [];
			for (const { binary, frame } of messages.splice(0)) {
				if (binary) {
					const parsed = parseBinaryFrame(binary);
					expect(parsed).not.toBeNull();
					expect(topics.get(parsed.topicId)).toBe(topic);
					const decoded = decodeSmooth(parsed.payload, dictionary, parsed.schemaVersion);
					expect(decoded).not.toBeNull();
					deliveries.push([true, decoded.event, decoded.data]);
				} else if (frame.type === 'wire-id') topics.set(frame.id, frame.topic);
				else if (frame.topic === topic) deliveries.push([false, frame.event, frame.data]);
			}
			return deliveries;
		}
	};
}

it('routes committed smooth output once to the owner and observer through the built runtime', async () => {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource
	});
	let runtime;
	let owner;
	let observer;
	try {
		runtime = await bootRuntime(payload);
		owner = connect(runtime.port);
		observer = connect(runtime.port);
		await Promise.all([owner.watch(), observer.watch()]);
		await owner.ask('enqueue');
		expect(await owner.ask('tick')).toMatchObject({ code: 'SMOOTH_DRAIN_FAILED', causeMatches: true });
		await observer.ask('barrier');
		expect(owner.read()).toEqual([
			[true, 'ack', { id: 2, state: { x: 3 }, t: 1000 }],
			[false, 'event', { key: '2:0', data: 2 }]
		]);
		expect(observer.read()).toEqual([
			[true, 'update', { key: 'owner', data: { x: 3 } }],
			[false, 'event', { key: '1:0', data: 1 }],
			[false, 'event', { key: '2:0', data: 2 }]
		]);

		await owner.ask('tick');
		await observer.ask('barrier');
		for (const client of [owner, observer]) {
			expect(client.read()).toEqual([
				[true, 'update', { key: 'owner', data: { x: 7 } }],
				[false, 'event', { key: expect.any(String), data: 4 }]
			]);
		}
		await owner.ask('tick');
		await observer.ask('barrier');
		expect([owner.read(), observer.read()]).toEqual([[], []]);
	} finally {
		owner?.ws.terminate();
		observer?.ws.terminate();
		try { await runtime?.close(); }
		finally { payload.cleanup(); }
	}
});
