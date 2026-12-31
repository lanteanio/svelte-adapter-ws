import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { parseBinaryFrame } from '../src/runtime/wire.js';
import { decodeValue } from '../src/runtime/wire-value.js';
import { startRealRuntime } from './helpers/real-runtime.js';

async function connect(url) {
	const ws = new WebSocket(url);
	const rooms = new Map();
	const events = [];
	const records = [];
	ws.on('message', (raw, binary) => {
		if (binary) {
			const { topicId, seq, payload } = parseBinaryFrame(raw);
			const [event, data] = decodeValue(payload);
			events.push([rooms.get(topicId), seq, event, data, 'binary']);
		} else {
			const frame = JSON.parse(raw);
			if (frame.type === 'wire-id') rooms.set(frame.id, frame.topic);
			if (frame.event === 'move') events.push([frame.topic, frame.seq, frame.event, frame.data, 'json']);
			records.push(frame);
		}
	});
	await new Promise((resolve, reject) => { ws.once('open', resolve); ws.once('error', reject); });
	return { ws, events, records, send(value) { ws.send(JSON.stringify(value)); } };
}

async function until(predicate) {
	const end = Date.now() + 4000;
	while (!predicate()) {
		if (Date.now() >= end) throw new Error('Timed out waiting for game room delivery');
		await new Promise(resolve => setTimeout(resolve, 10));
	}
}

for (const surface of ['production', 'createTestServer']) {
	describe('game room serialization on ' + surface, () => {
		let server, platform, sockets;
		beforeAll(async () => {
			if (surface === 'production') {
				server = await startRealRuntime();
				({ platform } = await import(new URL('./fixture/build/handler/platform.js', import.meta.url).href));
				({ wsConnections: sockets } = await import(new URL('./fixture/build/handler/state.js', import.meta.url).href));
			} else {
				const { createTestServer } = await import('../src/testing.js');
				sockets = new Set();
				server = await createTestServer({
					handler: { open(ws) { sockets.add(ws); } }
				});
				platform = server.platform;
			}
		}, 120000);
		afterAll(async () => {
			if (surface === 'production') await server?.stop();
			else await server?.close();
		});

		it('preserves the next sequence when compact serialization cannot read a value', async () => {
			const topic = 'game-room-serialization';
			const json = await connect(server.wsUrl);
			const compact = await connect(server.wsUrl);
			try {
				compact.send({ type: 'hello', caps: ['game.fanout:1'] });
				for (const peer of [json, compact]) {
					peer.send({ type: 'subscribe', topic, ref: 1 });
					await until(() => peer.records.some(frame => frame.type === 'subscribed' && frame.ref === 1));
				}
				let reads = 0;
				expect(() => platform.publishGame(null, topic, 'move', { get unavailable() {
					if (++reads === 2) throw new Error('Value unavailable');
					return true;
				} })).toThrow(TypeError);
				expect(reads).toBe(2);
				expect(platform.publishGame(null, topic, 'move', { ok: true })).toEqual({ seq: 1, delivered: 2 });
				await until(() => json.events.length > 0 && compact.events.length > 0);
				expect(json.events).toEqual([[topic, 1, 'move', { ok: true }, 'json']]);
				expect(compact.events).toEqual([[topic, 1, 'move', { ok: true }, 'binary']]);
			} finally {
				json.ws.terminate();
				compact.ws.terminate();
			}
		});

		it('reads each JSON subscriber once with a compact peer in another room', async () => {
			const topic = 'game-room-one-pass';
			const json = await connect(server.wsUrl);
			const compact = await connect(server.wsUrl);
			try {
				compact.send({ type: 'hello', caps: ['game.fanout:1'] });
				json.send({ type: 'subscribe', topic, ref: 1 });
				compact.send({ type: 'subscribe', topic: topic + '-other', ref: 2 });
				await until(() => json.records.some(frame => frame.type === 'subscribed')
					&& compact.records.some(frame => frame.type === 'subscribed'));
				const target = [...sockets].find(ws => { try { return ws.isSubscribed(topic); } catch { return false; } });
				const original = target.getUserData;
				let reads = 0;
				target.getUserData = function () { reads++; return original.call(this); };
				try {
					expect(platform.publishGame(null, topic, 'move', 2)).toEqual({ seq: 1, delivered: 1 });
					expect(reads).toBe(1);
				} finally {
					target.getUserData = original;
				}
				await until(() => json.events.length > 0);
				expect(json.events).toEqual([[topic, 1, 'move', 2, 'json']]);
			} finally {
				json.ws.terminate();
				compact.ws.terminate();
			}
		});
	});
}
