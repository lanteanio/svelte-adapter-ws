// Real-peer wire compatibility tests over createTestServer + ws clients:
// verifies that binary peers and JSON peers observe identical decoded payloads
// for mixed Smooth groups, consecutive repeated numeric groups, wide CellSnap
// records (single and grouped), single-label ACK recovery, and short packed
// Cursor frames, and that malformed frames never poison subsequent decodes.

import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from '../src/testing.js';
import { parseBinaryFrame } from '../src/runtime/wire.js';
import {
	SmoothDecodeDict,
	SMOOTH_CAPABILITY,
	SMOOTH_SCHEMA_VERSION,
	decodeSmooth
} from '../src/plugins/smooth/codec.js';
import { createSmoothWireCodec } from '../src/plugins/smooth/server.js';
import {
	CELL_CAPABILITY,
	CELL_SCHEMA_VERSION,
	createCellWireCodec,
	decodeCell
} from '../src/plugins/smooth/cell-codec.js';
import {
	CURSOR_CAPABILITY,
	CURSOR_CAPABILITY_DICT,
	CURSOR_CAPABILITY_TIME,
	CURSOR_CAPABILITY_STREAM,
	CURSOR_SCHEMA_VERSION_STREAM,
	CursorDecodeDict,
	decodeCursor
} from '../src/plugins/cursor/codec.js';
import { createCursorWireCodec } from '../src/plugins/cursor/server.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(pred, timeout = 3000, step = 15) {
	const deadline = Date.now() + timeout;
	for (;;) {
		const v = pred();
		if (v) return v;
		if (Date.now() > deadline) throw new Error('until() timed out');
		await sleep(step);
	}
}

let server;
let sockets = [];

async function connectPeer(url, caps, topic) {
	const ws = new WebSocket(url);
	const frames = { json: [], binary: [] };
	ws.on('message', (data, isBinary) => {
		if (isBinary) {
			frames.binary.push(new Uint8Array(data));
			return;
		}
		try {
			const obj = JSON.parse(data.toString());
			if (obj && obj.topic !== undefined && obj.event !== undefined) frames.json.push(obj);
		} catch { /* ignore control frames */ }
	});
	await new Promise((resolve, reject) => {
		ws.on('open', resolve);
		ws.on('error', reject);
	});
	if (caps) ws.send(JSON.stringify({ type: 'hello', caps }));
	if (topic) ws.send(JSON.stringify({ type: 'subscribe', topic }));
	await sleep(60);
	sockets.push(ws);
	return { ws, frames };
}

describe('real-peer Smooth, CellSnap and Cursor wire compatibility', () => {
	afterEach(async () => {
		for (const ws of sockets) {
			try { ws.close(); } catch { /* already closed */ }
		}
		sockets = [];
		await server?.close();
		server = null;
	});

	it('delivers mixed Smooth groups, consecutive numeric groups, rollback, and ACK recovery identically to binary and JSON peers', async () => {
		let peerWs = null;
		server = await createTestServer({
			handler: {
				open(ws) { peerWs = ws; }
			}
		});
		const topic = 'world:smooth';
		const codec = createSmoothWireCodec();
		const bin = await connectPeer(server.wsUrl, [SMOOTH_CAPABILITY], topic);
		const binServerWs = peerWs;
		const json = await connectPeer(server.wsUrl, [], topic);
		const jsonServerWs = peerWs;

		const dec = new SmoothDecodeDict();
		const keys = ['a', 'b', 'c'];

		// Three consecutive numeric-only groups (exercises knownRows cache)
		// followed by mixed label + numeric + removal groups and a single update.
		const batches = [
			keys.map((key, i) => ({ key, data: { x: 1 + i, y: 10 + i, hp: 100, tag: 'init' } })),
			keys.map((key, i) => ({ key, data: { x: 2 + i, y: 12 + i, hp: 99, tag: 'init' } })),
			keys.map((key, i) => ({ key, data: { x: 3 + i, y: 14 + i, hp: 98, tag: 'init' } })),
			keys.map((key, i) => ({ key, data: { x: 4 + i, y: 16 + i, hp: 'paused', tag: 'mix-' + i } })),
			keys.map((key, i) => ({ key, data: { x: 5 + i, y: 18 + i, hp: 95 - i, tag: 'back-' + i } }))
		];
		for (const updates of batches) {
			server.platform.publishWire(topic, 'update-batch', { updates }, codec);
		}
		server.platform.publishWire(topic, 'update', { key: 'a', data: { x: 9, y: 25, hp: 90, tag: 'single' } }, codec);
		server.platform.publishWire(topic, 'update-batch', {
			updates: [
				{ key: 'a', data: { x: 10, y: 26, hp: 89, tag: 'single' } },
				{ key: 'c', remove: true }
			]
		}, codec);

		const expectedCount = batches.length + 2;
		await until(() => bin.frames.binary.length >= expectedCount && json.frames.json.length >= expectedCount);

		for (let i = 0; i < expectedCount; i++) {
			const frame = parseBinaryFrame(bin.frames.binary[i]);
			expect(frame.schemaVersion).toBe(SMOOTH_SCHEMA_VERSION);
			// Malformed truncated and trailing-byte copies must roll back cleanly.
			expect(decodeSmooth(frame.payload.subarray(0, frame.payload.length - 1), dec)).toBeNull();
			expect(decodeSmooth(Uint8Array.of(...frame.payload, 1), dec)).toBeNull();
			const decoded = decodeSmooth(frame.payload, dec);
			expect(decoded).not.toBeNull();
			expect(decoded.event).toBe(json.frames.json[i].event);
			expect(decoded.data).toEqual(json.frames.json[i].data);
		}

		// Owner ACKs with single changed text labels (exercises direct ACK string path).
		const ackStartBin = bin.frames.binary.length;
		const ackStartJson = json.frames.json.length;
		const big = 'prefix-' + 'z'.repeat(4096) + '-suffix';
		const acks = [
			{ id: 1, t: 2000, state: { x: 1, tag: big.slice(0, 12) } },
			{ id: 2, t: 2016, state: { x: 1, tag: 'x'.repeat(256) } },
			{ id: 3, t: 2032, state: { x: 1, tag: '\u2603' } },
			{ id: 4, t: 2048, state: { x: 2, tag: '\u2603' } }
		];
		for (const ack of acks) {
			server.platform.sendWire(binServerWs, topic, 'ack', ack, codec);
			server.platform.sendWire(jsonServerWs, topic, 'ack', ack, codec);
		}
		await until(() => bin.frames.binary.length >= ackStartBin + acks.length && json.frames.json.length >= ackStartJson + acks.length);
		for (let i = 0; i < acks.length; i++) {
			const frame = parseBinaryFrame(bin.frames.binary[ackStartBin + i]);
			expect(decodeSmooth(frame.payload.subarray(0, frame.payload.length - 1), dec)).toBeNull();
			const decoded = decodeSmooth(frame.payload, dec);
			expect(decoded).toEqual({ event: 'ack', data: acks[i] });
			expect(json.frames.json[ackStartJson + i].data).toEqual(acks[i]);
		}
	});

	it('delivers repeated wide CellSnap single and batch states identically to binary and JSON peers', async () => {
		server = await createTestServer({});
		const topic = 'world:cell:0,0';
		const codec = createCellWireCodec();
		const bin = await connectPeer(server.wsUrl, [CELL_CAPABILITY], topic);
		const json = await connectPeer(server.wsUrl, [], topic);

		const wide = {};
		for (let i = 0; i < 40; i++) wide['stat' + i] = i * 7 - 100;
		const shifted = { ...wide };
		delete shifted.stat20;
		shifted.other20 = 2 ** 32;

		server.platform.publishWire(topic, 'update', { key: 'hero', data: wide, t: 100 }, codec);
		server.platform.publishWire(topic, 'update', { key: 'hero', data: wide, t: 116 }, codec);
		server.platform.publishWire(topic, 'cell-batch', {
			entries: [
				{ key: 'hero', data: wide, t: 132 },
				{ key: 'npc', data: wide, t: 132 }
			],
			t: 132
		}, codec);
		server.platform.publishWire(topic, 'update', { key: 'hero', data: shifted, t: 148 }, codec);
		server.platform.publishWire(topic, 'update', { key: 'hero', data: wide, t: 164 }, codec);

		await until(() => bin.frames.binary.length >= 5 && json.frames.json.length >= 5);
		for (let i = 0; i < 5; i++) {
			const frame = parseBinaryFrame(bin.frames.binary[i]);
			expect(frame.schemaVersion).toBe(CELL_SCHEMA_VERSION);
			expect(decodeCell(frame.payload.subarray(0, frame.payload.length - 1), frame.schemaVersion)).toBeNull();
			const decoded = decodeCell(frame.payload, frame.schemaVersion);
			expect(decoded).not.toBeNull();
			expect(decoded.event).toBe(json.frames.json[i].event);
			if (decoded.event === 'update') {
				expect({ ...decoded.data, t: decoded.t }).toEqual(json.frames.json[i].data);
			} else {
				expect(decoded.t).toBe(json.frames.json[i].data.t);
				expect(decoded.data.entries.map(e => ({ key: e.key, data: e.data }))).toEqual(
					json.frames.json[i].data.entries.map(e => ({ key: e.key, data: e.data }))
				);
			}
		}
	});

	it('delivers short packed Cursor frames identically to binary and JSON peers', async () => {
		server = await createTestServer({});
		const topic = 'canvas:cursors';
		const codec = createCursorWireCodec();
		const bin = await connectPeer(server.wsUrl, [
			CURSOR_CAPABILITY,
			CURSOR_CAPABILITY_DICT,
			CURSOR_CAPABILITY_TIME,
			CURSOR_CAPABILITY_STREAM
		], topic);
		const json = await connectPeer(server.wsUrl, [], topic);

		const dec = new CursorDecodeDict();
		const moves = [
			{ key: 'u1', data: { x: 100, y: 200 } },
			{ key: 'u1', data: { x: 103, y: 202 } },
			{ key: 'u1', data: { x: 106, y: 204 } }
		];
		for (const u of moves) {
			server.platform.publishWire(topic, 'update', u, codec);
		}
		server.platform.publishWire(topic, 'bulk', [
			{ key: 'u1', data: { x: 109, y: 206 } },
			{ key: 'u2', data: { x: 50, y: 60 } }
		], codec);

		await until(() => bin.frames.binary.length >= 4 && json.frames.json.length >= 4);
		for (let i = 0; i < 4; i++) {
			const frame = parseBinaryFrame(bin.frames.binary[i]);
			expect(frame.schemaVersion).toBe(CURSOR_SCHEMA_VERSION_STREAM);
			const decoded = decodeCursor(frame.payload, dec, frame.schemaVersion);
			expect(decoded).not.toBeNull();
			expect(decoded.event).toBe(json.frames.json[i].event);
			expect(decoded.data).toEqual(json.frames.json[i].data);
		}
	});
});
