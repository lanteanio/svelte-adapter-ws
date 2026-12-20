// Inspect the real TCP write queue in the publishing turn. Equal bytes
// alone would miss a fresh frame allocation for each recipient.
import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { WebSocket } from 'ws';
import { it, expect, beforeAll, afterAll, vi } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { parseBinaryFrame } from '../src/runtime/wire.js';
import { decodeValue } from '../src/runtime/wire-value.js';

const topic = 'arena:1';
const wire = { capability: 'point:1', schemaVersion: 1, encode: (_, data) => Uint8Array.of(data) };
const clients = [];
let payload, runtime, platform, open, peers;

beforeAll(async () => {
	payload = buildRuntime({
		native: true,
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource: [
			'export function open(ws) { open.peers.push(ws); }',
			'open.peers = []; open.drains = 0;',
			'export function subscribe() { return true; }',
			'export function drain() { open.drains++; }'
		].join('\n')
	});
	runtime = await bootRuntime(payload);
	platform = runtime.handler.platform;
	({ open } = await import(pathToFileURL(join(payload.dir, 'server/ws-handler.js')).href));
	peers = open.peers;
	for (let i = 0; i < 8; i++) {
		const ws = new WebSocket('ws://127.0.0.1:' + runtime.port + '/ws', { perMessageDeflate: false });
		const messages = [];
		clients.push({ ws, messages });
		const subscribed = new Promise(resolve => ws.on('message', (raw, binary) => {
			if (binary) messages.push(parseBinaryFrame(raw));
			else {
				const frame = JSON.parse(raw);
				if (frame.type === 'subscribed') resolve();
				if (frame.event) messages.push(frame);
			}
		}));
		await once(ws, 'open');
		const caps = i < 6 ? ['point:1', 'legacy:1', 'batch:1', 'game.fanout:1'] : [];
		if (i === 4 || i === 5) caps.push('wire.noseq:1');
		if (caps.length) ws.send(JSON.stringify({ type: 'hello', caps }));
		ws.send(JSON.stringify({ type: 'subscribe', topic, ref: 1 }));
		await subscribed;
	}
	// A second pair uses a different numeric id for the same topic.
	for (const i of [2, 3]) expect(platform.sendWire(peers[i], 'other', 'prime', 9, wire)).toBe(1);
	await vi.waitFor(() => expect(clients.filter(c => c.messages.length)).toHaveLength(2));
}, 30000);

afterAll(async () => {
	for (const { ws } of clients) ws.terminate();
	await runtime?.close();
	payload?.cleanup();
});

function startTurn() {
	for (const c of clients) c.messages.length = 0;
	// The first text send in a turn goes straight to the socket.
	for (const peer of peers) expect(peer.send('{}')).toBe(1);
}

function queued(peer) {
	expect(peer.getBufferedAmount()).toBe(0);
	return peer._raw._socket.writableBuffer.map(write => write.chunk);
}

function lastFrames() {
	const frames = peers.map(peer => queued(peer).at(-1));
	for (const frame of frames) expect(Buffer.isBuffer(frame)).toBe(true);
	return frames;
}

async function received(counts) {
	await vi.waitFor(() => expect(clients.map(c => c.messages.length)).toEqual(counts));
	expect(open.drains).toBe(0);
}

it.each([
	['stateless', wire],
	['baseline', { ...wire, capability: 'legacy:1', state: { onAttach: () => null, onDetach() {} } }]
])('shares %s frames by wire id and sequence layout, including JSON readers', async (_, codec) => {
	startTurn();
	platform.publishWire(topic, 'move', 17, codec, { seq: false });
	const first = lastFrames();
	platform.publishWire(topic, 'move', 18, codec, { seq: false });
	const second = lastFrames();
	for (const frames of [first, second]) {
		expect(new Set(frames).size).toBe(4);
		for (let i = 0; i < 8; i += 2) expect(frames[i]).toBe(frames[i + 1]);
	}
	await received(Array(8).fill(2));
	for (const c of clients.slice(0, 6)) expect(c.messages.map(m => m.payload[0])).toEqual([17, 18]);
	for (const c of clients.slice(6)) expect(c.messages.map(m => m.data)).toEqual([17, 18]);
	expect(clients[0].messages[0].topicId).not.toBe(clients[2].messages[0].topicId);
	expect(first[4].length).toBe(first[0].length - 1);
});

it('shares a declined batch entry only at its original index across exclusions', async () => {
	startTurn();
	platform.publishWireBatch(topic, 'move', [
		{ data: 1, excludeWs: peers[0] }, { data: 2, excludeWs: peers[6] }, { data: 3 }
	], { ...wire, capability: 'batch:1', state: { onAttach: () => ({}), onDetach() {} }, encode: () => null });
	const frames = peers.map(queued);
	expect(frames[1]).toHaveLength(3);
	expect(frames[0][0]).toBe(frames[1][1]);
	expect(frames[6][0]).toBe(frames[1][0]);
	for (const row of frames) expect(row.at(-1)).toBe(frames[1][2]);
	await received([2, 3, 3, 3, 3, 3, 2, 3]);
	for (const [i, client] of clients.entries()) {
		expect(client.messages.map(m => m.data)).toEqual(i === 0 ? [2, 3] : i === 6 ? [1, 3] : [1, 2, 3]);
	}
});

it('shares compact game frames by id and the JSON envelope by room', async () => {
	startTurn();
	expect(platform.publishGame(null, topic, 'move', 19).delivered).toBe(8);
	const frames = lastFrames();
	expect(new Set(frames).size).toBe(3);
	expect(frames[0]).toBe(frames[4]);
	expect(frames[2]).toBe(frames[3]);
	expect(frames[6]).toBe(frames[7]);
	await received(Array(8).fill(1));
	for (const c of clients.slice(0, 6)) expect(decodeValue(c.messages[0].payload).slice(0, 2)).toEqual(['move', 19]);
	for (const c of clients.slice(6)) expect(c.messages[0].data).toBe(19);
});

it('shares a game envelope when no reader negotiated compact frames', async () => {
	for (const i of [6, 7]) await platform.subscribe(peers[i], 'arena:2');
	startTurn();
	expect(platform.publishGame(null, 'arena:2', 'move', 22).delivered).toBe(2);
	const frame = queued(peers[6]).at(-1);
	expect(Buffer.isBuffer(frame)).toBe(true);
	expect(queued(peers[7]).at(-1)).toBe(frame);
	await received([0, 0, 0, 0, 0, 0, 1, 1]);
	for (const c of clients.slice(6)) expect(c.messages[0].data).toBe(22);
});

it('keeps decorated sends and graceful close in order on filtered sends', async () => {
	const peer = peers[0], saved = peer.send;
	const calls = [];
	peer.send = function (...args) { calls.push(args); return saved.apply(this, args); };
	startTurn();
	calls.length = 0;
	try {
		expect(platform.sendTo(() => true, topic, 'msg', 'snow \u96ea')).toBe(8);
	} finally { delete peer.send; }
	const frames = lastFrames();
	expect(calls).toHaveLength(1);
	expect(calls[0]).toEqual([expect.any(String), false, false]);
	expect(frames[0]).not.toBe(frames[1]);
	expect(new Set(frames.slice(1)).size).toBe(1);
	const closed = clients.map(({ ws }) => once(ws, 'close'));
	for (const ws of peers) ws.end(4001, 'bye');
	for (const [code, reason] of await Promise.all(closed)) {
		expect(code).toBe(4001);
		expect(reason.toString()).toBe('bye');
	}
	await received(Array(8).fill(1));
	for (const c of clients) expect(c.messages[0].data).toBe('snow \u96ea');
});
