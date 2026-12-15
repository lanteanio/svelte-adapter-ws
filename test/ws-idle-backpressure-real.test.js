// A client that keeps up is never reported as backpressured. Writes made inside
// ws.cork() and broadcasts to idle subscribers return SUCCESS, shed nothing,
// leave getBufferedAmount() at 0 and never call the drain hook. Only bytes the
// transport has not taken count, as with the native tier, whose cork buffer is
// not part of the buffered amount.
import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import WebSocket from 'ws';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const SUCCESS = 1;
const DROPPED = 2;

let payload, runtime, handler;
const clients = [];

beforeAll(async () => {
	payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource: `
			export const peers = [];
			export const drains = [];
			export function open(ws) { peers.push(ws); }
			export function subscribe() { return true; }
			export function drain(ws) { drains.push(peers.indexOf(ws)); }
		`
	});
	runtime = await bootRuntime(payload);
	handler = await import(pathToFileURL(join(payload.dir, 'server/ws-handler.js')).href);
	for (let i = 0; i < 3; i++) {
		const client = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
		clients.push(client);
		await once(client, 'open');
		const subscribed = new Promise((resolve) => {
			const listen = (raw) => {
				if (JSON.parse(raw).type !== 'subscribed') return;
				client.off('message', listen);
				resolve();
			};
			client.on('message', listen);
		});
		client.send(JSON.stringify({ type: 'subscribe', topic: 'board', ref: 1 }));
		await subscribed;
	}
	expect(handler.peers).toHaveLength(3);
}, 60000);

afterAll(async () => {
	for (const client of clients) client.terminate();
	await runtime?.close();
	payload?.cleanup();
});

/** Resolve once `client` has received `count` text frames matching `match`. */
function receive(client, count, match) {
	let seen = 0;
	return new Promise((resolve) => {
		const listen = (raw) => {
			if (!match(String(raw))) return;
			if (++seen < count) return;
			client.off('message', listen);
			resolve(seen);
		};
		client.on('message', listen);
	});
}

const settle = () => new Promise((resolve) => setTimeout(resolve, 50));

describe('send results for clients that keep up', () => {
	it('leaves the buffered amount at 0 and never drains after broadcasts to idle subscribers', async () => {
		const platform = runtime.handler.platform;
		await settle();
		const drainsBefore = handler.drains.length;
		const buffered = [];
		for (let n = 0; n < 6; n++) {
			const marker = `"n":${n}`;
			const delivered = clients.map((client) => receive(client, 1, (text) => text.includes(marker)));
			expect(platform.publish('board', 'update', { n })).toBe(true);
			buffered.push(handler.peers.map((peer) => peer.getBufferedAmount()));
			await Promise.all(delivered);
		}
		await settle();
		expect({ buffered, drains: handler.drains.slice(drainsBefore) })
			.toEqual({ buffered: Array.from({ length: 6 }, () => [0, 0, 0]), drains: [] });
	});

	it('keeps saved subscription and address methods on the original peer', async () => {
		const { subscribe, unsubscribe, isSubscribed, getTopics, getRemoteAddress, getRemoteAddressAsText } = handler.peers[1];
		const { publish } = handler.peers[0];
		expect(Array.from(new Uint8Array(getRemoteAddress()))).toEqual([127, 0, 0, 1]);
		expect(new TextDecoder().decode(getRemoteAddressAsText())).toMatch(/127\.0\.0\.1$/);
		expect(() => subscribe('')).toThrow('Invalid WebSocket subscription topic');
		expect(() => publish('', 'unused')).toThrow('Invalid WebSocket publish topic');
		expect(subscribe('saved')).toBe(true);
		try {
			expect(isSubscribed('saved')).toBe(true);
			expect(getTopics()).toContain('saved');
			const delivered = receive(clients[1], 1, text => text === 'private');
			expect(publish('saved', 'private')).toBe(true);
			await delivered;
		} finally { unsubscribe('saved'); }
		expect(isSubscribed('saved')).toBe(false);
		expect(publish('saved', 'gone')).toBe(false);
	});

	it('preserves saved callbacks and returns SUCCESS inside cork on an idle socket', async () => {
		const peer = handler.peers[1];
		const { send, getUserData, getBufferedAmount, cork } = peer;
		await settle();
		const drainsBefore = handler.drains.length;
		const delivered = receive(clients[1], 1, (text) => text === 'corked');
		let status = -1;
		let bufferedInside = -1;
		expect(getUserData()).toBe(peer.getUserData());
		expect(getUserData()).not.toBe(handler.peers[0].getUserData());
		expect(cork(() => {
			status = send('corked');
			bufferedInside = getBufferedAmount();
		})).toBe(peer);
		expect(status).toBe(SUCCESS);
		expect(bufferedInside).toBe(0);
		expect(peer.getBufferedAmount()).toBe(0);
		await delivered;
		await settle();
		expect(handler.drains.slice(drainsBefore)).toEqual([]);
	});

	it('sheds nothing when a fast client receives more than maxBackpressure inside one cork', async () => {
		// 1100 frames of 1 KiB exceed the default 1 MiB maxBackpressure in total.
		const peer = handler.peers[0];
		const chunk = 'x'.repeat(1024);
		const count = 1100;
		const delivered = receive(clients[0], count, (text) => text === chunk);
		const statuses = [];
		peer.cork(() => {
			for (let i = 0; i < count; i++) statuses.push(peer.send(chunk));
		});
		expect(statuses).toHaveLength(count);
		expect(statuses.filter((status) => status === DROPPED)).toHaveLength(0);
		expect(clients[0].readyState).toBe(WebSocket.OPEN);
		expect(await delivered).toBe(count);
	}, 30000);

	it('submits one identical complete frame per idle peer before publish returns', async () => {
		const sockets = handler.peers.map((peer) => peer._raw._socket);
		const writes = sockets.map((socket) => vi.spyOn(socket, 'write'));
		try {
			const delivered = clients.map((client) => receive(client, 1, (text) => text.includes('"event":"instant"')));
			expect(runtime.handler.platform.publish('board', 'instant', { id: 1 })).toBe(true);
			const frame = writes[0].mock.calls[0][0];
			expect(Buffer.isBuffer(frame)).toBe(true);
			expect(frame[0]).toBe(0x81);
			for (const write of writes) {
				expect(write).toHaveBeenCalledOnce();
				expect(write.mock.calls[0][0]).toBe(frame);
			}
			await Promise.all(delivered);
		} finally {
			for (const write of writes) write.mockRestore();
		}
	});

	it('submits one vector per peer for shared and direct binary sends in a turn', async () => {
		const codec = {
			capability: 'test.cell:1', schemaVersion: 1, shared: true,
			encode: (_, index) => Buffer.alloc(index % 2 ? 32 : 140, index)
		};
		const group = [];
		const platform = runtime.handler.platform;
		const drainsBefore = handler.drains.length;
		try {
			for (let i = 0; i < 3; i++) {
				const client = new WebSocket('ws://127.0.0.1:' + runtime.port + '/ws');
				const item = { client, received: [] };
				group.push(item);
				await once(client, 'message');
				item.peer = handler.peers.at(-1);
				client.send(JSON.stringify({ type: 'hello', caps: [codec.capability] }));
				client.send(JSON.stringify({ type: 'subscribe', topic: 'cells', ref: 1 }));
				const [ack] = await once(client, 'message');
				expect(JSON.parse(String(ack)).type).toBe('subscribed');
				client.on('message', (frame, binary) => {
					if (binary) item.received.push(frame.at(-1));
				});
			}
			// Prime the shared and private IDs before counting transport writes.
			platform.publishWire('cells', 'cell', 7, codec);
			for (const { peer } of group) platform.sendWire(peer, 'private', 'ack', 8, codec);
			for (const item of group) {
				await expect.poll(() => item.received).toEqual([7, 8]);
				const socket = item.peer._raw._socket;
				item.single = vi.spyOn(socket, '_write');
				item.vector = vi.spyOn(socket, '_writev');
			}
			for (let n = 0; n < 6; n += 2) {
				expect(platform.publishWire('cells', 'cell', n, codec)).toBe(true);
				for (const { peer } of group) {
					expect(platform.sendWire(peer, 'private', 'ack', n + 1, codec)).toBe(SUCCESS);
					expect(peer.getBufferedAmount()).toBe(0);
				}
			}
			for (const item of group) {
				await expect.poll(() => item.received).toEqual([7, 8, 0, 1, 2, 3, 4, 5]);
				expect(item.single).not.toHaveBeenCalled();
				expect(item.vector).toHaveBeenCalledOnce();
			}
			expect(handler.drains.slice(drainsBefore)).toEqual([]);
		} finally {
			for (const { client, single, vector } of group) {
				single?.mockRestore();
				vector?.mockRestore();
				client.terminate();
			}
		}
	});

	it('counts a slow reader as soon as the transport holds a flushed vector', async () => {
		const client = new WebSocket('ws://127.0.0.1:' + runtime.port + '/ws');
		try {
			await once(client, 'message');
			const peer = handler.peers.at(-1);
			const start = handler.drains.length;
			client.pause();
			const chunk = Buffer.alloc(8192);
			let accepted = 0;
			let received = 0;
			client.on('message', () => received++);
			let pressure = false;
			while (accepted < 4096) {
				const result = peer.send(chunk, true);
				if (result === DROPPED) break;
				if (result === 0) pressure = true;
				accepted++;
			}
			expect(pressure).toBe(true);
			expect(accepted).toBeLessThan(4096);
			expect(peer.getBufferedAmount()).toBeGreaterThanOrEqual(1024 * 1024);
			expect(peer.send(chunk, true)).toBe(DROPPED);
			expect(handler.drains.slice(start)).toEqual([]);
			client.resume();
			await expect.poll(() => received, { timeout: 10000 }).toBe(accepted);
			expect(peer.getBufferedAmount()).toBe(0);
			expect(handler.drains.slice(start)).toEqual([handler.peers.indexOf(peer)]);
		} finally {
			client.terminate();
		}
	}, 15000);

	it('passes a decorated send the original three arguments while other peers share a frame', async () => {
		const peer = handler.peers[0];
		const original = peer.send;
		const seen = [];
		let status;
		peer.send = function (...args) {
			seen.push(args);
			status = original(...args);
			return status;
		};
		try {
			const delivered = clients.map((client) => receive(client, 1, (text) => text.includes('"event":"decorated"')));
			expect(runtime.handler.platform.publish('board', 'decorated', { id: 2 })).toBe(true);
			expect(seen).toEqual([[expect.stringContaining('"event":"decorated"'), false, false]]);
			expect(status).toBe(SUCCESS);
			await Promise.all(delivered);
		} finally {
			peer.send = original;
		}
	});

	it.each(['graceful', 'forced'])('keeps publication order through a same-turn %s close', async (mode) => {
		const client = new WebSocket('ws://127.0.0.1:' + runtime.port + '/ws');
		try {
			await once(client, 'message');
			client.send(JSON.stringify({ type: 'subscribe', topic: 'board', ref: 1 }));
			const [confirmation] = await once(client, 'message');
			expect(JSON.parse(String(confirmation)).type).toBe('subscribed');
			const { send, getUserData, getBufferedAmount, end, close } = handler.peers.at(-1);
			const data = getUserData();
			const received = [];
			const closed = once(client, 'close');
			client.on('message', (raw) => received.push(JSON.parse(String(raw)).event));
			const platform = runtime.handler.platform;
			expect(platform.publish('board', 'first', {})).toBe(true);
			expect(send('{"event":"direct"}')).toBe(SUCCESS);
			expect(platform.publish('board', 'last', {})).toBe(true);
			if (mode === 'graceful') end(1000);
			else close();
			const [code] = await closed;
			expect(code).toBe(mode === 'graceful' ? 1000 : 1006);
			expect(received).toEqual(['first', 'direct', 'last']);
			expect(getUserData()).toBe(data);
			expect(getBufferedAmount).toThrow(/closed WebSocket/);
			expect(() => send('late')).toThrow(/closed WebSocket/);
		} finally {
			client.terminate();
		}
	});

	it('hands an authorized backlog to an idle socket in one pass without drainage', async () => {
		const platform = runtime.handler.platform;
		const peer = handler.peers[0];
		const statuses = [];
		const send = peer.send;
		let release;
		const first = new Promise((resolve) => { release = resolve; });
		let deciding = true;
		platform.authorizeDelivery((recipient) => {
			if (recipient !== peer || !deciding) return true;
			deciding = false;
			return first;
		});
		await settle();
		const before = handler.drains.length;
		const delivered = receive(clients[0], 4, (text) => text.includes('"event":"queued"'));
		peer.send = function (...args) {
			const result = send.apply(this, args);
			statuses.push(result);
			return result;
		};
		try {
			for (let i = 0; i < 4; i++) platform.publish('board', 'queued', { i });
			expect(deciding).toBe(false);
			expect(statuses).toEqual([]);
			release(true);
			await delivered;
			await settle();
			expect(statuses).toEqual([SUCCESS, SUCCESS, SUCCESS, SUCCESS]);
			expect(peer.getBufferedAmount()).toBe(0);
			expect(handler.drains.slice(before)).toEqual([]);
		} finally {
			release(true);
			peer.send = send;
		}
	});
});
