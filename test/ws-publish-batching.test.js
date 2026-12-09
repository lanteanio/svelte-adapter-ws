import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import WebSocket from 'ws';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

let payload, runtime;
let peers;
const clients = [];
const codec = { capability: 'sample:1', schemaVersion: 1, encode: () => null };
const opts = { seq: false, relay: false };

beforeAll(async () => {
	payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource: `
			export const peers = [];
			export function open(ws) { peers.push(ws); }
			export function subscribe() { return true; }
		`
	});
	runtime = await bootRuntime(payload);
	({ peers } = await import(pathToFileURL(join(payload.dir, 'server/ws-handler.js')).href));
	for (let i = 0; i < 2; i++) {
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
}, 60000);

afterAll(async () => {
	for (const client of clients) client.terminate();
	await runtime?.close();
	payload?.cleanup();
});

it('shares frames across peers and flushes published updates before a direct reply and close', async () => {
	const received = clients.map(() => []);
	const closed = clients.map((client, i) => {
		client.on('message', (raw) => received[i].push(JSON.parse(raw).data));
		return once(client, 'close');
	});
	const vectors = peers.map((peer) => {
		const socket = peer._raw._socket;
		const writev = socket._writev;
		const batches = [];
		socket._writev = function(entries, cb) {
			batches.push(entries.map(entry => entry.chunk));
			return writev.call(this, entries, cb);
		};
		return batches;
	});

	const platform = runtime.handler.platform;
	expect(platform.publishWire('board', 'update', 'one', codec, opts)).toBe(true);
	expect(platform.publishWire('board', 'update', 'two', codec, opts)).toBe(true);
	for (const peer of peers) {
		expect(peer.getBufferedAmount()).toBeGreaterThan(0);
		expect(peer.getBufferedAmount()).toBe(peer._raw.bufferedAmount);
		expect(platform.sendWire(peer, 'board', 'ack', 'three', codec, opts)).not.toBe(2);
	}
	expect(platform.publishWire('board', 'update', 'four', codec, opts)).toBe(true);
	for (const peer of peers) {
		expect(peer.getBufferedAmount()).toBeGreaterThan(0);
		peer.end(1000, 'finished');
	}
	for (const [code] of await Promise.all(closed)) expect(code).toBe(1000);
	expect(received).toEqual([['one', 'two', 'three', 'four'], ['one', 'two', 'three', 'four']]);
	for (const batches of vectors) {
		expect(batches[0].length).toBeGreaterThanOrEqual(3);
	}
	expect(vectors[0][0][0]).toBe(vectors[1][0][0]);
	expect(vectors[0][0][1]).toBe(vectors[1][0][1]);
});
