// The ws transport already puts close frames after its queued data. Prove the
// portable close and deadline behavior with real slow readers on both server
// surfaces. The uWS pending-close registry and native return codes are separate.
import { once } from 'node:events';
import { connect } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import WebSocket from 'ws';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import * as handler from './fixture/src/hooks.ws.close-backpressure.js';
import { connectRealClient, startRealRuntime } from './helpers/real-runtime.js';

const closeDrainTimeoutMs = 400;
const maxBackpressure = 65_536;

function pauseRawPeerAfterUpgrade(url) {
	const address = new URL(url);
	const socket = connect(Number(address.port), address.hostname);
	const closed = new Promise((resolve) => socket.once('close', resolve));
	let headers = '';
	const upgraded = new Promise((resolve, reject) => {
		const readHeaders = (chunk) => {
			headers += chunk.toString('latin1');
			const end = headers.indexOf('\r\n\r\n');
			if (end < 0) return;
			socket.pause();
			socket.off('data', readHeaders);
			socket.on('data', () => {});
			resolve(headers.slice(0, end));
		};
		socket.on('data', readHeaders);
		socket.on('error', reject);
		socket.once('close', () => reject(new Error('peer closed before upgrade')));
		socket.on('connect', () => socket.write([
			`GET ${address.pathname}${address.search} HTTP/1.1`,
			`Host: ${address.host}`,
			'Connection: Upgrade',
			'Upgrade: websocket',
			'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
			'Sec-WebSocket-Version: 13',
			'',
			''
		].join('\r\n')));
	});
	return { socket, closed, upgraded };
}

const surfaces = [
	['production', async () => {
		const server = await startRealRuntime({ variant: 'closebackpressure' });
		return { url: server.wsUrl, stop: () => server.stop() };
	}],
	['createTestServer', async () => {
		const server = await createTestServer({ maxBackpressure, closeDrainTimeoutMs, handler });
		return { url: server.wsUrl, stop: () => server.close() };
	}]
];

for (const [surface, open] of surfaces) {
	describe('real backpressure close on ' + surface, () => {
		let server;
		let observer;
		let nonce = 0;
		beforeAll(async () => {
			server = await open();
			observer = await connectRealClient(server.url);
		}, 120_000);
		afterAll(async () => {
			observer?.close();
			await server?.stop();
		});

		async function ask(event, payload) {
			const id = ++nonce;
			observer.send({ ...payload, nonce: id });
			const response = await observer.waitFor((frame) => frame?.topic === 'bp-observer' && frame.event === event && frame.data?.nonce === id, 3000);
			expect(response, 'observer received ' + event).not.toBeNull();
			return response.parsed.data;
		}

		async function beginClose(id, code, reason) {
			const closing = await ask('closing', { type: 'close-under-pressure', id, code, reason });
			expect(closing.queued).toBeGreaterThanOrEqual(maxBackpressure);
			expect(closing.shed).toBe(2);
			return closing.accepted;
		}

		it.each([
			[4429, 'control frame budget exhausted'],
			[4403, 'session_revoked'],
			[1013, 'try again later']
		])('delivers code %s and its reason after queued writes drain', async (code, reason) => {
			const id = 'slow-' + code;
			const client = new WebSocket(server.url + '?backpressure=' + id, { perMessageDeflate: false });
			let received = 0;
			client.on('message', (_data, binary) => { if (binary) received++; });
			try {
				await once(client, 'open');
				const closed = once(client, 'close');
				client.pause();
				const accepted = await beginClose(id, code, reason);
				expect(received).toBe(0);
				client.resume();
				const [reported, text] = await closed;
				expect({ code: reported, reason: text.toString('utf8') }).toEqual({ code, reason });
				expect(received).toBe(accepted);
			} finally {
				client.terminate();
			}
		});

		it('terminates a stalled transport after the deadline and releases its connection', async () => {
			const id = 'stalled';
			const { socket, closed, upgraded } = pauseRawPeerAfterUpgrade(server.url + '?backpressure=' + id);
			try {
				expect(await upgraded).toMatch(/^HTTP\/1\.1 101 /);
				await beginClose(id, 4429, 'stalled');
				await delay(closeDrainTimeoutMs + 50);
				// The raw peer stays silent even after reading again, so it cannot
				// finish the handshake on behalf of a missing deadline.
				socket.resume();
				expect(await Promise.race([closed.then(() => true), delay(1000, false, { ref: false })])).toBe(true);
				const status = await ask('status', { type: 'status', id });
				expect(status).toMatchObject({ active: false, connections: 1, closed: { code: 4429, reason: 'stalled' } });
			} finally {
				socket.destroy();
			}
		});
	});
}
