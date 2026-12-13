// The native tier runs the close hook in the turn a peer's close frame
// arrives, so a client that has seen its own socket close finds the server
// already cleaned up. The `close` event of `ws` waits for the TCP end. This
// client keeps its TCP side open after the closing handshake, which leaves
// the close frame as the only thing that can have triggered the hook.

import { once } from 'node:events';
import { connect } from 'node:net';
import { afterEach, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const cleanups = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

const closes = [];
globalThis.__peerCloses = closes;

async function production() {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: `export function close(ws, { code, message, subscriptions }) {
			globalThis.__peerCloses.push({ code, reason: Buffer.from(message).toString(), topics: [...subscriptions] });
		}`
	});
	cleanups.push(() => payload.cleanup());
	const runtime = await bootRuntime(payload);
	cleanups.push(() => runtime.close());
	return { port: runtime.port, platform: runtime.handler.platform };
}

async function harness() {
	const server = await createTestServer({ handler: {
		close(ws, { code, message, subscriptions }) {
			closes.push({ code, reason: Buffer.from(message).toString(), topics: [...subscriptions] });
		}
	} });
	cleanups.push(() => server.close());
	return { port: Number(new URL(server.wsUrl).port), platform: server.platform };
}

function clientFrame(opcode, payload) {
	const mask = Buffer.from([1, 2, 3, 4]);
	const body = Buffer.from(payload);
	for (let i = 0; i < body.length; i++) body[i] ^= mask[i % 4];
	return Buffer.concat([Buffer.from([0x80 | opcode, 0x80 | body.length]), mask, body]);
}

it.each([
	['the built runtime', production],
	['createTestServer', harness]
])('runs the close hook before the peer can see the close on %s', async (_name, open) => {
	closes.length = 0;
	const { port, platform } = await open();
	const socket = connect({ port, host: '127.0.0.1', allowHalfOpen: true });
	cleanups.push(() => socket.destroy());
	let received = Buffer.alloc(0);
	socket.on('data', chunk => { received = Buffer.concat([received, chunk]); });
	await once(socket, 'connect');
	socket.write([
		'GET /ws HTTP/1.1', 'Host: 127.0.0.1:' + port, 'Connection: Upgrade', 'Upgrade: websocket',
		'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==', 'Sec-WebSocket-Version: 13', '', ''
	].join('\r\n'));
	socket.write(clientFrame(1, JSON.stringify({ type: 'subscribe', topic: 'room', ref: 1 })));
	await expect.poll(() => platform.subscribers('room')).toBe(1);

	const reason = Buffer.from('done');
	const closeFrame = Buffer.concat([Buffer.from([0x0f, 0xa0]), reason]);
	const ended = once(socket, 'end');
	socket.write(clientFrame(8, closeFrame));
	const echo = Buffer.concat([Buffer.from([0x88, closeFrame.length]), closeFrame]);
	await ended;
	expect(received.subarray(-echo.length)).toEqual(echo);
	expect(closes).toEqual([{ code: 4000, reason: 'done', topics: ['room'] }]);
	expect(platform.connections).toBe(0);
	expect(platform.subscribers('room')).toBe(0);

	socket.end();
	await once(socket, 'close');
	expect(closes).toHaveLength(1);
});
