// The answers to a burst of messages leave in a few writes, also when the hook is
// async and each message waits for the one before it. One write for each answer costs
// more than the rest of the message.
import { once } from 'node:events';
import net from 'node:net';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const frame = (text) => Buffer.concat([Buffer.from([0x81, 0x80 | text.length, 0, 0, 0, 0]), Buffer.from(text)]);
const UPGRADE = 'GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n';
let payload, runtime;
beforeAll(async () => {
	payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: `export async function message(ws, { data }) { const text = Buffer.from(data).toString(); if (text[0] === 'a') await null; ws.send('<' + text + '>'); }`
	});
	runtime = await bootRuntime(payload);
}, 60000);
afterAll(async () => { await runtime?.close(); payload?.cleanup(); });

it.each([['async', 'a'], ['with nothing to wait for', 'e']])('a burst of 40 messages (%s)', async (_name, kind) => {
	const client = net.connect(runtime.port, '127.0.0.1');
	let got = '';
	client.on('data', (data) => { got += data.toString('latin1'); });
	client.write(UPGRADE);
	await expect.poll(() => got).toContain('welcome');
	const write = vi.spyOn(net.Socket.prototype, '_writeGeneric');
	try {
		client.write(Buffer.concat(Array.from({ length: 40 }, (_, i) => frame(kind + i))));
		await expect.poll(() => got).toContain('<' + kind + '39>');
		expect([...got.matchAll(/<[ae](\d+)>/g)].map((match) => +match[1])).toEqual(Array.from({ length: 40 }, (_, i) => i));
		expect(write.mock.contexts.filter((socket) => socket.localPort === runtime.port).length).toBeLessThanOrEqual(3);
	} finally {
		write.mockRestore();
		client.destroy();
		await once(client, 'close');
	}
});
