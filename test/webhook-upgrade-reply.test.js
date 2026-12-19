// A delivery that never settles keeps its place in the caller's concurrency
// limit for good. node closes a protocol upgrade nobody listens for without an
// error or a response event, so only the request's close reports it.

import { createServer } from 'node:net';
import { describe, it, expect } from 'vitest';
import { deliverWebhook } from '../src/plugins/webhooks/server.js';

describe('webhook receiver that answers with a protocol upgrade', () => {
	it('fails the attempt instead of waiting forever', async () => {
		const receiver = createServer((socket) => {
			socket.on('error', () => {});
			socket.once('data', () => socket.write('HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: x\r\n\r\n'));
		});
		await new Promise((resolve) => receiver.listen(0, '127.0.0.1', resolve));
		try {
			const outcome = await Promise.race([
				deliverWebhook({
					url: 'http://127.0.0.1:' + receiver.address().port + '/',
					urlMode: 'off',
					timeoutMs: 300,
					retry: { attempts: 1 }
				}, 't', 'e', {}),
				new Promise((resolve) => setTimeout(resolve, 2000, 'pending'))
			]);
			expect(outcome).toMatchObject({ ok: false, attempts: 1 });
		} finally {
			receiver.close();
		}
	});
});
