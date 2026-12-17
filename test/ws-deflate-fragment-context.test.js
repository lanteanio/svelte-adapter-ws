// A compressed message that arrives in several frames is inflated on the
// shared pool once its last frame is in. The result must reach the message
// handler in the async context that delivered that last frame, as a single
// frame message does.

import { describe, it, expect, afterEach } from 'vitest';
import { AsyncLocalStorage } from 'node:async_hooks';
import WebSocket, { WebSocketServer } from 'ws';
import { releaseIdleCompression } from '../src/runtime/handler/ws-deflate.js';
import { freePort } from './helpers/real-runtime.js';

const cleanups = [];
afterEach(async () => {
	while (cleanups.length) await cleanups.pop()();
});

describe('pooled inflate of a fragmented message', () => {
	it('delivers the inflated message in the context of its last frame', async () => {
		const als = new AsyncLocalStorage();
		const port = await freePort();
		const wss = new WebSocketServer({
			port,
			perMessageDeflate: { serverNoContextTakeover: true, clientNoContextTakeover: true, threshold: 1024 }
		});
		cleanups.push(() => new Promise((r) => wss.close(r)));

		const seen = { fragments: 0, store: undefined, length: 0 };
		const received = new Promise((resolve) => {
			wss.on('connection', (socket) => {
				releaseIdleCompression(socket);
				const ext = socket._extensions['permessage-deflate'];
				const decompress = ext.decompress;
				ext.decompress = (data, fin, done) => {
					if (!fin) seen.fragments++;
					als.run({ frame: fin ? 'last' : 'earlier' }, () => {
						decompress.call(ext, data, fin, (err, out) => {
							if (fin) seen.store = als.getStore();
							done(err, out);
						});
					});
				};
				socket.on('message', (msg) => {
					seen.length = msg.length;
					resolve();
				});
			});
		});

		const client = new WebSocket(`ws://127.0.0.1:${port}`, { perMessageDeflate: true });
		cleanups.push(() => new Promise((r) => { client.once('close', r); client.terminate(); }));
		await new Promise((r) => client.once('open', r));

		// Over 64 KiB inflated, so the pooled inflater runs instead of the inline one.
		const part = 'fragmented-payload-'.repeat(2000);
		client.send(part, { fin: false, compress: true });
		client.send(part, { fin: false, compress: true });
		client.send(part, { fin: true, compress: true });
		await received;

		expect(seen.fragments).toBe(2);
		expect(seen.length).toBe(part.length * 3);
		expect(seen.store).toEqual({ frame: 'last' });
	});
});
