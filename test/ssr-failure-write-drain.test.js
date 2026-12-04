import { once } from 'node:events';
import { connect } from 'node:net';
import { expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

it('drains queued transport writes when a later SSR source error cuts the body', async () => {
	const payload = buildRuntime({
		serverSource: `
			export class Server {
				async init() {}
				async respond(request) {
					if (new URL(request.url).pathname !== '/late-failure') return new Response('ready');
					const encoder = new TextEncoder();
					let chunk = 0;
					return new Response(new ReadableStream({
						async pull(controller) {
							await new Promise((resolve) => setImmediate(resolve));
							if (chunk === 0) controller.enqueue(encoder.encode('first|'));
							else if (chunk === 1) controller.enqueue(encoder.encode('second|'));
							else controller.error(new Error('response source stopped'));
							chunk++;
						}
					}));
				}
			}
		`
	});
	const releaseWrites = Promise.withResolvers();
	let runtime;
	let client;
	let transport;
	let heldWrites = 0;
	try {
		runtime = await bootRuntime(payload);
		runtime.handler.server.prependOnceListener('connection', (socket) => {
			transport = socket;
			// Hold the native writer with the actual response bytes still in the
			// socket queue. The client can read as soon as the writer is released.
			for (const name of ['_write', '_writev']) {
				const write = socket[name];
				socket[name] = function (...args) {
					heldWrites++;
					void releaseWrites.promise.then(() => write.apply(this, args));
				};
			}
		});
		client = connect(runtime.port, '127.0.0.1');
		const chunks = [];
		client.on('data', (data) => chunks.push(data));
		const closed = once(client, 'close');
		await once(client, 'connect');
		client.write('GET /late-failure HTTP/1.1\r\nHost: localhost\r\n\r\n');
		await expect.poll(() => transport?.writableEnded || transport?.destroyed).toBe(true);
		expect(heldWrites).toBeGreaterThan(0);
		expect(transport.writableLength).toBeGreaterThan(0);
		expect(transport.destroyed).toBe(false);
		releaseWrites.resolve();
		await closed;
		const response = Buffer.concat(chunks).toString();
		const headersEnd = response.indexOf('\r\n\r\n');
		expect(headersEnd).toBeGreaterThan(0);
		expect(response.slice(0, headersEnd)).toMatch(/^HTTP\/1\.1 200/);
		expect(response.slice(headersEnd + 4)).toBe('6\r\nfirst|\r\n7\r\nsecond|\r\n');
	} finally {
		releaseWrites.resolve();
		client?.destroy();
		try { await runtime?.close(); }
		finally { await payload.cleanup(); }
	}
}, 15000);
