import { once } from 'node:events';
import net from 'node:net';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { setOperationalEventSink } from '../src/runtime/diagnostic.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

describe('declared SSR body length', () => {
	let payload, runtime, dispose;
	const reports = [];
	beforeAll(async () => {
		payload = buildRuntime({
			manifestSource: `import { Server } from './index.js';
				export const server = new Server(), base = '', appPath = '_app', prerendered = new Set();
				export const routePatterns = [['/long/[id]', /^\\/long\\//]];`,
			serverSource: `export class Server {
				async init() {}
				respond(request) {
					const [kind] = new URL(request.url).pathname.slice(1).split('/');
					const headers = { 'content-length': kind === 'long' ? '4' : kind === 'short' ? '8' : '6' };
					return new Response(new ReadableStream({
						start(c) {
							c.enqueue(Uint8Array.of(65, 66, 67));
							setTimeout(() => { c.enqueue(Uint8Array.of(68, 69, 70)); c.close(); }, 20);
						}
					}), { headers });
				}
			}`
		});
		runtime = await bootRuntime(payload);
		dispose = setOperationalEventSink(record => {
			if (record.event === 'runtime.ssr.length-mismatch') reports.push(record.attributes);
		});
	});
	afterAll(async () => { dispose?.(); await runtime?.close(); payload?.cleanup(); });

	async function read(path, requestId) {
		const socket = net.connect(runtime.port, '127.0.0.1');
		const chunks = [];
		socket.on('data', chunk => chunks.push(chunk));
		socket.setTimeout(3000, () => socket.destroy(new Error('response did not end')));
		const closed = once(socket, 'close');
		socket.write(`GET ${path} HTTP/1.1\r\nHost: localhost\r\nX-Request-ID: ${requestId}\r\nCookie: session=test\r\nConnection: close\r\n\r\n`);
		await closed;
		const [head, body] = Buffer.concat(chunks).toString().split('\r\n\r\n');
		return { head, body };
	}

	it('frames a matching stream through EOF', async () => {
		const { head, body } = await read('/exact', 'length-exact');
		expect(head).toMatch(/content-length: 6(?:\r\n|$)/i);
		expect(body).toBe('ABCDEF');
		expect(reports).toEqual([]);
	});
	it('reports actual lengths, retains the incomplete prefix and limits reports per route', async () => {
		for (const suffix of ['a', 'b']) {
			const { head, body } = await read('/long/' + suffix, 'length-' + suffix);
			expect(head).toMatch(/content-length: 4(?:\r\n|$)/i);
			expect(body).toBe('ABC');
		}
		expect((await read('/short', 'length-short')).body).toBe('ABCDEF');
		expect(reports).toEqual([
			{ requestId: 'length-a', declaredLength: 4, observedLength: 6, direction: 'long' },
			{ requestId: 'length-short', declaredLength: 8, observedLength: 6, direction: 'short' }
		]);
	});
});
