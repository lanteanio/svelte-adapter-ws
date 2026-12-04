import { once } from 'node:events';
import { connect } from 'node:net';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const serverSource = `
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
`;

async function withQueuedFailure(verify, configureRuntime) {
	const payload = buildRuntime({ serverSource });
	const releaseWrites = Promise.withResolvers();
	let runtime;
	let client;
	let cleanupRuntime;
	let transport;
	let heldWrites = 0;
	try {
		runtime = await bootRuntime(payload);
		cleanupRuntime = await configureRuntime?.(payload.dir);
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
		await verify({ chunks, closed, releaseWrites, transport });
	} finally {
		cleanupRuntime?.();
		releaseWrites.resolve();
		client?.destroy();
		try { await runtime?.close(); }
		finally { await payload.cleanup(); }
	}
}

it('drains queued transport writes when a later SSR source error cuts the body', async () => {
	await withQueuedFailure(async ({ chunks, closed, releaseWrites }) => {
		releaseWrites.resolve();
		await closed;
		const response = Buffer.concat(chunks).toString();
		const headersEnd = response.indexOf('\r\n\r\n');
		expect(headersEnd).toBeGreaterThan(0);
		expect(response.slice(0, headersEnd)).toMatch(/^HTTP\/1\.1 200/);
		expect(response.slice(0, headersEnd)).toMatch(/\r\ntransfer-encoding: chunked(?:$|\r\n)/i);
		const partialBody = [];
		let offset = headersEnd + 4;
		// Node can coalesce writes into a single chunk. Each chunk must be
		// complete, and a failed stream must end without the zero chunk.
		while (offset < response.length) {
			const sizeEnd = response.indexOf('\r\n', offset);
			expect(sizeEnd, 'chunk size line').toBeGreaterThan(offset);
			const hexSize = response.slice(offset, sizeEnd);
			expect(hexSize).toMatch(/^[0-9a-f]+$/i);
			const size = Number.parseInt(hexSize, 16);
			expect(size, 'only a successful response writes the zero chunk').toBeGreaterThan(0);
			const start = sizeEnd + 2;
			const end = start + size;
			expect(response.slice(end, end + 2), 'complete chunk').toBe('\r\n');
			partialBody.push(response.slice(start, end));
			offset = end + 2;
		}
		expect(partialBody.join('')).toBe('first|second|');
	});
}, 15000);

it('destroys the stalled transport when the post-failure drain deadline expires', async () => {
	const deadlines = [];
	let deadlineUnrefed = false;
	let deadlineCleared = false;
	const handle = { unref() { deadlineUnrefed = true; } };
	await withQueuedFailure(async ({ closed, transport }) => {
		expect(deadlines).toHaveLength(1);
		expect(deadlineUnrefed).toBe(true);
		// Keep the real write stalled when the runtime's 30-second timer fires.
		deadlines[0]();
		await expect.poll(() => transport.destroyed, { timeout: 1000 }).toBe(true);
		await closed;
		await expect.poll(() => deadlineCleared).toBe(true);
	}, async (dir) => {
		const { getRuntimeEnv, setRuntimeEnv, resetRuntimeEnv } = await import(pathToFileURL(join(dir, 'runtime.js')).href);
		const nativeTimers = getRuntimeEnv().timers;
		setRuntimeEnv({ timers: {
			set(callback, ms, ...args) {
				if (ms !== 30_000) return nativeTimers.set(callback, ms, ...args);
				deadlines.push(() => callback(...args));
				return handle;
			},
			clear(timer) {
				if (timer === handle) deadlineCleared = true;
				else nativeTimers.clear(timer);
			}
		} });
		return resetRuntimeEnv;
	});
}, 15000);
