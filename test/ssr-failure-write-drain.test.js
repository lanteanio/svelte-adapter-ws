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
			const path = new URL(request.url).pathname;
			if (path !== '/late-failure' && path !== '/declared') return new Response('ready');
			const declared = path === '/declared';
			const encoder = new TextEncoder();
			let chunk = 0;
			return new Response(new ReadableStream({
				async pull(controller) {
					await new Promise((resolve) => setImmediate(resolve));
					if (chunk === 0) controller.enqueue(encoder.encode('first|'));
					else if (chunk === 1) controller.enqueue(encoder.encode('second|'));
					else if (declared) {
						controller.enqueue(new Uint8Array(1024 * 1024));
						controller.close();
					} else if (chunk === 2) controller.enqueue(encoder.encode('third|'));
					else controller.error(new Error('response source stopped'));
					chunk++;
				}
			}), declared ? { headers: { 'content-length': String(13 + 1024 * 1024) } } : {});
		}
	}
`;

async function withQueuedFailure(verify, path = '/late-failure', nativeQueue) {
	const payload = buildRuntime({ serverSource });
	const releaseWrites = Promise.withResolvers();
	const releaseFirst = Promise.withResolvers();
	const deadlines = [];
	let runtime;
	let client;
	let cleanupRuntime;
	let transport;
	let heldWrites = 0;
	try {
		runtime = await bootRuntime(payload);
		const { getRuntimeEnv, setRuntimeEnv, resetRuntimeEnv } = await import(pathToFileURL(join(payload.dir, 'runtime.js')).href);
		const nativeTimers = getRuntimeEnv().timers;
		setRuntimeEnv({ timers: {
			set(callback, ms, ...args) {
				if (ms !== 30_000) return nativeTimers.set(callback, ms, ...args);
				const timer = { fire: () => callback(...args), unref() { this.unrefed = true; } };
				deadlines.push(timer);
				return timer;
			},
			clear(timer) {
				if (deadlines.includes(timer)) timer.cleared = true;
				else nativeTimers.clear(timer);
			}
		} });
		cleanupRuntime = resetRuntimeEnv;
		runtime.handler.server.prependOnceListener('connection', (socket) => {
			transport = socket;
			if (nativeQueue) {
				Object.defineProperty(socket._handle, 'writeQueueSize', { get: nativeQueue, configurable: true });
			}
			// Hold the native writer with the actual response bytes still in the
			// socket queue. The client can read as soon as the writer is released.
			for (const name of ['_write', '_writev']) {
				const write = socket[name];
				socket[name] = function (...args) {
					heldWrites++;
					const gate = heldWrites === 1 ? Promise.race([releaseWrites.promise, releaseFirst.promise]) : releaseWrites.promise;
					void gate.then(() => write.apply(this, args));
				};
			}
		});
		client = connect(runtime.port, '127.0.0.1');
		const chunks = [];
		client.on('data', (data) => chunks.push(data));
		const closed = once(client, 'close');
		await once(client, 'connect');
		client.write('GET ' + path + ' HTTP/1.1\r\nHost: localhost\r\n\r\n');
		await expect.poll(() => deadlines.length).toBe(1);
		expect(transport.writableEnded).toBe(path === '/late-failure');
		expect(heldWrites).toBeGreaterThan(0);
		expect(transport.writableLength).toBeGreaterThan(0);
		expect(transport.destroyed).toBe(false);
		await verify({ chunks, closed, releaseWrites, releaseFirst, transport, deadlines });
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
		expect(partialBody.join('')).toBe('first|second|third|');
	});
}, 15000);

it.each(['/late-failure', '/declared'])('destroys a stalled transport after one drain deadline on %s', async path => {
	await withQueuedFailure(async ({ closed, transport, deadlines }) => {
		if (path === '/late-failure') expect(deadlines[0].unrefed).toBe(true);
		deadlines[0].fire();
		await expect.poll(() => transport.destroyed).toBe(true);
		await closed;
		expect(deadlines).toHaveLength(1);
		await expect.poll(() => deadlines[0].cleared).toBe(true);
	}, path);
}, 15000);

it.each(['/late-failure', '/declared'])('renews the drain deadline only while queued bytes leave the socket on %s', async path => {
	await withQueuedFailure(async ({ closed, transport, releaseFirst, deadlines }) => {
		// Complete one real write. The next one must remain queued so neither
		// a drain event nor a clean close can account for the renewed timer.
		const pending = transport.writableLength;
		releaseFirst.resolve();
		await expect.poll(() => transport.writableLength).toBeLessThan(pending);
		expect(transport.writableLength).toBeGreaterThan(0);
		expect(deadlines[0].cleared).toBeUndefined();
		deadlines[0].fire();
		expect(transport.destroyed).toBe(false);
		expect(deadlines).toHaveLength(2);
		deadlines[1].fire();
		await expect.poll(() => transport.destroyed).toBe(true);
		await closed;
		expect(deadlines).toHaveLength(2);
		await expect.poll(() => deadlines[1].cleared).toBe(true);
	}, path);
}, 15000);

it('counts progress inside a single native write before its callback runs', async () => {
	let queued = 65536;
	await withQueuedFailure(async ({ closed, transport, deadlines }) => {
		const pending = transport.writableLength;
		queued -= 4096;
		deadlines[0].fire();
		expect(transport.writableLength).toBe(pending);
		expect(deadlines).toHaveLength(2);
		deadlines[1].fire();
		await expect.poll(() => transport.destroyed).toBe(true);
		await closed;
		expect(deadlines).toHaveLength(2);
	}, '/declared', () => queued);
}, 15000);
