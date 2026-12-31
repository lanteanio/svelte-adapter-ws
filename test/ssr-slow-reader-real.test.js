// A visitor on a slow line who takes longer than the drain deadline for one
// large piece of an answer, and keeps reading. The deadline is shortened from
// a minute to a second.

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { once } from 'node:events';
import net from 'node:net';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const MB = 1024 * 1024;
const DEADLINE_MS = 1000;
const serverSource = `
	export class Server {
		async init() {}
		async respond(request) {
			const { pathname, searchParams } = new URL(request.url);
			const size = Number(searchParams.get('size'));
			const pieces = [new TextEncoder().encode('first'), new Uint8Array(size - 9).fill(120), new TextEncoder().encode('last')];
			const body = new ReadableStream({
				async pull(out) {
					await new Promise((resolve) => setTimeout(resolve, 20));
					out.enqueue(pieces.shift());
					if (pieces.length === 0) out.close();
				}
			}, { highWaterMark: 0 });
			return new Response(body, pathname === '/length' ? { headers: { 'content-length': String(size) } } : {});
		}
	}
`;

/** Read slowly to the end. The answer and how long it took. */
function readSlowly(port, target, secure) {
	return new Promise((resolve, reject) => {
		const started = performance.now();
		const options = { host: '127.0.0.1', port, rejectUnauthorized: false };
		const socket = secure ? tls.connect(options) : net.connect(options);
		const chunks = [];
		socket.once(secure ? 'secureConnect' : 'connect', () => {
			socket.write(`GET ${target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n`);
		});
		socket.on('data', (chunk) => {
			chunks.push(chunk);
			socket.pause();
			setTimeout(() => socket.resume(), 5);
		});
		socket.on('error', reject);
		socket.on('close', () => {
			const answer = Buffer.concat(chunks);
			const end = answer.indexOf('\r\n\r\n') + 4;
			resolve({ head: answer.toString('latin1', 0, end), body: answer.subarray(end), ms: performance.now() - started });
		});
	});
}

describe.each([['http', false, 32 * MB], ['https', true, 8 * MB]])('a slow visitor over %s', (_name, secure, size) => {
	const prefix = 'SLOW_READER_';
	let payload, runtime, resetRuntimeEnv;

	beforeAll(async () => {
		if (secure) {
			const certs = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
			process.env[prefix + 'SSL_CERT'] = path.join(certs, 'localhost.crt');
			process.env[prefix + 'SSL_KEY'] = path.join(certs, 'localhost.key');
			process.env[prefix + 'SSL_WATCH'] = '0';
		}
		payload = buildRuntime({ serverSource, replace: { ENV_PREFIX: JSON.stringify(prefix) } });
		runtime = await bootRuntime(payload);
		const env = await import(pathToFileURL(path.join(payload.dir, 'runtime.js')).href);
		resetRuntimeEnv = env.resetRuntimeEnv;
		env.setRuntimeEnv({ timers: { set: (fn, ms, ...args) => setTimeout(fn, ms === 60_000 ? DEADLINE_MS : ms, ...args) } });
		// Node before 24.22 counts only the cork of the response itself here, not
		// the one of its socket. Every version of the test does as well.
		runtime.handler.server.prependListener('request', (_req, res) => {
			Object.defineProperty(res, 'writableCorked', { configurable: true, value: 0 });
		});
	});
	afterAll(async () => {
		resetRuntimeEnv?.();
		await runtime?.close();
		payload?.cleanup();
		for (const key of ['SSL_CERT', 'SSL_KEY', 'SSL_WATCH']) delete process.env[prefix + key];
	});

	// Elsewhere the loopback takes the whole body at once.
	it.runIf(process.platform === 'linux').each(['/length', '/chunked'])('gets a large piece in the middle of an answer and what follows it (%s)', async (pathname) => {
		const { head, body, ms } = await readSlowly(runtime.port, `${pathname}?size=${size}`, secure);
		expect(head).toMatch(/^HTTP\/1\.1 200/);
		if (pathname === '/length') {
			expect(head).toMatch(new RegExp('\\r\\ncontent-length: ' + size + '\\r\\n', 'i'));
			expect(body.length).toBe(size);
			expect(body.subarray(-4).toString('latin1')).toBe('last');
		} else {
			expect(head).toMatch(/\r\ntransfer-encoding: chunked\r\n/i);
			expect(body.length).toBeGreaterThan(size);
			expect(body.subarray(-14).toString('latin1')).toBe('4\r\nlast\r\n0\r\n\r\n');
		}
		expect(ms, 'longer than the deadline').toBeGreaterThan(2 * DEADLINE_MS);
	}, 60_000);

	it.runIf(process.platform === 'linux')('loses the connection after reading nothing for the whole deadline', async () => {
		const options = { host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false };
		const socket = secure ? tls.connect(options) : net.connect(options);
		const connections = () => new Promise((resolve) => runtime.handler.server.getConnections((_error, count) => resolve(count)));
		try {
			await once(socket, secure ? 'secureConnect' : 'connect');
			socket.on('error', () => {});
			socket.write(`GET /length?size=${32 * MB} HTTP/1.1\r\nHost: localhost\r\n\r\n`);
			await once(socket, 'readable');
			expect(await connections()).toBe(1);
			await expect.poll(connections, { timeout: 5 * DEADLINE_MS }).toBe(0);
		} finally { socket.destroy(); }
	}, 60_000);
});
