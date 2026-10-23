// Reads reach node's HTTP data handler without the readable-stream path while
// node's handler is the only reader, over TCP and TLS on the production
// runtime, and fall back to ordinary 'data' delivery as soon as another
// reader is attached.
import net from 'node:net';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const certs = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
const request = (target) => `GET ${target} HTTP/1.1\r\nHost: localhost\r\n\r\n`;

/** Send each request after the previous answer, on one keep-alive connection. */
function sequential(port, secure, targets, beforeNext = () => {}) {
	return new Promise((resolve, reject) => {
		const socket = secure ? tls.connect({ host: '127.0.0.1', port, rejectUnauthorized: false }) : net.connect(port, '127.0.0.1');
		const bodies = [];
		let pending = '';
		const deadline = setTimeout(() => { socket.destroy(); reject(new Error('incomplete exchange: ' + bodies.length)); }, 5000);
		socket.once(secure ? 'secureConnect' : 'connect', () => socket.write(request(targets[0])));
		socket.on('error', reject);
		socket.on('data', (chunk) => {
			pending += chunk.toString('latin1');
			for (;;) {
				const end = pending.indexOf('\r\n\r\n');
				if (end < 0) return;
				const head = pending.slice(0, end).split('\r\n');
				const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
				if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
				bodies.push(head[0] + ' ' + pending.slice(end + 4, end + 4 + length));
				pending = pending.slice(end + 4 + length);
				if (bodies.length === targets.length) { clearTimeout(deadline); socket.destroy(); resolve(bodies); return; }
				beforeNext(bodies.length);
				socket.write(request(targets[bodies.length]));
			}
		});
	});
}

describe.each(['tcp', 'tls'])('HTTP read path over %s', (transport) => {
	const secure = transport === 'tls';
	const prefix = `READ_PATH_${transport.toUpperCase()}_`;
	let payload, runtime;
	/** @type {Array<(socket: any) => void>} */
	const onSocket = [];
	beforeAll(async () => {
		if (secure) Object.assign(process.env, {
			[prefix + 'SSL_CERT']: path.join(certs, 'localhost.crt'),
			[prefix + 'SSL_KEY']: path.join(certs, 'localhost.key'),
			[prefix + 'SSL_WATCH']: '0'
		});
		payload = buildRuntime({
			replace: { ENV_PREFIX: JSON.stringify(prefix) },
			serverSource: 'export class Server { async init() {} async respond(request) { return new Response(new URL(request.url).pathname); } }'
		});
		runtime = await bootRuntime(payload);
		runtime.handler.server.on(secure ? 'secureConnection' : 'connection', (socket) => { for (const hook of onSocket.splice(0)) hook(socket); });
	}, 60000);
	afterAll(async () => {
		await runtime?.close();
		payload?.cleanup();
		for (const name of ['SSL_CERT', 'SSL_KEY', 'SSL_WATCH']) delete process.env[prefix + name];
	});

	it('answers keep-alive requests without pushing reads through the readable stream', async () => {
		let pushed = 0;
		onSocket.push((socket) => {
			const push = socket.push;
			socket.push = function (chunk) { if (chunk !== null) pushed++; return push.call(this, chunk); };
		});
		const targets = Array.from({ length: 12 }, (_, i) => '/r' + i);
		expect(await sequential(runtime.port, secure, targets)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(pushed).toBe(0);
	});

	it('delivers later reads to an added reader and still answers them', async () => {
		const seen = [];
		let server;
		onSocket.push((socket) => { server = socket; });
		const targets = ['/first', '/second', '/third'];
		// The first answer has arrived on the direct path before the reader is added.
		// Chunks are kept as delivered and decoded only at the end, so a chunk
		// that shares memory with a later read shows the later bytes.
		const attach = (next) => { if (next === 1) server.on('data', (chunk) => seen.push(chunk)); };
		expect(await sequential(runtime.port, secure, targets, attach)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(Buffer.concat(seen).toString('latin1')).toBe(request('/second') + request('/third'));
	});

	it('delivers later reads to a readable consumer and still answers them', async () => {
		const seen = [];
		let server;
		onSocket.push((socket) => { server = socket; });
		const targets = ['/first', '/second', '/third'];
		const attach = (next) => {
			if (next === 1) server.on('readable', () => { let chunk; while ((chunk = server.read()) !== null) seen.push(chunk); });
		};
		expect(await sequential(runtime.port, secure, targets, attach)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(Buffer.concat(seen).toString('latin1')).toBe(request('/second') + request('/third'));
	});

	it('answers nothing on a paused socket until it resumes', async () => {
		let server;
		let resumedAt = 0;
		let secondAt = 0;
		onSocket.push((socket) => { server = socket; });
		const targets = ['/one', '/two', '/three'];
		const step = (next) => {
			if (next === 1) {
				server.pause();
				setTimeout(() => { resumedAt = performance.now(); server.resume(); }, 150);
			} else if (next === 2) secondAt = performance.now();
		};
		expect(await sequential(runtime.port, secure, targets, step)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(resumedAt).toBeGreaterThan(0);
		expect(secondAt).toBeGreaterThanOrEqual(resumedAt);
	});

	it('keeps concurrent connections apart', async () => {
		const runs = Array.from({ length: 8 }, (_, c) => Array.from({ length: 10 }, (_, i) => `/c${c}-${'x'.repeat(c * 50)}-${i}`));
		const results = await Promise.all(runs.map((targets) => sequential(runtime.port, secure, targets)));
		results.forEach((bodies, c) => expect(bodies).toEqual(runs[c].map((target) => 'HTTP/1.1 200 OK ' + target)));
	});
});
