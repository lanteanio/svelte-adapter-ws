import net from 'node:net';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

// The ten seconds a body gets for each 160 KiB last DEADLINE ms here. FAST
// sends three times that, and more in all than one deadline allows.
const DEADLINE = 2000;
const TICK = 100;
const FAST = Math.ceil(160 * 1024 / DEADLINE * 3 * TICK);
const SUSTAIN = DEADLINE * 3;
const certs = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
const prefix = 'BODY_UNREAD_TEST_';

describe.each([false, true])('request bodies that nobody reads, TLS=%s', (secure) => {
	let payload, runtime, runtimeModule;
	beforeAll(async () => {
		process.env[prefix + 'ORIGIN'] = 'https://example.com';
		process.env[prefix + 'CANONICAL_HOST_ALIASES'] = 'www.example.com';
		if (secure) {
			process.env[prefix + 'SSL_CERT'] = path.join(certs, 'localhost.crt');
			process.env[prefix + 'SSL_KEY'] = path.join(certs, 'localhost.key');
			process.env[prefix + 'SSL_WATCH'] = '0';
		}
		payload = buildRuntime({
			replace: { ENV_PREFIX: JSON.stringify(prefix), WS_ENABLED: 'true', WS_OPTIONS: '{}' },
			wsHandlerSource: 'export async function authenticate() {}',
			files: { 'client/asset.txt': 'asset' },
			serverSource: 'export class Server { async init() {} async respond() { return new Response("ok"); } }'
		});
		runtimeModule = await import(pathToFileURL(path.join(payload.dir, 'runtime.js')).href);
		runtimeModule.setRuntimeEnv({
			timers: {
				set: (callback, ms, ...args) => setTimeout(callback, ms === 10_000 ? DEADLINE : ms, ...args),
				clear: (handle) => clearTimeout(handle)
			}
		}, { force: true });
		runtime = await bootRuntime(payload);
	}, 60_000);
	afterAll(async () => {
		await runtime?.close();
		runtimeModule?.resetRuntimeEnv();
		payload?.cleanup();
		for (const name of Object.keys(process.env)) if (name.startsWith(prefix)) delete process.env[name];
	});

	/**
	 * Send the head, then `size` bytes per TICK for `duration` ms, then end the
	 * body and ask for /healthz on the same connection.
	 */
	const send = (head, { chunked, size, duration = Infinity }) => new Promise((resolve, reject) => {
		const socket = secure
			? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false })
			: net.connect(runtime.port, '127.0.0.1');
		let raw = '', interval, started = 0;
		const limit = setTimeout(() => { socket.destroy(); reject(new Error('still open: ' + raw)); }, SUSTAIN * 2);
		socket.on('error', () => {});
		socket.on('data', (bytes) => { raw += bytes.toString('latin1'); });
		socket.on('close', () => {
			clearInterval(interval);
			clearTimeout(limit);
			resolve({ statuses: (raw.match(/HTTP\/1\.1 \d{3}/g) ?? []).map((line) => Number(line.slice(9))), elapsed: Date.now() - started });
		});
		socket.once(secure ? 'secureConnect' : 'connect', () => {
			started = Date.now();
			const ticks = duration === Infinity ? Infinity : duration / TICK;
			const framing = chunked ? 'Transfer-Encoding: chunked' : 'Content-Length: ' + (ticks === Infinity ? 100_000 : ticks * size);
			socket.write(head + '\r\n' + framing + '\r\n\r\n');
			let sent = 0;
			interval = setInterval(() => {
				if (sent++ === ticks) {
					clearInterval(interval);
					socket.write((chunked ? '0\r\n\r\n' : '') + 'GET /healthz HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n');
					return;
				}
				const bytes = 'x'.repeat(size);
				socket.write(chunked ? size.toString(16) + '\r\n' + bytes + '\r\n' : bytes);
			}, TICK);
		});
	});

	const cases = [
		['a page', 'GET / HTTP/1.1\r\nHost: example.com', 200],
		['the head of a page', 'HEAD / HTTP/1.1\r\nHost: example.com', 200],
		['a static file', 'GET /asset.txt HTTP/1.1\r\nHost: example.com', 200],
		['the health check', 'GET /healthz HTTP/1.1\r\nHost: example.com', 200],
		['the redirect to the canonical host', 'POST / HTTP/1.1\r\nHost: www.example.com', 308],
		['a refusal at the auth endpoint', 'POST /__ws/auth HTTP/1.1\r\nHost: example.com\r\nOrigin: https://other.example', 403]
	];

	it('has no limit for a whole request and keeps the one for its head', () => {
		expect(runtime.handler.server.requestTimeout).toBe(0);
		expect(runtime.handler.server.headersTimeout).toBe(60_000);
	});

	it.concurrent.each(cases)('closes the connection of a body that trickles in behind %s', async (_, head, status) => {
		for (const result of await Promise.all([send(head, { size: 1 }), send(head, { size: 1, chunked: true })])) {
			expect(result.statuses).toEqual([status]);
			expect(result.elapsed).toBeGreaterThanOrEqual(DEADLINE * 0.9);
			expect(result.elapsed).toBeLessThan(DEADLINE * 2);
		}
	}, 30_000);

	it.concurrent.each(cases)('keeps the connection of a body that comes in steadily behind %s', async (_, head, status) => {
		for (const result of await Promise.all([send(head, { size: FAST, duration: SUSTAIN }), send(head, { size: FAST, duration: SUSTAIN, chunked: true })])) {
			expect(result.statuses).toEqual([status, 200]);
			expect(result.elapsed).toBeGreaterThanOrEqual(SUSTAIN);
		}
	}, 30_000);
});
