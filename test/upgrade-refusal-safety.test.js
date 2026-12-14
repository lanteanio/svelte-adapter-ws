import net from 'node:net';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { runSim } from '../src/sim.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { rawUpgrade } from './helpers/real-runtime.js';

/**
 * Custom Response-tagged object whose headers iterable yields raw unnormalized
 * entries, exercising readUpgradeRefusal independently of Fetch Headers checks.
 * @param {number} status
 * @param {Array<[string, string]>} entries
 * @param {ReadableStream | null} [body]
 * @param {string[]} [cookies]
 */
function customRefusal(status, entries, body = null, cookies = []) {
	const headerMap = {
		get(name) {
			const lower = name.toLowerCase();
			for (const [k, v] of entries) if (k.toLowerCase() === lower) return v;
			return null;
		},
		getSetCookie() { return cookies; },
		[Symbol.iterator]() { return entries[Symbol.iterator](); }
	};
	return {
		[Symbol.toStringTag]: 'Response',
		status,
		headers: headerMap,
		body
	};
}

describe('upgrade refusal safety across transports', () => {
	/** @type {Awaited<ReturnType<typeof createTestServer>> | null} */
	let server = null;
	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('strips mixed-case owned/hop headers and rejects CRLF or control bytes on custom Response refusals', async () => {
		const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
		let nextRefusal;
		try {
			server = await createTestServer({ handler: { upgrade: () => nextRefusal() } });

			// Mixed-case hop, owned, content-length, and set-cookie entries are normalized and filtered.
			nextRefusal = () => customRefusal(403, [
				['Content-Length', '999'],
				['Connection', 'keep-alive, X-Hop'],
				['X-Hop', 'secret'],
				['Date', 'Mon, 01 Jan 2001 00:00:00 GMT'],
				['Upgrade', 'h2c'],
				['Sec-WebSocket-Accept', 'forged'],
				['Set-Cookie', 'from-iter=1'],
				['X-Safe', 'ok']
			], null, ['from-cookie=2']);
			const clean = await rawUpgrade(server.port);
			expect(clean.status).toBe('403');
			const head = clean.raw.split('\r\n\r\n')[0];
			expect(head).toMatch(/^x-safe: ok$/mi);
			expect(head).not.toContain('999');
			expect(head).not.toContain('X-Hop');
			expect(head).not.toContain('2001');
			expect(head).not.toContain('h2c');
			expect(head).not.toContain('forged');
			expect(head).not.toContain('from-iter=1');
			expect(head.match(/^set-cookie: .*$/gim)).toEqual(['set-cookie: from-cookie=2']);

			// Custom Response lacking getSetCookie preserves validated Set-Cookie entries from iterator.
			nextRefusal = () => ({
				[Symbol.toStringTag]: 'Response',
				status: 401,
				body: null,
				headers: {
					get() { return null; },
					[Symbol.iterator]() { return [['Set-Cookie', 'custom=1'], ['X-Custom', 'ok']][Symbol.iterator](); }
				}
			});
			const noGetSetCookie = await rawUpgrade(server.port);
			expect(noGetSetCookie.status).toBe('401');
			expect(noGetSetCookie.raw.match(/^set-cookie: .*$/gim)).toEqual(['set-cookie: custom=1']);

			// Custom Response whose status getter throws still discards its body stream.
			let statusErrCancelled = false;
			const statusErrStream = new ReadableStream({
				pull() { return new Promise(() => {}); },
				cancel() { statusErrCancelled = true; }
			}, { highWaterMark: 0 });
			nextRefusal = () => ({
				[Symbol.toStringTag]: 'Response',
				get status() { throw new Error('status getter boom'); },
				headers: new Headers(),
				body: statusErrStream
			});
			const statusBoom = await rawUpgrade(server.port);
			expect(statusBoom.status).toBe('500');
			expect(statusErrCancelled).toBe(true);

			// CRLF / control bytes in header name, value, or set-cookie reject and cancel the body stream.
			for (const [label, entries, cookies] of [
				['CRLF value', [['X-Evil', 'a\r\nInjected: yes']], []],
				['control char value', [['X-Ctl', 'a\x7fb']], []],
				['invalid name', [['Bad Name', 'ok']], []],
				['CRLF cookie', [], ['a=1\r\nInjected: yes']]
			]) {
				let cancelled = false;
				const stream = new ReadableStream({
					pull() { return new Promise(() => {}); },
					cancel() { cancelled = true; }
				}, { highWaterMark: 0 });
				nextRefusal = () => customRefusal(403, entries, stream, cookies);
				const seen = await rawUpgrade(server.port);
				expect(seen.status, label).toBe('500');
				expect(seen.raw, label).not.toContain('Injected');
				expect(cancelled, label + ' cancels body').toBe(true);
			}
		} finally {
			errors.mockRestore();
		}
	});

	it('cancels a streaming refusal Response on half-open client disconnect in production runtime', async () => {
		const slot = Symbol.for('test.upgrade-refusal-half-open');
		let started;
		let cancelled;
		globalThis[slot] = {
			started: new Promise((resolve) => { started = resolve; }),
			cancelled: new Promise((resolve) => { cancelled = resolve; }),
			onStart: () => started(),
			onCancel: () => cancelled(true)
		};
		const payload = buildRuntime({
			replace: {
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, upgradeTimeout: 0 })
			},
			wsHandlerSource: `
				const slot = Symbol.for('test.upgrade-refusal-half-open');
				export function upgrade() {
					return new Response(new ReadableStream({
						pull() { globalThis[slot].onStart(); return new Promise(() => {}); },
						cancel() { globalThis[slot].onCancel(); }
					}, { highWaterMark: 0 }), { status: 403 });
				}
			`
		});
		const runtime = await bootRuntime(payload);
		const socket = net.connect(runtime.port, '127.0.0.1');
		try {
			await new Promise((resolve) => socket.once('connect', resolve));
			socket.write(
				'GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
				'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n'
			);
			await globalThis[slot].started;
			// Half-open FIN: emits 'end' on allowHalfOpen HTTP sockets before 'close'.
			socket.end();
			expect(await Promise.race([
				globalThis[slot].cancelled,
				new Promise((_, reject) => setTimeout(() => reject(new Error('refusal stream not cancelled on FIN')), 3000))
			])).toBe(true);
		} finally {
			socket.destroy();
			await runtime.close();
			payload.cleanup();
			delete globalThis[slot];
		}
	});

	it('handles a refusal Response cleanly in the in-memory simulator without throwing TypeError', async () => {
		let client;
		const run = await runSim({
			seed: 'refusal-sim',
			handler: {
				upgrade: () => new Response('login required', { status: 403, headers: { 'x-reason': 'auth' } })
			},
			scenario: async (api) => {
				client = api.connect();
				await api.advance(10);
			}
		});
		expect(run.invariantViolations).toEqual([]);
		expect(run.fatals).toEqual([]);
		expect(run.schedulerUncaught).toEqual([]);
		expect(client.state).toBe('rejected');
		expect(client.rejection).toEqual({ status: '403 Forbidden', body: 'login required' });
	});
});
