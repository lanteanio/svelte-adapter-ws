import net from 'node:net';
import tls from 'node:tls';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { validProxyAddressBlock } from '../src/runtime/handler/proxy-protocol.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const cleanups = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });
let serial = 0;
async function boot(env = {}, websocket = false) {
	const prefix = `PP_${serial++}_`;
	for (const [key, value] of Object.entries(env)) process.env[prefix + key] = value;
	const payload = buildRuntime({
		replace: { ENV_PREFIX: JSON.stringify(prefix), WS_ENABLED: JSON.stringify(websocket), WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, authPathRateLimit: 0 }) },
		serverSource: `export class Server { async init() {} async respond(req, opts) { return new Response(JSON.stringify({ ip: opts.getClientAddress(), body: await req.text() }), { headers: { 'content-type': 'application/json' } }); } }`,
		wsHandlerSource: `import { upgradeResponse } from ${JSON.stringify(new URL('../src/upgrade-response.js', import.meta.url).href)};
export function upgrade({ remoteAddress }) { return upgradeResponse({}, { 'x-proxy-ip': remoteAddress }); } export function authenticate({ remoteAddress }) { return Response.json({ token: remoteAddress }); }`
	});
	cleanups.push(() => { payload.cleanup(); for (const key of Object.keys(env)) delete process.env[prefix + key]; });
	const rt = await bootRuntime(payload);
	cleanups.push(() => rt.close());
	return rt;
}
function frame(source = '203.0.113.99', { version = 0x21, family = 0x11, length = 12 } = {}) {
	const data = Buffer.alloc(16 + length);
	Buffer.from([13, 10, 13, 10, 0, 13, 10, 81, 85, 73, 84, 10]).copy(data);
	data[12] = version;
	data[13] = family;
	data.writeUInt16BE(length, 14);
	if (family === 0x21) Buffer.from(source.replaceAll(':', ''), 'hex').copy(data, 16);
	else source.split('.').forEach((v, i) => { if (16 + i < data.length) data[16 + i] = Number(v); });
	return data;
}
const get = (extra = '', close = true) => Buffer.from(`GET /address HTTP/1.1\r\nHost: example.test\r\n${extra}${close ? 'Connection: close\r\n' : ''}\r\n`);
async function exchange(rt, chunks, secure = false, afterWrite, timeout = 4000) {
	return new Promise((resolve, reject) => {
		const received = [];
		const socket = secure ? tls.connect({ host: '127.0.0.1', port: rt.port, rejectUnauthorized: false }) : net.connect(rt.port, '127.0.0.1');
		const timer = setTimeout(() => { socket.destroy(); reject(new Error('socket timeout')); }, timeout);
		socket.on(secure ? 'secureConnect' : 'connect', async () => {
			for (const chunk of chunks) {
				socket.write(chunk);
				if (afterWrite) await afterWrite(chunk, socket);
				else if (chunks.length > 1) await new Promise((r) => setTimeout(r, 3));
			}
		});
		socket.on('data', (chunk) => { received.push(chunk); const raw = Buffer.concat(received).toString(); if (raw.startsWith('HTTP/1.1 101 ') && raw.includes('\r\n\r\n')) socket.destroy(); });
		socket.on('error', (error) => { if (error.code !== 'ECONNRESET') reject(error); });
		socket.on('close', () => { clearTimeout(timer); resolve(Buffer.concat(received).toString()); });
	});
}
function bodies(raw) { return [...raw.matchAll(/\{"ip":"([^"]*)","body":"((?:\\.|[^"\\])*)"\}/g)].map((m) => JSON.parse(m[0])); }

it.each([
	[0x21, 0x11, 12, true], [0x21, 0x11, 11, false],
	[0x21, 0x21, 36, true], [0x21, 0x21, 35, false],
	[0x21, 0x31, 216, true], [0x21, 0x31, 215, false],
	[0x21, 0, 0, true], [0x21, 0x41, 36, false],
	[0x20, 0x11, 0, true], [0x22, 0, 0, false]
])('validates command %i, family %i and length %i', (command, family, length, accepted) => {
	const header = Buffer.alloc(16);
	header[12] = command;
	header[13] = family;
	header.writeUInt16BE(length, 14);
	expect(validProxyAddressBlock(header)).toBe(accepted);
});

describe('PROXY protocol on the production transport', () => {
	it('uses a trusted source and accepts ordinary direct requests on the same listener', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1', TRUSTED_PROXIES: '127.0.0.1' });
		expect(bodies(await exchange(rt, [Buffer.concat([frame(), get()])]))[0].ip).toBe('203.0.113.99');
		expect(bodies(await exchange(rt, [get()]))[0].ip).toBe('127.0.0.1');
	});
	it('accepts ordinary HTTP blank lines when the flag is disabled', async () => {
		const rt = await boot();
		const raw = await exchange(rt, [Buffer.from('\r'), Buffer.concat([Buffer.from('\n\r\n'), get()])]);
		expect(bodies(raw)[0].ip).toBe('127.0.0.1');
	});
	it('uses the direct peer on unlisted connections, with or without a preamble', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1', TRUSTED_PROXIES: '203.0.113.0/24', ADDRESS_HEADER: 'x-forwarded-for' });
		for (const first of [frame(), Buffer.alloc(0)]) {
			const raw = await exchange(rt, [Buffer.concat([first, get('X-Forwarded-For: 198.51.100.8\r\n')])]);
			expect(bodies(raw).map((b) => b.ip)).toEqual(['127.0.0.1']);
		}
	});

	it('leaves binary metadata to the HTTP parser when PROXY_PROTOCOL is off', async () => {
		const raw = await exchange(await boot(), [Buffer.concat([frame(), get()])]);
		expect(raw).toMatch(/^HTTP\/1\.1 (400|505) /);
		expect(bodies(raw)).toHaveLength(0);
	});

	it.each([false, true])('does not rearm connection metadata between requests (separate reads: %s)', async (separate) => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		for (const initial of [Buffer.alloc(0), frame()]) {
			const first = Buffer.concat([initial, get('', false)]);
			const second = Buffer.concat([frame('198.51.100.9'), get()]);
			const raw = separate ? await exchange(rt, [first, second], false, async (chunk, socket) => {
				if (chunk === first) await new Promise((resolve) => socket.once('data', resolve));
			}) : await exchange(rt, [Buffer.concat([first, second])]);
			const ips = bodies(raw).map((b) => b.ip);
			if (separate) expect(ips).toEqual([initial.length ? '203.0.113.99' : '127.0.0.1']);
			else expect(ips.length).toBeLessThanOrEqual(1);
			expect(ips).not.toContain('198.51.100.9');
			expect(raw).toMatch(/HTTP\/1\.1 (400|505) /);
		}
	});

	it('closes a stalled preamble at its connection deadline', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		const start = performance.now();
		expect(await exchange(rt, [frame().subarray(0, 5)], false, undefined, 15000)).toBe('');
		expect(performance.now() - start).toBeGreaterThanOrEqual(9500);
	}, 25000);
	it('honors a trusted forwarded header after the transport substitution', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1', TRUSTED_PROXIES: '127.0.0.1, 203.0.113.99, 10.0.0.2', ADDRESS_HEADER: 'x-forwarded-for', XFF_DEPTH: '2' });
		expect(bodies(await exchange(rt, [Buffer.concat([frame(), get('X-Forwarded-For: 198.51.100.8, 10.0.0.2\r\n')])]))[0].ip).toBe('198.51.100.8');
	});
	it('reports the canonical IPv6 address from fragmented metadata', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		const source = '2001:0db8:0000:0000:0000:0000:0000:0007';
		const bytes = Buffer.concat([frame(source, { family: 0x21, length: 36 }), get()]);
		const chunks = [...bytes.subarray(0, 52)].map((b) => Buffer.from([b]));
		chunks.push(bytes.subarray(52));
		expect(bodies(await exchange(rt, chunks))[0].ip).toBe('2001:db8::7');
	});
	it('consumes a LOCAL/UNSPEC frame without replacing the peer', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		expect(bodies(await exchange(rt, [Buffer.concat([frame('', { version: 0x20, family: 0, length: 0 }), get()])]))[0].ip).toBe('127.0.0.1');
	});
	it('keeps the proxy source for subsequent HTTP requests', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		const raw = await exchange(rt, [Buffer.concat([frame(), get('', false), get()])]);
		expect(bodies(raw).map((b) => b.ip)).toEqual(['203.0.113.99', '203.0.113.99']);
	});
	it.each(['fixed-length', 'chunked'])('skips preamble searches in reads owned by a %s body', async (framing) => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		const prefix = Buffer.from('\r\n\r\n');
		const payloads = [Buffer.alloc(64 * 1024, 97), Buffer.from('b\r\n\r\nc\r\n\r')];
		const searches = new Map(payloads.map((bytes) => [bytes, 0]));
		const content = Buffer.concat(payloads);
		const chunked = framing === 'chunked';
		const framingHeader = chunked ? 'Transfer-Encoding: chunked' : 'Content-Length: ' + content.length;
		const chunks = [Buffer.from('POST /address HTTP/1.1\r\nHost: example.test\r\n' + framingHeader + '\r\n\r\n')];
		if (chunked) chunks.push(Buffer.from(content.length.toString(16) + '\r\n'));
		chunks.push(...payloads);
		if (chunked) chunks.push(Buffer.from('\r'), Buffer.from('\n0\r\n\r\n'));
		chunks.push(get());

		// Wait for each write to reach the real HTTP parser before sending the
		// next one. TCP may fragment a body write; every fragment is counted.
		let pending;
		rt.handler.server.on('connection', (socket) => {
			const parser = socket.parser;
			let execute = parser.execute;
			parser.execute = function observeRead(data) {
				if (socket.remotePort !== pending?.port) return execute.call(this, data);
				const chunk = pending.chunk;
				if (searches.has(chunk)) {
					data.indexOf = function (needle, ...args) {
						if (Buffer.isBuffer(needle) && needle.equals(prefix)) searches.set(chunk, searches.get(chunk) + 1);
						return Buffer.prototype.indexOf.call(this, needle, ...args);
					};
				}
				const result = execute.call(this, data);
				if (parser.execute !== observeRead) {
					execute = parser.execute;
					parser.execute = observeRead;
				}
				pending.remaining -= data.length;
				if (pending.remaining === 0) pending.resolve();
				return result;
			};
		});
		const raw = await exchange(rt, chunks, false, (chunk, client) => new Promise((resolve) => {
			pending = { chunk, port: client.localPort, remaining: chunk.length, resolve };
		}));
		const replies = bodies(raw);
		expect(replies.map((reply) => reply.ip)).toEqual(['127.0.0.1', '127.0.0.1']);
		expect(Buffer.from(replies[0].body).equals(content)).toBe(true);
		expect([...searches.values()]).toEqual([0, 0]);
	});
	it('keeps preamble bytes in fixed-length and chunked request bodies', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		const content = frame();
		for (const chunked of [false, true]) {
			const head = Buffer.from(`POST /address HTTP/1.1\r\nHost: example.test\r\n${chunked ? 'Transfer-Encoding: chunked' : `Content-Length: ${content.length}`}\r\n\r\n`);
			const body = chunked ? Buffer.concat([Buffer.from(content.length.toString(16) + '\r\n'), content, Buffer.from('\r\n0\r\n\r\n')]) : content;
			const raw = await exchange(rt, [Buffer.concat([head, body, get()])]);
			const replies = bodies(raw);
			expect(replies).toHaveLength(2);
			expect(replies[0]).toEqual({ ip: '127.0.0.1', body: content.toString() });
			expect(replies[1].ip).toBe('127.0.0.1');
		}
	});
	it.each([
		['signature', () => { const b = frame(); b[5] = 0; return b; }],
		['version', () => frame(undefined, { version: 0x11 })],
		['payload ceiling', () => frame(undefined, { length: 2049 })]
	])('does not dispatch a malformed %s preamble', async (_name, make) => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		expect(await exchange(rt, [make()])).toBe('');
	});
	it('ignores extension TLVs and keeps the peer address for LOCAL', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		const extended = frame(undefined, { length: 2048 });
		extended[28] = 4; // NOOP TLV padding.
		extended.writeUInt16BE(extended.length - 31, 29);
		expect(bodies(await exchange(rt, [extended, get()]))[0].ip).toBe('203.0.113.99');
		expect(bodies(await exchange(rt, [frame(undefined, { version: 0x20 }), get()]))[0].ip).toBe('127.0.0.1');
	});
	it('closes an incomplete preamble during shutdown', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' });
		const socket = net.connect(rt.port, '127.0.0.1');
		cleanups.push(() => socket.destroy());
		const closed = new Promise((resolve) => socket.once('close', resolve));
		await new Promise((resolve) => socket.once('connect', resolve));
		socket.write(frame().subarray(0, 10));
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(await rt.close()).toBe(true);
		await closed;
	});
	it('serves ordinary HTTP on the test server', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const server = await createTestServer({ handler: { message() {} } });
		cleanups.push(() => server.close());
		const port = Number(new URL(server.wsUrl).port);
		const raw = await exchange({ port }, [Buffer.from('GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n')]);
		expect(raw.split('\r\n')[0]).toBe('HTTP/1.1 200 OK');
	});
	it('reads the preamble inside TLS before HTTP', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1', SSL_CERT: fileURLToPath(new URL('./fixtures/tls/localhost.crt', import.meta.url)), SSL_KEY: fileURLToPath(new URL('./fixtures/tls/localhost.key', import.meta.url)), SSL_WATCH: '0' });
		expect(bodies(await exchange(rt, [Buffer.concat([frame(), get()])], true))[0].ip).toBe('203.0.113.99');
	});
	it('hands the effective address to authentication', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1', TRUSTED_PROXIES: '127.0.0.1' }, true);
		const request = Buffer.from('POST /__ws/auth HTTP/1.1\r\nHost: example.test\r\nOrigin: http://example.test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n');
		const raw = await exchange(rt, [Buffer.concat([frame(), request])]);
		expect(raw.split('\r\n')[0]).toBe('HTTP/1.1 200 OK');
		expect(JSON.parse(raw.split('\r\n\r\n')[1]).token).toBe('203.0.113.99');
	});
	it('hands the effective address to the WebSocket upgrade hook', async () => {
		const rt = await boot({ PROXY_PROTOCOL: '1' }, true);
		const upgrade = Buffer.from('GET /ws HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: MDEyMzQ1Njc4OWFiY2RlZg==\r\n\r\n');
		const raw = await exchange(rt, [Buffer.concat([frame(), upgrade])]);
		expect(raw.split('\r\n')[0]).toBe('HTTP/1.1 101 Switching Protocols');
		expect(raw.toLowerCase().split('\r\n')).toContain('x-proxy-ip: 203.0.113.99');
	});
});