import { get } from 'node:http';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { brotliDecompressSync, gunzipSync } from 'node:zlib';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { rawConversation } from './helpers/raw-http.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const codings = [['gzip', gunzipSync], ['br', brotliDecompressSync]];

let payload, runtime, writeResponse, buildRequest;
beforeAll(async () => {
	payload = buildRuntime({
		serverSource: `
			export let signals;
			export class Server {
				async init() {}
				async respond(request) {
					const route = new URL(request.url).pathname;
					if (route === '/') return new Response('ok');
					if (route === '/abort') {
						signals = [request.signal, new Request(request).signal];
						await new Promise(resolve => request.signal.addEventListener('abort', resolve, { once: true }));
						return new Response('closed');
					}
					if (route === '/late') {
						const response = new Response('A'.repeat(320 * 1024), {
							headers: { 'content-type': 'text/plain', 'x-phase': 'ready' }
						});
						setImmediate(() => {
							response.headers.set('content-encoding', 'gzip');
							response.headers.set('x-phase', 'late');
						});
						return response;
					}
					if (route === '/after-body') {
						const render = globalThis.__afterBody = (globalThis.__afterBody ?? 0) + 1;
						await new Promise(resolve => setTimeout(resolve, 100));
						const response = new Response(new ReadableStream({
							pull(controller) {
								controller.enqueue(new TextEncoder().encode('C'.repeat(300 * 1024)));
								controller.close();
								setTimeout(() => response.headers.append('set-cookie', 'late=' + render), 0);
							}
						}, { highWaterMark: 0 }), { headers: { 'content-type': 'text/plain', 'cache-control': 'public', 'x-render': String(render) } });
						return response;
					}
					const headers = { 'content-type': route === '/mixed' ? 'Text/HTML ; charset=utf-8' : 'text/html' };
					const vary = new URL(request.url).searchParams.get('vary');
					if (vary !== null) headers.vary = vary;
					if (route === '/shared') headers['cache-control'] = 'public';
					const response = new Response(new ReadableStream({
						start(controller) {
							for (let i = 0; i < 4; i++) controller.enqueue('body'.repeat(8192));
							controller.close();
						}
					}), { headers });
					if (route === '/invalid') Object.defineProperty(response, 'statusText', { value: 'bad\\nreason' });
					return response;
				}
			}`
	});
	runtime = await bootRuntime(payload);
	({ writeResponse, buildRequest } = await import(pathToFileURL(path.join(payload.dir, 'handler/ssr.js')).href));
});
afterAll(async () => { await runtime?.close(); payload?.cleanup(); });

function read(route, encoding = 'gzip') {
	return new Promise((resolve, reject) => {
		get(runtime.origin + route, { headers: { 'accept-encoding': encoding } }, res => {
			const chunks = [];
			res.on('data', chunk => chunks.push(chunk));
			res.on('error', reject);
			res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
		}).on('error', reject);
	});
}

it.each(codings)('retains length and %s compression on ready multi-chunk renders', async (coding, decode) => {
	for (const route of ['/shared', '/private', '/mixed']) {
		const result = await read(route, coding);
		expect(result.status).toBe(200);
		expect(result.headers['content-encoding']).toBe(coding);
		expect(result.headers.vary).toBe('Accept-Encoding');
		expect(Number(result.headers['content-length'])).toBe(result.body.length);
		expect(decode(result.body).toString()).toBe('body'.repeat(8192 * 4));
	}
});

it('sends the headers used for negotiation while private compression is pending', async () => {
	const result = await read('/late');
	expect(result.headers['content-encoding']).toBe('gzip');
	expect(result.headers['x-phase']).toBe('ready');
	expect(gunzipSync(result.body).toString()).toBe('A'.repeat(320 * 1024));
});

it('finishes an offloaded encoding before the next pipelined request', async () => {
	const input = 'GET /private HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n' +
		'GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n';
	const { raw } = await rawConversation(runtime.port, [[0, input]], { wait: 3000 });
	const start = raw.indexOf('\r\n\r\n') + 4;
	expect(raw.slice(0, start)).toMatch(/content-encoding: gzip/i);
	const end = start + Number(/content-length: (\d+)/i.exec(raw)?.[1]);
	expect(gunzipSync(Buffer.from(raw.slice(start, end), 'latin1')).toString()).toBe('body'.repeat(8192 * 4));
	expect(raw.slice(end)).toMatch(/^HTTP\/1\.1 200 [\s\S]*\r\n\r\nOK$/);
});

it('rejects invalid status text before sending the body', async () => {
	expect((await read('/invalid')).status).toBe(500);
});

it.each([['gzip', gunzipSync], ['br', brotliDecompressSync]])('shares a pending %s job above 64 KiB and survives one disconnect', async (coding, decode) => {
	const body = Buffer.alloc(65537, 97);
	const response = new Response(body, { headers: { 'content-type': 'text/plain' } });
	const shared = { response, body };
	const sent = [];
	const res = { writeHead() {}, setHeader() {}, end(bytes) { sent.push(bytes); } };
	const state = { aborted: false };
	const first = writeResponse(res, response, state, coding, false, shared);
	const pending = shared[coding];
	const second = writeResponse(res, response, { aborted: false }, coding, false, shared);
	state.aborted = true;
	expect(typeof pending?.then).toBe('function');
	expect(shared[coding]).toBe(pending);
	await Promise.all([first, second]);
	expect(sent).toHaveLength(1);
	expect(shared[coding]).toBe(sent[0]);
	expect(decode(sent[0]).equals(body)).toBe(true);
});

// Gzip takes longest per byte, so it leaves the event loop earlier.
it.each(codings)('keeps a small body synchronous for %s', async (coding, decode) => {
	const body = Buffer.alloc(coding === 'gzip' ? 8192 : 65536, 97);
	const response = new Response(body, { headers: { 'content-type': 'text/plain' } });
	let sent;
	const res = { writeHead() {}, setHeader() {}, end(bytes) { sent = bytes; } };
	const shared = { response, body };
	const done = writeResponse(res, response, { aborted: false }, coding, false, shared);
	expect(shared[coding]).toBe(sent);
	expect(decode(sent).equals(body)).toBe(true);
	await done;
});

it.each([
	['*', '*'], ['Origin, ACCEPT-encoding', 'Origin, ACCEPT-encoding'],
	['', 'Accept-Encoding'], ['Accept', 'Accept, Accept-Encoding'],
	['X-Accept-Encoding', 'X-Accept-Encoding, Accept-Encoding']
])('preserves Vary tokens for %j on the wire', async (value, expected) => {
	const result = await read('/private?vary=' + encodeURIComponent(value));
	expect(result.headers['content-encoding']).toBe('gzip');
	expect(result.headers.vary).toBe(expected);
});

it('normalizes shared headers once across identity, gzip and Brotli waiters', async () => {
	const response = new Response(null, { headers: {
		'content-type': 'text/html', vary: 'Accept', etag: '"shared"', connection: 'x-local', 'x-local': 'skip'
	} });
	const reads = vi.spyOn(response.headers, Symbol.iterator);
	const shared = { response, body: Buffer.alloc(8192, 97) };
	for (const coding of ['br', '', 'gzip', 'br', '']) {
		const headers = new Map();
		let sent;
		const res = { writeHead() {}, setHeader(k, v) { headers.set(k, v); }, end(bytes) { sent = bytes; } };
		await writeResponse(res, response, { aborted: false }, coding, false, shared);
		expect(headers.get('content-encoding')).toBe(coding || undefined);
		expect(headers.get('vary')).toBe(coding ? 'Accept, Accept-Encoding' : 'Accept');
		expect(headers.get('etag')).toBe(coding ? 'W/"shared"' : '"shared"');
		expect(headers.has('x-local')).toBe(false);
		expect(Number(headers.get('content-length'))).toBe(sent.length);
	}
	expect(reads).toHaveBeenCalledOnce();
});

it('retains the native abort signal through a request clone', async () => {
	const { RequestAbort } = await import(pathToFileURL(path.join(payload.dir, 'utils/request-signal.js')).href);
	const controller = new RequestAbort();
	const request = buildRequest({ method: 'GET', url: '/abort' }, runtime.origin, {}, { aborted: false, signal: controller });
	// Node may garbage collect the clone controller between turns.
	const clone = request.clone();
	expect(clone.signal.aborted).toBe(false);
	controller.abort();
	expect(clone.signal.aborted).toBe(true);
});

it('propagates a real disconnect through native Request copies', async () => {
	const app = await import(pathToFileURL(path.join(payload.dir, 'server/index.js')).href);
	const client = get(runtime.origin + '/abort');
	client.on('error', () => {});
	try { await expect.poll(() => app.signals?.map(signal => signal.aborted)).toEqual([false, false]); }
	finally { client.destroy(); }
	await expect.poll(() => app.signals.map(signal => signal.aborted)).toEqual([true, true]);
});

it('hands waiters the headers a public render had when its body ended', async () => {
	await read('/after-body');
	await new Promise(resolve => setTimeout(resolve, 20));
	const results = await Promise.all([0, 1, 2, 3].map(() => read('/after-body')));
	expect(new Set(results.map(result => result.headers['x-render'])).size).toBe(1);
	for (const result of results) {
		expect(result.headers['set-cookie']).toBeUndefined();
		expect(gunzipSync(result.body).toString()).toBe('C'.repeat(300 * 1024));
	}
});
