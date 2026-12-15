import { get } from 'node:http';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { brotliDecompressSync, gunzipSync } from 'node:zlib';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { rawConversation } from './helpers/raw-http.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

let payload, runtime, writeResponse;
beforeAll(async () => {
	payload = buildRuntime({
		serverSource: `
			export class Server {
				async init() {}
				async respond(request) {
					const route = new URL(request.url).pathname;
					if (route === '/') return new Response('ok');
					const headers = { 'content-type': 'text/html' };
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
	({ writeResponse } = await import(pathToFileURL(path.join(payload.dir, 'handler/ssr.js')).href));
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

it.each(['/shared', '/private'])('retains length and compression on ready multi-chunk %s renders', async route => {
	const result = await read(route);
	expect(result.status).toBe(200);
	expect(result.headers['content-encoding']).toBe('gzip');
	expect(Number(result.headers['content-length'])).toBe(result.body.length);
	expect(gunzipSync(result.body).toString()).toBe('body'.repeat(8192 * 4));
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

it('keeps the 64 KiB boundary synchronous', async () => {
	const body = Buffer.alloc(65536, 97);
	const response = new Response(body, { headers: { 'content-type': 'text/plain' } });
	let sent;
	const res = { writeHead() {}, setHeader() {}, end(bytes) { sent = bytes; } };
	const done = writeResponse(res, response, { aborted: false }, 'gzip', false, { response, body });
	expect(gunzipSync(sent).equals(body)).toBe(true);
	await done;
});
