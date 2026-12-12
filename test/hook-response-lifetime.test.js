import { request } from 'node:http';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

import { bootViteDev } from './helpers/vite-dev.js';
import { createTestServer } from '../src/testing.js';

let payload, rt, dev, mirror;

beforeAll(async () => {
	payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', authPathRequireOrigin: false, adminAuthAcknowledged: true })
		},
		wsHandlerSource: `
			export const admin = (request) => globalThis.__hookResponse(request);
			export const authenticate = ({ request }) => globalThis.__hookResponse(request);
		`
	});
	rt = await bootRuntime(payload);
	dev = await bootViteDev({
		pluginOptions: { allowedOrigins: '*' },
		handler: { authenticate: ({ request }) => globalThis.__hookResponse(request) }
	});
	mirror = await createTestServer({
		handler: { admin: request => globalThis.__hookResponse(request) },
		adminAuthAcknowledged: true
	});
});
afterAll(async () => {
	await dev?.close();
	await mirror?.close();
	await rt?.close();
	payload?.cleanup();
	delete globalThis.__hookResponse;
});

describe.each([
	['authenticate', '/__ws/auth', 'POST'],
	['admin', '/__realtime/status', 'GET'],
	['development', '/__ws/auth', 'POST'],
	['test server', '/__realtime/status', 'GET']
])('%s response lifetime', (name, route, method) => {
	function start(signal) {
		const port = name === 'development' ? dev.port : name === 'test server' ? mirror.port : rt.port;
		return fetch('http://127.0.0.1:' + port + route, {
			method, signal, body: method === 'POST' ? 'ok' : undefined,
			headers: { 'x-requested-with': 'XMLHttpRequest' }
		});
	}

	it('cancels the reader when its client stops waiting for a response body', async () => {
		let reading = false, cancelled = false;
		globalThis.__hookResponse = () => new Response(new ReadableStream({
			pull() { reading = true; return new Promise(() => {}); },
			cancel() { cancelled = true; }
		}, { highWaterMark: 0 }));
		const client = new AbortController();
		const result = start(client.signal).catch(() => {});
		try {
			await expect.poll(() => reading).toBe(true);
			client.abort();
			await expect.poll(() => cancelled).toBe(true);
		} finally { client.abort(); await result; }
	});

	it('cancels the body of a response whose status cannot be written', async () => {
		let cancelled = false;
		globalThis.__hookResponse = () => {
			const response = new Response(new ReadableStream({ cancel() { cancelled = true; } }));
			Object.defineProperty(response, 'status', { value: 103 });
			return response;
		};
		const reply = await start();
		expect(reply.status).toBe(500);
		await reply.text();
		expect(cancelled).toBe(true);
	});

	it('disposes of a response that arrives after its client disconnects', async () => {
		let started = false, cancelled = false, signal;
		const gate = Promise.withResolvers();
		globalThis.__hookResponse = async (request) => {
			await request.text();
			signal = request.signal;
			started = true;
			await gate.promise;
			return new Response(new ReadableStream({ cancel() { cancelled = true; } }));
		};
		const client = new AbortController();
		const result = start(client.signal).catch(() => {});
		try {
			await expect.poll(() => started).toBe(true);
			client.abort();
			await expect.poll(() => signal.aborted).toBe(true);
			gate.resolve();
			await expect.poll(() => cancelled).toBe(true);
		} finally { client.abort(); gate.resolve(); await result; }
	});
});

it('cancels the development hook response when an upload crosses its limit mid-read', async () => {
	let reading = false, cancelled = false;
	globalThis.__hookResponse = () => new Response(new ReadableStream({
		pull() { reading = true; return new Promise(() => {}); },
		cancel() { cancelled = true; }
	}, { highWaterMark: 0 }));
	const answer = Promise.withResolvers();
	const upload = request({
		host: '127.0.0.1', port: dev.port, path: '/__ws/auth', method: 'POST',
		headers: { 'x-requested-with': 'XMLHttpRequest' }
	}, response => {
		response.resume();
		answer.resolve(response.statusCode);
	});
	upload.once('error', answer.reject);
	try {
		upload.write('x');
		await expect.poll(() => reading).toBe(true);
		upload.end('y'.repeat(64 * 1024));
		expect(await answer.promise).toBe(413);
		await expect.poll(() => cancelled).toBe(true);
	} finally { upload.destroy(); }
});
