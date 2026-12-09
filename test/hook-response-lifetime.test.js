import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

let payload, rt;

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
});
afterAll(async () => {
	await rt?.close();
	payload?.cleanup();
	delete globalThis.__hookResponse;
});

describe.each([
	['authenticate', '/__ws/auth', 'POST'],
	['admin', '/__realtime/status', 'GET']
])('%s response lifetime', (_name, route, method) => {
	function start(signal) {
		return fetch(rt.origin + route, { method, signal, body: method === 'POST' ? 'ok' : undefined });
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
