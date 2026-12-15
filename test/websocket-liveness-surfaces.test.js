import { once } from 'node:events';
import { describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from '../src/testing.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';

const PROBE = '{"type":"liveness"}';
const APP_FRAME = '{"type":"liveness","value":1}';
const ORIGIN = 'http://127.0.0.1';

function message(ws, { data }) {
	ws.send(JSON.stringify({ received: Buffer.from(data).toString() }));
}

async function bootProduction() {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: [ORIGIN] }) },
		wsHandlerSource: `export ${message.toString()}\n`
	});
	try {
		const runtime = await bootRuntime(payload);
		return {
			url: `ws://127.0.0.1:${runtime.port}/ws`,
			async close() {
				try { await runtime.close(); }
				finally { await payload.cleanup(); }
			}
		};
	} catch (error) {
		await payload.cleanup();
		throw error;
	}
}

describe.each([
	['production', bootProduction],
	['createTestServer', async () => {
		const server = await createTestServer({ handler: { message } });
		return { url: server.wsUrl, close: () => server.close() };
	}],
	['development', async () => {
		const dev = await bootViteDev({ handler: { message }, pluginOptions: { allowedOrigins: [ORIGIN] } });
		return { url: `ws://127.0.0.1:${dev.port}/ws`, close: () => dev.close() };
	}]
])('%s liveness', (_surface, boot) => {
	it('confirms the capability, answers probes, and preserves application frames', async () => {
		const server = await boot();
		const ws = new WebSocket(server.url, { origin: ORIGIN });
		const welcome = once(ws, 'message');
		const exchange = async (frame) => {
			const answer = once(ws, 'message');
			ws.send(frame);
			return (await answer)[0].toString();
		};
		try {
			expect(JSON.parse((await welcome)[0].toString()).type).toBe('welcome');
			const request = '{"type":"request-n","n":1,"queued":3}';
			ws.send(request); // unnegotiated requests cannot create a lease
			expect(JSON.parse(await exchange(PROBE))).toEqual({ received: PROBE });
			const helloReplies = [];
			let completeHello;
			const hello = new Promise((resolve) => { completeHello = resolve; });
			const rememberReply = (raw) => {
				helloReplies.push(JSON.parse(raw.toString()).type);
				if (helloReplies.length === 4) completeHello();
			};
			ws.on('message', rememberReply);
			ws.send('{"type":"hello","caps":["liveness:1","lease","wire.ingress:1"]}');
			await hello;
			ws.off('message', rememberReply);
			expect(helloReplies).toEqual(['lease-ok', 'lease', 'ingress-ok', 'liveness']);
			const grant = JSON.parse(await exchange(request));
			expect(grant).toMatchObject({ type: 'lease', ttlMs: 10000 });
			expect(grant.count).toBeGreaterThan(0);
			expect(await exchange(PROBE)).toBe(PROBE);
			expect(await exchange(APP_FRAME)).toBe(PROBE);
			const other = '{"type":"application","value":1}';
			expect(JSON.parse(await exchange(other))).toEqual({ received: other });
			ws.send('{"type":"hello","caps":[]}');
			expect(JSON.parse(await exchange(PROBE))).toEqual({ received: PROBE });
		} finally {
			const closed = once(ws, 'close');
			ws.terminate();
			await closed;
			await server.close();
		}
	}, 15000);
});
