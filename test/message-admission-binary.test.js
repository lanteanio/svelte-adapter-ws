import { on, once } from 'node:events';
import { afterEach, expect, it } from 'vitest';
import WebSocket from 'ws';
import { createTestServer } from '../src/testing.js';
import { _resetIngressRegistry } from '../src/runtime/handler/ingress.js';
import { buildBinaryFrame } from '../src/runtime/wire.js';
import {
	CRDT_INGRESS_KIND, CRDT_INGRESS_SCHEMA_VERSION, registerIngress,
	encodeCrdtIngressUpdate, decodeCrdtIngressUpdate
} from '../src/plugins/crdt/server.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

afterEach(() => _resetIngressRegistry());

async function serve(surface) {
	const messageAdmission = { perConnectionConcurrent: 1, maxQueue: 0 };
	// The message callback must own precisely the visible bytes after it yields.
	async function message(ws, { data, isBinary }) {
		await Promise.resolve();
		ws.send(JSON.stringify({ type: 'echo', bytes: Array.from(new Uint8Array(data)), isBinary, owned: data instanceof ArrayBuffer }));
	}
	if (surface === 'testing') return createTestServer({ messageAdmission, handler: { message } });
	const payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ messageAdmission, allowedOrigins: 'same-origin' })
		},
		wsHandlerSource: 'export function upgrade() { return {}; }\nexport const message = ' + message.toString()
	});
	try {
		const runtime = await bootRuntime(payload);
		return {
			wsUrl: 'ws://127.0.0.1:' + runtime.port + '/ws',
			async close() {
				try { await runtime.close(); } finally { payload.cleanup(); }
			}
		};
	} catch (error) {
		payload.cleanup();
		throw error;
	}
}

it.each(['built', 'testing'])('%s dispatches consecutive binary updates and retains application buffers', async surface => {
	registerIngress(CRDT_INGRESS_KIND, {
		decode: decodeCrdtIngressUpdate,
		route(ws, target, { mountId, bytes }, platform, seq) {
			ws.send(JSON.stringify({ type: 'received', target, mountId, seq, bytes: Array.from(bytes) }));
		}
	});
	const server = await serve(surface);
	const ws = new WebSocket(server.wsUrl, { origin: new URL(server.wsUrl.replace('ws:', 'http:')).origin });
	const replies = on(ws, 'message', { signal: AbortSignal.timeout(10000) });
	async function read(type) {
		const { value: [body] } = await replies.next();
		const reply = JSON.parse(body.toString());
		expect(reply.type).toBe(type);
		return reply;
	}
	try {
		await once(ws, 'open');
		await read('welcome');
		ws.send(JSON.stringify({ type: 'hello', caps: ['wire.ingress:1'] }));
		await read('ingress-ok');
		ws.send(JSON.stringify({ type: 'ingress-bind', id: 7, kind: CRDT_INGRESS_KIND, target: 'document' }));
		expect((await read('ingress-bound')).id).toBe(7);
		const frames = [1, 2].map(seq => buildBinaryFrame(CRDT_INGRESS_SCHEMA_VERSION, 7, seq, encodeCrdtIngressUpdate([seq, 255], 128)));
		for (const frame of frames) ws.send(frame);
		for (const seq of [1, 2]) {
			expect(await read('received')).toMatchObject({ target: 'document', mountId: 128, seq, bytes: [seq, 255] });
		}
		ws.send(Buffer.from([79, 80, 81, 82]).subarray(1, 3));
		expect(await read('echo')).toMatchObject({ owned: true, isBinary: true, bytes: [80, 81] });
	} finally {
		await replies.return();
		ws.terminate();
		await server.close();
	}
}, 30000);
