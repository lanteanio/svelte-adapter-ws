import { afterEach, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';
import { createTestServer } from '../src/testing.js';
import { _resetIngressRegistry } from '../src/runtime/handler/ingress.js';
import { buildBinaryFrame } from '../src/runtime/wire.js';
import { createCommandBundler } from '../src/plugins/smooth/client.js';
import { registerIngress, SMOOTH_COMMAND_V2_CAP, smoothCommandV2IngressCodec } from '../src/plugins/smooth/server.js';

async function bootProduction() {
	const payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', maxPayloadLength: 65536, compression: false })
		},
		wsHandlerSource: 'export function message() {}'
	});
	try {
		const runtime = await bootRuntime(payload);
		return {
			wsUrl: 'ws://127.0.0.1:' + runtime.port + '/ws',
			async close() {
				try { await runtime.close(); }
				finally { payload.cleanup(); }
			}
		};
	} catch (error) {
		payload.cleanup();
		throw error;
	}
}

afterEach(() => _resetIngressRegistry());

describe.each([
	['the built worker', bootProduction],
	['createTestServer', () => createTestServer({ handler: { message() {} } })]
])('command delivery through %s', (_surface, boot) => {
	it('sends an absolute batch, confirms it, and continues from that base on the same binding', async () => {
		const batches = [];
		registerIngress(SMOOTH_COMMAND_V2_CAP, smoothCommandV2IngressCodec({
			onBatch(_ws, target, batch, _platform, seq) {
				batches.push({ target, seq, absolute: batch.absolute, ids: batch.entries.map(row => row.id) });
			}
		}));
		const server = await boot();
		let peer;
		let commands;
		try {
			peer = await connectRealClient(server.wsUrl);
			peer.send({ type: 'hello', caps: ['wire.ingress:1'] });
			expect(await peer.waitFor(msg => msg?.type === 'ingress-ok')).toBeTruthy();
			peer.send({ type: 'ingress-bind', id: 1, kind: SMOOTH_COMMAND_V2_CAP, target: 'player' });
			expect(await peer.waitFor(msg => msg?.type === 'ingress-bound' && msg.id === 1)).toBeTruthy();
			let seq = 0;
			commands = createCommandBundler({
				send(bytes, version) {
					peer.ws.send(buildBinaryFrame(version, 1, ++seq, bytes));
					return true;
				}
			});
			commands.push(13, { dx: 1 });
			commands.push(14, { dx: 2 });
			expect(commands.flush()).toBe(true);
			await expect.poll(() => batches.length).toBe(1);
			expect(commands.acknowledge(14)).toBe(true);
			commands.push(16, { dx: 3 });
			expect(commands.flush()).toBe(true);
			await expect.poll(() => batches.length).toBe(2);
			expect(batches).toEqual([
				{ target: 'player', seq: 1, absolute: true, ids: [13, 14] },
				{ target: 'player', seq: 2, absolute: false, ids: [16] }
			]);
		} finally {
			commands?.destroy();
			peer?.close();
			await server.close();
		}
	});
});
