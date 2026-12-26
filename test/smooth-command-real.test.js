import { afterEach, describe, expect, it, vi } from 'vitest';
import { connect } from '../src/client.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';
import { createTestServer } from '../src/testing.js';
import { _resetIngressRegistry } from '../src/runtime/handler/ingress.js';
import { buildBinaryFrame } from '../src/runtime/wire.js';
import { createCommandBundler, createSmoothChannel } from '../src/plugins/smooth/client.js';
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

it.each([false, true])('rebuilds the roster after a hidden reconnect (interrupted sync %s)', async interrupted => {
	const page = new EventTarget();
	const hide = hidden => {
		page.hidden = hidden;
		page.dispatchEvent(new Event('visibilitychange'));
	};
	const peers = [];
	const server = await createTestServer({ handler: {
		open(ws) {
			ws.subscribe('__smooth:room');
			peers.push(ws);
		}
	} });
	vi.stubGlobal('document', page);
	let connection, channel, unsubscribe;
	const events = [];
	const pending = Promise.withResolvers();
	let syncs = 0;
	const mount = () => {
		channel = createSmoothChannel({
			mode: 'pull', initial: { x: 0, y: 0 }, apply: state => state,
			transport: {
				sendCommand() {},
				async sync() {
					const sequence = ++syncs;
					const delayed = interrupted && sequence === 3;
					if (delayed) await pending.promise;
					const states = sequence === 1 || delayed ? [{ key: 'gone', state: { x: 1, y: 2 } }] : [];
					return { topic: 'room', you: 'viewer-' + sequence, states };
				}
			}
		});
		channel.onEvent(event => events.push(event.id));
	};
	const publish = id => server.platform.publish('__smooth:room', 'event', { key: String(id), type: 'tick', id }, { seq: false });
	try {
		connection = connect({ url: server.wsUrl, reconnectInterval: 50 });
		let status;
		unsubscribe = connection.status.subscribe(value => { status = value; });
		mount();
		await expect.poll(() => channel.stats().remoteCount).toBe(1);
		hide(true);
		hide(false);
		await expect.poll(() => channel.self).toBe('viewer-2');
		expect(channel.stats().remoteCount).toBe(0);

		hide(true);
		peers[0].end(1012, 'restart');
		await expect.poll(() => [peers.length, status]).toEqual([2, 'suspended']);
		expect(syncs).toBe(2);
		hide(false);
		if (interrupted) {
			await expect.poll(() => syncs).toBe(3);
			hide(true);
			hide(false);
		}
		await expect.poll(() => channel.self).toBe(interrupted ? 'viewer-4' : 'viewer-3');
		pending.resolve();
		publish(1);
		await expect.poll(() => events).toEqual([1]);
		expect(channel.stats().remoteCount).toBe(0);
		channel.destroy();
		mount();
		await expect.poll(() => channel.self).toBe(interrupted ? 'viewer-5' : 'viewer-4');
		publish(2);
		await expect.poll(() => events).toEqual([1, 2]);
		expect(syncs).toBe(interrupted ? 5 : 4);
	} finally {
		pending.resolve();
		unsubscribe?.();
		channel?.destroy();
		connection?.close();
		vi.unstubAllGlobals();
		await server.close();
	}
}, 15000);
