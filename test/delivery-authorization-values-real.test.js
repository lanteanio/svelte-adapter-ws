import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import * as handler from './fixture/src/hooks.ws.delivery-reentrant.js';
import { connectRealClient, hasUWS, startRealRuntime } from './helpers/real-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';

const surfaces = [
	['production', hasUWS, async () => {
		const server = await startRealRuntime({ variant: 'deliveryreentrant' });
		return { url: server.wsUrl, stop: () => server.stop() };
	}],
	['createTestServer', hasUWS, async () => {
		const { createTestServer } = await import('../src/testing.js');
		const server = await createTestServer({ handler });
		return { url: server.wsUrl, stop: () => server.close() };
	}],
	['Vite', true, async () => {
		const server = await bootViteDev({ handler });
		const origin = 'http://127.0.0.1:' + server.port;
		return { url: 'ws://127.0.0.1:' + server.port + '/ws', headers: { origin }, stop: () => server.close() };
	}]
];

const lanes = ['publish', 'publishWire', 'publishWireBatch', 'batch', 'publishBatched', 'publishGame', 'sendWire', 'sendWireBatch'];

for (const [surface, available, boot] of surfaces) {
	(available ? describe : describe.skip)('publication from a delivery policy on ' + surface, () => {
		let server;
		beforeAll(async () => { server = await boot(); }, 400000);
		afterAll(async () => { await server?.stop(); });

		for (const deferred of [false, true]) {
			it.each(lanes)('%s validates and captures the ' + (deferred ? 'deferred' : 'immediate') + ' call before delivering', async (lane) => {
				const client = await connectRealClient(server.url, { headers: server.headers });
				try {
					const topic = 'policy-value-' + lane + '-' + deferred;
					client.send({ type: 'subscribe', topic, ref: topic });
					expect(await client.waitFor(f => f?.type === 'subscribed' && f.ref === topic, 3000)).not.toBeNull();
					client.send({ type: 'check-policy-value', topic, lane, deferred });
					const report = await client.waitFor(f => f?.event === 'checked' && f.data.topic === topic, 3000);
					expect(report?.parsed.data).toEqual({
						topic, dataRejected: true, seqRejected: ['publishGame', 'sendWireBatch'].includes(lane) ? null : true,
						callsAtReturn: 1, totalCalls: 1
					});
					const targeted = lane === 'sendWire' || lane === 'sendWireBatch';
					// Ordinary Vite publications carry no sequence. The game lane
					// has its own room counter on every surface.
					const stamped = surface !== 'Vite' || lane === 'publishGame';
					const events = client.frames.map(raw => JSON.parse(raw)).filter(f => f.topic === topic && typeof f.event === 'string' && f.event !== 'trigger');
					expect(events.map(f => [f.event, f.data, f.seq])).toEqual([
						['accepted', { value: 'at-call' }, stamped && !targeted ? 1 : undefined],
						['next', null, stamped ? (targeted ? 1 : 2) : undefined]
					]);
				} finally { client.close(); }
			});
		}
	});
}

it('reinitializes delivery authorization for init-only Vite handler reloads', async () => {
	const lifecycle = [];
	const hooks = {
		message(ws, { platform }) { platform.send(ws, 'reload', 'opened'); },
		shutdown() { lifecycle.push('shutdown'); }
	};
	const dev = await bootViteDev({ handler: hooks });
	const origin = 'http://127.0.0.1:' + dev.port;
	const clients = [];
	async function connect() {
		const client = await connectRealClient('ws://127.0.0.1:' + dev.port + '/ws', { headers: { origin } });
		clients.push(client);
		client.closeCode = null;
		client.ws.once('close', (code) => { client.closeCode = code; });
		client.send({ type: 'probe-delivery' });
		return client;
	}
	const opened = (client) => client.waitFor((frame) => frame?.event === 'opened', 3000);
	try {
		const initial = await connect();
		expect(await opened(initial)).not.toBeNull();
		hooks.init = ({ platform }) => {
			lifecycle.push('deny init');
			platform.authorizeDelivery(() => false);
		};
		dev.reloadHandler();
		await expect.poll(() => initial.closeCode).toBe(1012);
		const denied = await connect();
		await expect.poll(() => denied.closeCode).toBe(1013);
		expect(denied.frames.some((raw) => raw.includes('"opened"'))).toBe(false);

		let decisions = 0;
		hooks.init = ({ platform }) => {
			lifecycle.push('allow init');
			platform.authorizeDelivery(() => { decisions++; return true; });
		};
		dev.reloadHandler();
		const allowed = await connect();
		expect(await opened(allowed)).not.toBeNull();
		expect(decisions).toBe(1);
		delete hooks.init;
		dev.reloadHandler();
		await expect.poll(() => allowed.closeCode).toBe(1012);
		const unarmed = await connect();
		expect(await opened(unarmed)).not.toBeNull();
		expect(decisions).toBe(1);
		expect(lifecycle).toEqual(['shutdown', 'deny init', 'shutdown', 'allow init', 'shutdown']);
	} finally {
		for (const client of clients) client.close();
		await dev.close();
	}
});
