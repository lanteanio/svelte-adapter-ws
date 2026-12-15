import { createServer } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createReplay } from '../src/plugins/replay/server.js';
import { createTestServer } from '../src/testing.js';
import { WS_PLATFORM } from '../src/runtime/utils/ws-symbols.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

async function openSocket(url) {
	const ws = new WebSocket(url);
	const frames = [];
	const waiters = [];
	ws.on('message', (raw, isBinary) => {
		if (isBinary) return;
		const parsed = JSON.parse(raw.toString());
		frames.push(parsed);
		for (let i = waiters.length - 1; i >= 0; i--) {
			if (waiters[i].pred(parsed)) {
				const w = waiters.splice(i, 1)[0];
				clearTimeout(w.timer);
				w.resolve(parsed);
			}
		}
	});
	await new Promise((resolve, reject) => {
		ws.once('open', resolve);
		ws.once('error', reject);
	});
	const waitFor = (pred, label, ms = 3000) => {
		const hit = frames.find(pred);
		if (hit) return Promise.resolve(hit);
		return new Promise((resolve, reject) => {
			const timer = setTimeout(() => {
				const idx = waiters.indexOf(entry);
				if (idx !== -1) waiters.splice(idx, 1);
				reject(new Error(`timed out waiting for ${label}; saw ${JSON.stringify(frames)}`));
			}, ms);
			const entry = { pred, resolve, timer };
			waiters.push(entry);
		});
	};
	return { ws, frames, waitFor };
}

describe('stale replay cursor rehydrate payload across server surfaces', () => {
	const cleanups = [];

	afterEach(async () => {
		while (cleanups.length) {
			const fn = cleanups.pop();
			await fn();
		}
	});

	it('sends rehydrate with currentEpoch and optional reqId on production runtime', async () => {
		const replayUrl = JSON.stringify(new URL('../src/plugins/replay/server.js', import.meta.url).href);
		const handlerSource = `
import { createReplay } from ${replayUrl};
const replay = createReplay({ size: 2 });
let ready = false;
export function subscribe() { return true; }
export function open(ws, ctx) {
	if (!ready) {
		ready = true;
		ctx.platform.send(ws, 'news', 'snapshot', replay.read('news', 0));
		replay.publish(ctx.platform, 'news', 'item', 'one');
		replay.publish(ctx.platform, 'news', 'item', 'two');
		replay.publish(ctx.platform, 'news', 'item', 'three');
	}
}
export function message(ws, { data, platform }) {
	const msg = JSON.parse(new TextDecoder().decode(data));
	if (!msg || msg.cmd !== 'replay') return;
	replay.replay(ws, msg.topic, msg.since, platform, msg.reqId, msg.epoch);
}
`;
		const payload = buildRuntime({
			replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
			files: { 'server/ws-handler.js': handlerSource }
		});
		cleanups.push(() => payload.cleanup());
		const booted = await bootRuntime(payload);
		cleanups.push(() => booted.close());

		const client = await openSocket(`ws://127.0.0.1:${booted.port}/ws`);
		cleanups.push(() => { try { client.ws.terminate(); } catch {} });

		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'news', ref: 1 }));
		const ack = await client.waitFor((f) => f.type === 'subscribed' && f.ref === 1, 'subscribed ack');
		const currentEpoch = ack.epoch;
		expect(Number.isInteger(currentEpoch)).toBe(true);
		const snapshot = await client.waitFor((f) => f.event === 'snapshot', 'empty topic snapshot');
		expect(snapshot.data).toMatchObject({ seq: 0, epoch: currentEpoch, events: [] });
		const staleEpoch = (currentEpoch + 1) >>> 0;

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 2, epoch: staleEpoch }));
		const rehNoReq = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'rehydrate' && f.data?.reqId === undefined,
			'rehydrate without reqId'
		);
		expect(rehNoReq.data).toEqual({ epoch: currentEpoch });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 2, epoch: staleEpoch, reqId: 'r-prod' }));
		const rehWithReq = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'rehydrate' && f.data?.reqId === 'r-prod',
			'rehydrate with reqId'
		);
		expect(rehWithReq.data).toEqual({ reqId: 'r-prod', epoch: currentEpoch });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 0, epoch: currentEpoch, reqId: 'r-trunc' }));
		const truncEnd = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'end' && f.data?.reqId === 'r-trunc',
			'same-generation truncated end'
		);
		expect(truncEnd.data).toEqual({ reqId: 'r-trunc', truncated: true });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 2, epoch: currentEpoch, reqId: 'r-ok' }));
		const msg = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'msg' && f.data?.reqId === 'r-ok',
			'valid same-generation replay msg'
		);
		expect(msg.data).toMatchObject({ reqId: 'r-ok', seq: 3, event: 'item', data: 'three' });
		const okEnd = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'end' && f.data?.reqId === 'r-ok',
			'valid same-generation replay end'
		);
		expect(okEnd.data).toEqual({ reqId: 'r-ok' });
	});

	it('sends rehydrate with currentEpoch and optional reqId on createTestServer', async () => {
		const replay = createReplay({ size: 2 });
		const server = await createTestServer({
			handler: {
				subscribe() { return true; },
				message(ws, { data, platform }) {
					const msg = JSON.parse(new TextDecoder().decode(data));
					if (!msg || msg.cmd !== 'replay') return;
					replay.replay(ws, msg.topic, msg.since, platform, msg.reqId, msg.epoch);
				}
			}
		});
		cleanups.push(() => server.close());

		replay.publish(server.platform, 'news', 'item', 'one');
		replay.publish(server.platform, 'news', 'item', 'two');
		replay.publish(server.platform, 'news', 'item', 'three');
		const currentEpoch = replay.currentEpoch('news');
		const staleEpoch = (currentEpoch + 7) >>> 0;

		const client = await openSocket(server.wsUrl);
		cleanups.push(() => { try { client.ws.terminate(); } catch {} });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 2, epoch: staleEpoch }));
		const rehNoReq = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'rehydrate' && f.data?.reqId === undefined,
			'test-server rehydrate without reqId'
		);
		expect(rehNoReq.data).toEqual({ epoch: currentEpoch });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 2, epoch: staleEpoch, reqId: 42 }));
		const rehWithReq = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'rehydrate' && f.data?.reqId === 42,
			'test-server rehydrate with reqId'
		);
		expect(rehWithReq.data).toEqual({ reqId: 42, epoch: currentEpoch });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 0, epoch: currentEpoch, reqId: 43 }));
		const truncEnd = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'end' && f.data?.reqId === 43,
			'test-server truncated end'
		);
		expect(truncEnd.data).toEqual({ reqId: 43, truncated: true });
	});

	it('sends rehydrate with currentEpoch and optional reqId on Vite dev middleware', async () => {
		const mod = await import('../src/vite.js');
		const plugin = mod.default({ allowedOrigins: '*', handler: '/virtual-rehydrate-handler' });
		const httpServer = createServer();
		await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve));
		cleanups.push(() => new Promise((resolve) => httpServer.close(resolve)));
		const port = httpServer.address().port;

		const replay = createReplay({ size: 2 });
		let devPlatform = null;
		const loaded = {
			subscribe() { return true; },
			open(ws, ctx) {
				devPlatform = ctx?.platform ?? ws[WS_PLATFORM];
			},
			message(ws, { data, platform }) {
				const msg = JSON.parse(new TextDecoder().decode(data));
				if (!msg || msg.cmd !== 'replay') return;
				replay.replay(ws, msg.topic, msg.since, platform, msg.reqId, msg.epoch);
			}
		};
		await plugin.configureServer({
			httpServer,
			middlewares: { stack: [], use() {} },
			config: { root: process.cwd(), logger: { warn() {}, info() {}, error() {} }, server: {} },
			async ssrLoadModule() { return { default: loaded, ...loaded }; }
		});

		const client = await openSocket(`ws://127.0.0.1:${port}/ws`);
		cleanups.push(() => { try { client.ws.terminate(); } catch {} });

		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'news', ref: 1 }));
		await client.waitFor((f) => f.type === 'subscribed' && f.ref === 1, 'vite subscribed ack');

		replay.publish(devPlatform, 'news', 'item', 'one');
		replay.publish(devPlatform, 'news', 'item', 'two');
		replay.publish(devPlatform, 'news', 'item', 'three');
		const currentEpoch = replay.currentEpoch('news');
		const staleEpoch = (currentEpoch + 3) >>> 0;

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 2, epoch: staleEpoch }));
		const rehNoReq = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'rehydrate' && f.data?.reqId === undefined,
			'vite rehydrate without reqId'
		);
		expect(rehNoReq.data).toEqual({ epoch: currentEpoch });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 2, epoch: staleEpoch, reqId: 'v-req' }));
		const rehWithReq = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'rehydrate' && f.data?.reqId === 'v-req',
			'vite rehydrate with reqId'
		);
		expect(rehWithReq.data).toEqual({ reqId: 'v-req', epoch: currentEpoch });

		client.ws.send(JSON.stringify({ cmd: 'replay', topic: 'news', since: 0, epoch: currentEpoch, reqId: 'v-trunc' }));
		const truncEnd = await client.waitFor(
			(f) => f.topic === '__replay:news' && f.event === 'end' && f.data?.reqId === 'v-trunc',
			'vite truncated end'
		);
		expect(truncEnd.data).toEqual({ reqId: 'v-trunc', truncated: true });
	});
});
