import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { WebSocket } from 'ws';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WS_LEASE } from '../src/runtime/utils/ws-symbols.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const REQUEST = JSON.stringify({ type: 'request-n', n: 256, queued: 128 });

/** A client that asked for flow control and holds its first window. */
async function connectLease(url) {
	const ws = new WebSocket(url);
	onTestFinished(() => ws.terminate());
	const grants = [];
	ws.on('message', (data, binary) => {
		if (binary) return;
		const frame = JSON.parse(data.toString());
		if (frame.type === 'lease') grants.push(frame);
	});
	await once(ws, 'open');
	ws.send(JSON.stringify({ type: 'hello', caps: ['lease'] }));
	await expect.poll(() => grants.length).toBe(1);
	return {
		ws,
		grants,
		async report(...depths) {
			const expected = grants.length + depths.length;
			for (const queued of depths) ws.send(JSON.stringify({ type: 'request-n', n: 256, queued }));
			await expect.poll(() => grants.length).toBe(expected);
		}
	};
}

async function bootProduction(options = {}) {
	const payload = buildRuntime({
		native: true,
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, ...options }) }
	});
	onTestFinished(() => payload.cleanup());
	const server = await bootRuntime(payload);
	onTestFinished(() => server.close());
	return {
		url: server.origin.replace('http:', 'ws:') + '/ws',
		load: file => import(pathToFileURL(join(payload.dir, 'handler', file)).href)
	};
}

describe('one connection\'s part in worker pressure', () => {
	it('counts one peak per live connection in each sample', async () => {
		const { url, load } = await bootProduction();
		const { counters, wsConnections } = await load('state.js');
		const { stopPressureSampler, samplePressureOnce, normalizePressureThresholds } = await load('pressure.js');
		// Advance the real sampler explicitly so each group of frames shares a tick.
		stopPressureSampler();
		const sample = () => samplePressureOnce(normalizePressureThresholds());

		const a = await connectLease(url);
		const b = await connectLease(url);
		await a.report(64, 128, 128, 0, 'abc');
		expect(counters.leaseSaturationWindowSum).toBe(0.5);
		expect(counters.leaseSaturationPeak).toBe(0);
		sample();
		// One half-full queue over two connections, then the sampler's half-life.
		expect(counters.leaseSaturationPeak).toBe(0.125);
		expect(counters.leaseSaturationWindowSum).toBe(0);

		await a.report(512, 512);
		await b.report(64);
		expect(counters.leaseSaturationWindowSum).toBe(1.25);
		a.ws.close();
		await expect.poll(() => wsConnections.size).toBe(1);
		expect(counters.leaseSaturationWindowSum).toBe(0.25);
		sample();
		expect(counters.leaseSaturationPeak).toBe(0.125);
		await b.report(0, undefined, -1);
		sample();
		expect(counters.leaseSaturationPeak).toBe(0.0625);
	}, 30000);

	it('narrows only the window of the connection that holds many topics', async () => {
		const { url, load } = await bootProduction();
		const { counters, wsConnections } = await load('state.js');
		const { platform } = await load('platform.js');
		const light = await connectLease(url);
		for (let i = 0; i < 6; i++) await connectLease(url);
		const before = new Set(wsConnections);
		const heavy = await connectLease(url);
		const [heavySocket] = [...wsConnections].filter(ws => !before.has(ws));
		for (let i = 0; i < 240; i++) await platform.subscribe(heavySocket, 'topic-' + i);
		expect(counters.totalSubscriptions).toBe(240);
		expect(counters.excessSubscriptions).toBe(140);

		await light.report(0);
		await heavy.report(0);
		expect(light.grants.at(-1).count).toBe(256);
		expect(heavy.grants.at(-1).count).toBeLessThan(64);

		heavy.ws.close();
		await expect.poll(() => wsConnections.size).toBe(7);
		expect(counters.totalSubscriptions).toBe(0);
		expect(counters.excessSubscriptions).toBe(0);
	}, 30000);
});

const maxBackpressure = 125;

const surfaces = {
	async production() {
		const { url, load } = await bootProduction({ maxBackpressure });
		const { wsConnections } = await load('state.js');
		return { url, peer: () => [...wsConnections][0] };
	},
	async createTestServer() {
		const { createTestServer } = await import('../src/testing.js');
		let peer;
		const server = await createTestServer({ maxBackpressure, handler: { open(ws) { peer = ws; } } });
		onTestFinished(() => server.close());
		return { url: server.wsUrl, platform: server.platform, peer: () => peer };
	}
};

// Hold real transport writes until the grant is attempted. This keeps the
// bound independent of the operating system's TCP send and receive windows.
function holdWrites(peer) {
	const socket = peer._raw._socket;
	socket.cork();
	onTestFinished(() => { if (socket.writableCorked) socket.uncork(); });
	return () => socket.uncork();
}

it.each(Object.keys(surfaces))('sends a window refused behind automatic pongs once they are written on %s', async surface => {
	const { url, peer } = await surfaces[surface]();
	const { ws, grants } = await connectLease(url);
	const slot = peer().getUserData()[WS_LEASE];
	const release = holdWrites(peer());
	// The transport itself replies to pings, so no adapter write callback
	// will run when these bytes finish draining.
	ws.ping(Buffer.alloc(maxBackpressure));
	ws.send(REQUEST);
	await expect.poll(() => slot.regrant).toBe(true);
	expect(grants.length).toBe(1);
	release();
	await expect.poll(() => grants.length).toBe(2);
	expect(slot.regrant).toBe(false);
}, 30000);

it('does not send a window again that a simulated drop swallowed', async () => {
	const { url, peer, platform } = await surfaces.createTestServer();
	const { ws, grants, report } = await connectLease(url);
	const release = holdWrites(peer());
	peer().send(new Uint8Array(maxBackpressure), true);
	platform.__chaos({ scenario: 'drop-outbound', dropRate: 1 });
	ws.send(REQUEST);
	await expect.poll(() => peer().getUserData()[WS_LEASE].saturation).toBe(0.5);
	expect(peer().getUserData()[WS_LEASE].regrant).toBe(false);
	platform.__chaos(null);
	release();
	await expect.poll(() => peer()._raw.bufferedAmount).toBe(0);
	await report(0);
	expect(grants.length).toBe(2);
}, 30000);
