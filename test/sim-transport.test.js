import { AsyncLocalStorage } from 'node:async_hooks';
import { Writable } from 'node:stream';
import { afterEach, beforeEach, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { createReplay } from '../src/plugins/replay/server.js';
import { getRuntimeEnv, setRuntimeEnv, resetRuntimeEnv } from '../src/runtime/runtime.js';
import { resetProcessEpoch, resetTopicEpochs } from '../src/runtime/utils/epoch.js';
import { createInMemoryApp, createInMemoryUwsHelpers } from '../src/runtime/sim-inmemory.js';
import { createClusterBus, createClusterRelay, checkStateConvergence } from '../src/runtime/sim-cluster.js';
import { createScheduler, createSeededRng, createFaultEngine } from '../src/runtime/sim-core.js';

let scheduler, faultEngine;
const servers = [];
async function advance() {
	expect(await scheduler.run({ maxSteps: 1000 })).toBeLessThan(1000);
	expect(scheduler.uncaught).toEqual([]);
	expect(scheduler.pending()).toBe(0);
}
const updates = client => client.json().filter(f => f.event === 'update').map(f => f.data);

beforeEach(() => {
	scheduler = createScheduler();
	const rng = createSeededRng(43);
	faultEngine = createFaultEngine({ rng, faults: { delayMs: 2 } });
	setRuntimeEnv(scheduler.buildEnv(rng), { force: true });
	resetProcessEpoch();
	resetTopicEpochs();
});

afterEach(async () => {
	try {
		const closing = servers.splice(0).map(server => server.close());
		await advance();
		await Promise.all(closing);
	} finally {
		resetProcessEpoch();
		resetTopicEpochs();
		resetRuntimeEnv();
	}
});

async function start(app, handler, relay) {
	const server = await createTestServer({
		handler, __app: app, __uws: createInMemoryUwsHelpers(app), __onPublish: relay?.onPublish
	});
	servers.push(server);
	return server.platform;
}

it('charges a simulated reader once whether the excluded sender is open or closing', async () => {
	const app = createInMemoryApp({ scheduler, faultEngine });
	const wire = { capability: 'egress-test', schemaVersion: 1, encode: () => null };
	let sender;
	const server = await createTestServer({
		__app: app, __uws: createInMemoryUwsHelpers(app),
		egress: { windowMs: 60000, topic: { deliveries: 1 } },
		handler: {
			open(ws) { sender ??= ws; },
			close(ws) { if (ws === sender) publish('leaving'); }
		}
	});
	servers.push(server);
	function publish(topic) {
		for (const value of [1, 2]) server.platform.publishWire(topic, 'update', value, wire, { excludeWs: sender });
	}
	const first = app.connect();
	await advance();
	const reader = app.connect();
	await advance();
	for (const client of [first, reader]) {
		for (const topic of ['active', 'leaving']) client.send({ type: 'subscribe', topic });
	}
	await advance();
	publish('active');
	await advance();
	expect(updates(first)).toEqual([]);
	expect(updates(reader)).toEqual([1]);
	first.close();
	await advance();
	expect(updates(reader)).toEqual([1, 1]);
});

it('holds a simulated connection permit until close', async () => {
	const app = createInMemoryApp({ scheduler, faultEngine });
	servers.push(await createTestServer({
		__app: app, __uws: createInMemoryUwsHelpers(app),
		upgradeAdmission: { maxConnections: 1 }
	}));
	const first = app.connect();
	expect(first.state).toBe('open');
	expect(app.connect().rejection?.status).toMatch(/^503/);
	first.close();
	expect(app.connect().state).toBe('open');
});

it('keeps an immediate setup close final and releases only that permit', async () => {
	const app = createInMemoryApp({ scheduler, faultEngine });
	const server = await createTestServer({
		__app: app, __uws: createInMemoryUwsHelpers(app),
		upgradeAdmission: { maxConnections: 2 }
	});
	servers.push(server);
	const first = app.connect();
	Object.defineProperty(server.platform, 'requestId', { value: 'fixed', configurable: true });
	const failed = app.connect();
	delete server.platform.requestId;
	expect(failed.closeInfo).toEqual({ code: 1011, reason: 'Connection setup failed' });
	expect(failed.state).toBe('closed');
	expect(failed.send({ type: 'ping' })).toBe(false);
	expect(first.state).toBe('open');
	expect(app.connect().state).toBe('open');
	expect(app.connect().rejection?.status).toMatch(/^503/);
});

it('cancels a pending upgrade when the client closes before acceptance', async () => {
	const app = createInMemoryApp({ scheduler, faultEngine });
	const server = await createTestServer({
		__app: app, __uws: createInMemoryUwsHelpers(app),
		upgradeAdmission: { maxConnections: 1 },
		handler: { async upgrade() { return {}; } }
	});
	servers.push(server);
	const cancelled = app.connect();
	cancelled.close();
	await advance();
	expect(cancelled.state).toBe('closed');
	expect(cancelled.serverWs).toBeNull();
	const next = app.connect();
	await advance();
	expect(next.state).toBe('open');
	expect(server.platform.connections).toBe(1);
});

it('delivers an attribution refusal even if the resolver freezes its input', async () => {
	const app = createInMemoryApp({ scheduler, faultEngine });
	const server = await createTestServer({
		__app: app, __uws: createInMemoryUwsHelpers(app),
		upgradeAdmission: { maxConnections: 1 },
		handler: {
			upgrade({ requestId }) { return { requestId }; },
			attribution(data) {
				if (data.requestId === 'refuse') {
					Object.freeze(data);
					throw new Error('refused');
				}
				return null;
			}
		}
	});
	servers.push(server);
	const refused = app.connect({ headers: { 'x-request-id': 'refuse' } });
	await advance();
	expect(refused.closeInfo).toEqual({ code: 1008, reason: 'Attribution failed' });
	expect(refused.state).toBe('closed');
	const next = app.connect();
	await advance();
	expect(next.state).toBe('open');
	expect(server.platform.connections).toBe(1);
});

it('coalesces while the simulated link is full and stops draining on disconnect', async () => {
	let peer, drain;
	const app = createInMemoryApp({ scheduler, faultEngine });
	const drains = [];
	const platform = await start({
		...app,
		ws(path, behavior) {
			drain = behavior.drain;
			return app.ws(path, behavior);
		}
	}, {
		subscribe() { return true; },
		open(ws) { peer = ws; },
		drain() { drains.push(scheduler.now()); }
	});
	platform.authorizeDelivery(() => true, { maxPendingBytes: 1 });
	const client = app.connect();
	await advance();
	expect(platform.send(peer, 'feed', 'update', 'clear')).toBe(1);
	await advance();

	// Put a one-frame writable in front of the in-memory connection. Its own
	// drain event wakes the adapter after each virtual transmission.
	const deliver = peer.send.bind(peer);
	const link = new Writable({
		highWaterMark: 1,
		write(bytes, encoding, done) {
			scheduler._scheduleTimer(() => {
				if (client.state === 'open') deliver(bytes.toString());
				done();
			}, 20, [], false);
		}
	});
	// A completed write may wake the adapter after the peer has closed.
	link.on('drain', () => drain(peer));
	let attempts = 0;
	peer.send = text => {
		attempts++;
		if (link.writableNeedDrain) return 2;
		return link.write(text) ? 1 : 0;
	};
	peer.getBufferedAmount = () => link.writableLength;
	const emit = data => platform.sendCoalesced(peer, { key: 'state', topic: 'feed', event: 'update', data });

	const startTime = scheduler.now();
	emit(1);
	emit(2);
	emit(3);
	expect(platform.bufferedAmount(peer)).toBeGreaterThan(0);
	expect(platform.send(peer, 'feed', 'update', 'overflow')).toBe(2);
	expect(updates(client)).toEqual(['clear']);
	await advance();
	expect(updates(client)).toEqual(['clear', 1, 3]);
	expect(drains).toEqual([startTime + 20, startTime + 40]);
	expect(platform.bufferedAmount(peer)).toBe(0);
	emit(4);
	emit(5);
	const sent = attempts;
	client.close();
	await advance();
	expect(attempts).toBe(sent);
	expect(platform.connections).toBe(0);
	expect(updates(client)).toEqual(['clear', 1, 3]);
	expect(drains).toHaveLength(2);
});

it('keeps peer timestamps independent when one worker clock steps backwards', async () => {
	const worker = new AsyncLocalStorage();
	const env = getRuntimeEnv();
	const wallEpoch = () => scheduler.now() + (worker.getStore()?.offset ?? 0);
	setRuntimeEnv({ ...env, clock: { ...env.clock, wallEpoch } }, { force: true });
	const clocks = [{ offset: 100 }, { offset: -50 }];
	const clients = [];
	for (const clock of clocks) {
		// Scope only wall time to the receiving worker. Both links still take 2 ms.
		const app = createInMemoryApp({
			faultEngine,
			scheduler: {
				...scheduler,
				_scheduleTimer: (cb, ...args) => scheduler._scheduleTimer(() => worker.run(clock, cb), ...args)
			}
		});
		await start(app, {});
		clients.push(app.connect());
	}
	await advance();
	const time = scheduler.now();
	for (const client of clients) client.send({ type: 'hello', caps: ['hello.ok:1', 'liveness:1'] });
	await advance();
	expect(clients.map(c => c.json().find(f => f.type === 'hello-ok')?.t)).toEqual([time + 2 + 100, time + 2 - 50]);
	clocks[0].offset -= 5000;
	for (const client of clients) client.send({ type: 'liveness', c: 42 });
	await advance();
	expect(clients.map(c => c.json().at(-1))).toEqual([
		{ type: 'liveness', c: 42, s: time + 6 + 100 - 5000 },
		{ type: 'liveness', c: 42, s: time + 6 - 50 }
	]);
	expect(scheduler.now()).toBe(time + 8);
});

it.each(['retained', 'truncated', 'stale epoch'])('recovers after a one-way relay partition with a %s cursor', async mode => {
	const bus = createClusterBus({ faultEngine });
	// One publisher and two readers use the same replay history.
	const replay = createReplay({ size: mode === 'truncated' ? 1 : 8 });
	const gate = Promise.withResolvers();
	const workers = [];
	try {
		for (let id = 0; id < 3; id++) {
			const app = createInMemoryApp({ scheduler, faultEngine });
			const platform = await start(app, {
				subscribe() { return true; },
				async resume(ws, { lastSeenSeqs, lastSeenEpochs, platform }) {
					replay.replay(ws, 'feed', lastSeenSeqs.feed, platform, undefined, lastSeenEpochs?.feed);
					const covered = replay.seq('feed');
					await gate.promise;
					return covered;
				}
			}, createClusterRelay({ workerId: id, bus }));
			bus.register(id, platform.__relayReceive);
			const client = app.connect();
			workers.push({ app, platform, client });
			await advance();
			client.subscribe('feed');
			await advance();
		}
		const [owner, isolated, healthy] = workers;
		const convergence = reader => checkStateConvergence(
			[owner.client, reader, healthy.client].map((client, id) => ({ id, clients: [{ frames: client.frames() }] }))
		);
		async function publish(data) {
			replay.publish(owner.platform, 'feed', 'update', data);
			await advance();
		}
		await publish('before');
		const cursor = isolated.client.json().find(f => f.event === 'update');
		expect(cursor).toMatchObject({ seq: 1, epoch: expect.any(Number) });
		bus.unregister(1);
		await publish('missed');
		await publish('latest');
		expect(updates(isolated.client)).toEqual(['before']);
		expect(updates(healthy.client)).toEqual(['before', 'missed', 'latest']);

		expect(convergence(isolated.client)).toMatchObject({
			category: 'cluster.state-divergence', context: { workers: [1] }
		});
		isolated.client.close();
		await advance();
		bus.register(1, isolated.platform.__relayReceive);
		const next = isolated.app.connect();
		await advance();
		const epoch = mode === 'stale epoch' ? (cursor.epoch ^ 1) >>> 0 : cursor.epoch;
		next.send({ type: 'subscribe', topic: 'feed', ref: 9, recover: { offset: cursor.seq, epoch } });
		await advance();
		expect(next.json().some(f => f.topic === '__replay:feed')).toBe(true);
		await publish('during');
		expect(next.json().some(f => f.type === 'subscribed' || f.event === 'update')).toBe(false);
		gate.resolve();
		await advance();
		await publish('after');

		expect(convergence(next)).toBeNull();
		const frames = next.json();
		expect(frames.filter(f => f.type === 'subscribed')).toMatchObject([
			{ topic: 'feed', ref: 9, epoch: cursor.epoch }
		]);
		const recovery = frames.filter(f => f.topic === '__replay:feed');
		if (mode === 'stale epoch') {
			expect(recovery).toMatchObject([{ event: 'rehydrate', data: { epoch: cursor.epoch } }]);
		} else {
			const retained = mode === 'retained';
			expect(recovery.slice(0, -1).map(f => [f.event, f.data.seq, f.data.data])).toEqual(
				retained ? [['msg', 2, 'missed'], ['msg', 3, 'latest']] : [['msg', 3, 'latest']]
			);
			expect(recovery.at(-1)).toMatchObject({ event: 'end', data: retained ? null : { truncated: true } });
		}
		expect(frames.filter(f => f.event === 'update')).toMatchObject([
			{ topic: 'feed', seq: 4, epoch: cursor.epoch, data: 'during' },
			{ topic: 'feed', seq: 5, epoch: cursor.epoch, data: 'after' }
		]);
		expect(frames.findIndex(f => f.event === 'update')).toBeLessThan(frames.findIndex(f => f.type === 'subscribed'));
		expect(updates(healthy.client)).toEqual(['before', 'missed', 'latest', 'during', 'after']);
		expect(updates(isolated.client)).toEqual(['before']);
	} finally {
		gate.resolve();
		replay.clear();
	}
});
