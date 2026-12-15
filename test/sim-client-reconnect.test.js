import { expect, it, vi } from 'vitest';
import { connect, once } from '../src/client.js';
import { createSmoothAuthority } from '../src/plugins/smooth/server.js';
import { createSmoothChannel } from '../src/plugins/smooth/client.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../src/client-runtime.js';
import { createReplay } from '../src/plugins/replay/server.js';
import { createScheduler, createSeededRng } from '../src/runtime/sim-core.js';
import { createTestServer } from '../src/testing.js';
import { subscribeClockSync } from '../src/client-clock-sync.js';
import { createServerClock } from '../src/plugins/smooth/clock.js';
import { setRuntimeEnv as setServerEnv, resetRuntimeEnv as resetServerEnv } from '../src/runtime/runtime.js';

it('uses monotonic probes when the client and server wall clocks step backwards', async () => {
	const clock = createScheduler({ startEpoch: 0 });
	const browser = clock.buildEnv(createSeededRng('clock'));
	const estimate = createServerClock();
	const samples = [];
	const server = await createTestServer({ handler: {} });
	let connection, stop;
	try {
		let clientBase = 70000, serverBase = 90000;
		browser.clock.now = () => clientBase + clock.now();
		browser.clock.wallEpoch = browser.clock.now;
		setRuntimeEnv(browser, { force: true });
		setServerEnv({ clock: { wallEpoch: () => serverBase + clock.now() } }, { force: true });
		connection = connect({ url: server.wsUrl });
		stop = subscribeClockSync({
			seed(serverT, sent, received) {
				samples.push([serverT, sent, received]);
				estimate.seed(serverT, sent, received);
			}
		});
		const waitFor = count => vi.waitFor(() => expect(samples).toHaveLength(count), { timeout: 2500, interval: 5 });
		await waitFor(1);
		expect(estimate.estServerNow(clock.now())).toBe(90000);
		clientBase -= 5000;
		await clock.advanceTo(100);
		await waitFor(2);
		expect(estimate.estServerNow(clock.now())).toBe(90100);
		serverBase -= 2000;
		await clock.advanceTo(200);
		await waitFor(3);
		expect(samples).toEqual([[90000, 0, 0], [90100, 100, 100], [88200, 200, 200]]);
		expect(estimate.estServerNow(clock.now())).toBe(88200);
	} finally {
		stop?.();
		connection?.close();
		resetRuntimeEnv();
		resetServerEnv();
		await server.close();
	}
	expect(clock.uncaught).toEqual([]);
	expect(clock.pending()).toBe(0);
});

it('corrects the first optimistic command and replays its unacknowledged tail', async () => {
	const clock = createScheduler();
	let queued = false;
	const authority = createSmoothAuthority({
		maxCommandsPerTick: 1,
		apply: (state, move) => ({ x: state.x + Math.min(move.dx, 2) })
	});
	const server = await createTestServer({ handler: {
		message(ws, { data, platform }) {
			const message = JSON.parse(Buffer.from(data).toString());
			if (message.join) {
				const { lastAckedId } = authority.ensure('me', ws, { x: 0 });
				platform.send(ws, 'arena', 'sync', {
					topic: 'arena', you: 'me', t: clock.now(), ack: lastAckedId, states: authority.catalog()
				});
			} else queued = authority.enqueue('me', message.batch, ws);
		}
	} });
	let connection, channel;
	try {
		setRuntimeEnv(clock.buildEnv(createSeededRng('prediction')), { force: true });
		connection = connect({ url: server.wsUrl });
		channel = createSmoothChannel({
			initial: { x: 0 }, mode: 'pull', cmdRate: 0,
			apply: (state, move) => ({ x: state.x + move.dx }),
			transport: {
				async sync() {
					const reply = once('arena', 'sync');
					connection.send({ join: true });
					return (await reply).data;
				},
				sendCommand(batch) { connection.send({ batch }); }
			}
		});
		await vi.waitFor(() => expect(channel.self).toBe('me'));
		const first = channel.command({ dx: 20 });
		const second = channel.command({ dx: -2 });
		expect(channel.predicted).toEqual({ x: 18 });
		channel.sample();
		await vi.waitFor(() => expect(queued).toBe(true));
		for (const [command, remaining] of [[first, 1], [second, 0]]) {
			await clock.advanceTo(clock.now() + 16);
			const { acks } = authority.drain();
			expect(acks).toHaveLength(1);
			const { id, ws, state } = acks[0];
			expect(id).toBe(command);
			server.platform.send(ws, '__smooth:arena', 'ack', { id, state, t: clock.now() });
			await vi.waitFor(() => expect(channel.windowSize).toBe(remaining));
			expect(channel.predicted).toEqual({ x: 0 });
		}
		expect(authority.catalog()).toEqual([{ key: 'me', state: { x: 0 } }]);
	} finally {
		channel?.destroy();
		connection?.close();
		resetRuntimeEnv();
		await server.close();
	}
	expect(clock.uncaught).toEqual([]);
	expect(clock.pending()).toBe(0);
});

// Drive only the browser clock. Await real frames before advancing it, so
// the retry schedule depends on the seed and never on loopback latency.
async function reconnect(seed) {
	const clock = createScheduler();
	const live = [], replayed = [];
	const wait = assertion => vi.waitFor(assertion, { timeout: 2500, interval: 5 });
	const page = Object.assign(new EventTarget(), { hidden: false });
	const replay = createReplay({ size: 16 });
	const received = [];
	const server = await createTestServer({ handler: {
		message(ws, { data }) {
			received.push(JSON.parse(Buffer.from(data).toString()));
		},
		resume(ws, { lastSeenSeqs, lastSeenEpochs, platform }) {
			for (const [topic, since] of Object.entries(lastSeenSeqs)) {
				replay.replay(ws, topic, since, platform, undefined, lastSeenEpochs?.[topic]);
			}
		}
	} });
	const delays = [];
	let connection;
	const cleanups = [];
	try {
		vi.stubGlobal('document', page);
		setRuntimeEnv(clock.buildEnv(createSeededRng(seed)), { force: true });
		connection = connect({ url: server.wsUrl, reconnectInterval: 1000 });
		const states = [];
		let lostAt;
		cleanups.push(connection.status.subscribe(state => {
			states.push(state);
			if (state === 'connecting' && lostAt !== undefined) delays.push(clock.now() - lostAt);
		}));
		cleanups.push(connection.on('feed').subscribe(event => { if (event) live.push(event.data); }));
		cleanups.push(connection.on('__replay:feed').subscribe(event => {
			if (event?.event === 'msg') replayed.push(event.data.data);
		}));
		async function publish(item) {
			await wait(() => expect(server.platform.subscribers('feed')).toBe(1));
			replay.publish(server.platform, 'feed', 'update', item);
			await wait(() => expect(live.at(-1)).toBe(item));
		}
		await publish('first');

		for (const item of ['second', 'third']) {
			page.hidden = true;
			page.dispatchEvent(new Event('visibilitychange'));
			const [peer] = server.wsConnections;
			peer.end(1012, 'restart');
			await wait(() => expect(states.at(-1)).toBe('disconnected'));
			lostAt = clock.now();
			replay.publish(server.platform, 'feed', 'update', 'missed-' + item);
			connection.sendQueued(item);
			await clock.advanceTo(lostAt + 700);
			expect(states.at(-1)).toBe('disconnected');
			await clock.advanceTo(lostAt + 1300);
			await wait(() => expect(replayed.at(-1)).toBe('missed-' + item));
			await wait(() => expect(received.at(-1)).toBe(item));
			await publish(item);
			expect(states.slice(-3)).toEqual(['disconnected', 'connecting', 'suspended']);
			page.hidden = false;
			page.dispatchEvent(new Event('visibilitychange'));
			expect(states.at(-1)).toBe('open');
		}
		expect(replayed).toEqual(['missed-second', 'missed-third']);
		expect(live).toEqual(['first', 'second', 'third']);
		expect(received).toEqual(['second', 'third']);
		expect(delays).toHaveLength(2);
		for (const delay of delays) {
			expect(delay).toBeGreaterThanOrEqual(750);
			expect(delay).toBeLessThanOrEqual(1250);
		}
	} finally {
		for (const stop of cleanups) stop();
		connection?.close();
		// Retire the feed before another client subscribes to this topic.
		replay.clear();
		resetRuntimeEnv();
		vi.unstubAllGlobals();
		await server.close();
	}
	expect(clock.uncaught).toEqual([]);
	expect(clock.pending()).toBe(0);
	return delays;
}

it('replays seeded retries, cursor gaps and queued sends across hidden-tab reconnects', async () => {
	const first = await reconnect('west');
	expect(await reconnect('west')).toEqual(first);
	expect(await reconnect('east')).not.toEqual(first);
});
