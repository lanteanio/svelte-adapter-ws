import { expect, it, vi } from 'vitest';
import { connect } from '../src/client.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../src/client-runtime.js';
import { createReplay } from '../src/plugins/replay/server.js';
import { createScheduler, createSeededRng } from '../src/runtime/sim-core.js';
import { createTestServer } from '../src/testing.js';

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
