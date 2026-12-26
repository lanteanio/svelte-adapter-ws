import { execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { expect, it, onTestFinished } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { setOperationalEventSink } from '../src/observability.js';
import { createCursor } from '../src/plugins/cursor/server.js';
import { throttle, debounce } from '../src/plugins/throttle/server.js';

async function listen(topics, clients = 1) {
	const peers = [];
	const server = await createTestServer({
		authorizeWireSubscribe: false,
		handler: { open(ws) {
			peers.push(ws);
			for (const topic of topics) ws.subscribe(topic);
		} }
	});
	onTestFinished(() => server.close());
	const frames = [];
	for (let i = 0; i < clients; i++) {
		const client = new WebSocket(server.wsUrl);
		onTestFinished(() => client.terminate());
		if (i === 0) client.on('message', data => frames.push(JSON.parse(data.toString())));
		await once(client, 'open');
	}
	return { platform: server.platform, peers, frames };
}

it('delivers later updates even when the operational event sink throws', async () => {
	const { platform, frames } = await listen(['throttled', 'debounced', 'healthy']);
	const reports = [];
	onTestFinished(setOperationalEventSink(event => {
		if (event.component !== 'plugins.throttle') return;
		reports.push(event);
		throw new Error('sink unavailable');
	}));
	const t = throttle(15);
	const d = debounce(15);
	const cap = debounce(15, { maxTopics: 1 });
	onTestFinished(() => { t.cancel(); d.cancel(); cap.cancel(); });

	const pending = { n: 1 };
	t.publish(platform, 'throttled', 'tick', 0);
	t.publish(platform, 'throttled', 'tick', pending);
	d.publish(platform, 'debounced', 'tick', pending);
	cap.publish(platform, 'evicted', 'tick', pending);
	pending.n = 1n;
	cap.publish(platform, 'healthy', 'tick', 2);
	await expect.poll(() => reports.length).toBe(3);
	t.publish(platform, 'throttled', 'tick', 3);
	d.publish(platform, 'debounced', 'tick', 4);
	const received = () => frames.filter(f => f.event === 'tick').map(f => f.data).sort();
	await expect.poll(received).toEqual([0, 2, 3, 4]);
	expect(reports.map(r => r.attributes.path).sort()).toEqual(['debounce', 'eviction', 'throttle']);
	for (const report of reports) {
		expect(report.source).toBe('svelte-adapter-ws');
		expect(report.message).toBe('A deferred publish failed.');
		expect(report.attributes).toEqual({ path: expect.any(String), errorId: 'ADAPTER-ERR-THROTTLE-PUBLISH', error: expect.objectContaining({ name: 'TypeError' }) });
	}
});

it.each([1, 9])('keeps sending cursor updates across a failed tick with maxMovers %i', async maxMovers => {
	const { platform, peers: [a, b], frames } = await listen(['__cursor:room', '__cursor:other'], 2);
	const cursor = createCursor({ throttle: 0, topicThrottle: 15, binary: false, maxMovers });
	onTestFinished(() => cursor.clear());
	expect(() => cursor.update(a, 'bad"room', { x: 0 }, platform)).toThrow();
	let attempts = 0;
	const pending = { x: 1 };
	cursor.update(a, 'room', pending, platform);
	cursor.update(b, 'room', { x: 2 }, platform);
	cursor.update(a, 'other', { x: 3 }, platform);
	pending.toJSON = () => { attempts++; return { x: 1n }; };
	const positions = () => frames.filter(f => f.event === 'update').map(f => f.data.data.x).sort();
	const expected = maxMovers === 1 ? [2, 3] : [3];
	await expect.poll(positions).toEqual(expected);
	cursor.update(a, 'room', { x: 4 }, platform);
	await expect.poll(positions).toEqual([...expected, 4]);
	expect(attempts).toBe(1);
});

/** Every position the client received, from single and bulk frames. */
function sentPositions(frames) {
	return frames.flatMap(f => f.event === 'update' ? [f.data] : f.event === 'bulk' ? f.data : [])
		.map(mover => mover.data.x).sort((x, y) => x - y);
}

// update() serializes the data once to check its size, so the hooks are added after it.
it.each([1, 9])('delivers an update made while a tick is serialized, with maxMovers %i', async maxMovers => {
	const { platform, peers: [a, b], frames } = await listen(['__cursor:room'], 2);
	const cursor = createCursor({ throttle: 0, topicThrottle: 15, binary: false, maxMovers });
	onTestFinished(() => cursor.clear());
	for (const [ws, x] of [[a, 1], [b, 2]]) {
		const data = { x };
		cursor.update(ws, 'room', data, platform);
		data.toJSON = () => {
			delete data.toJSON;
			cursor.update(ws, 'room', { x: x + 10 }, platform);
			return { x };
		};
	}
	await expect.poll(() => sentPositions(frames)).toEqual([1, 2, 11, 12]);
	// With maxMovers 1 the last mover is alone in its tick.
	const last = { x: 3 };
	cursor.update(a, 'room', last, platform);
	last.toJSON = () => {
		delete last.toJSON;
		cursor.update(a, 'room', { x: 13 }, platform);
		return { x: 3 };
	};
	await expect.poll(() => sentPositions(frames)).toEqual([1, 2, 3, 11, 12, 13]);
	expect(cursor.stats().dirtyTopicsCurrent).toBe(0);
});

it.each([1, 9])('sends a position again after its tick failed, with maxMovers %i', async maxMovers => {
	const { platform, peers: [a, b], frames } = await listen(['__cursor:room'], 2);
	const cursor = createCursor({ throttle: 0, topicThrottle: 15, minMove: 5, binary: false, maxMovers });
	onTestFinished(() => cursor.clear());
	const move = (ws, x) => {
		const data = { x, y: 0 };
		cursor.update(ws, 'room', data, platform);
		return data;
	};
	move(a, 0);
	move(b, 100);
	await expect.poll(() => sentPositions(frames)).toEqual([0, 100]);
	let failures = 0;
	const failing = move(a, 10);
	failing.toJSON = () => { failures++; throw new Error('not serializable'); };
	move(b, 110);
	await expect.poll(() => failures).toBe(1);
	move(a, 10);
	move(b, 110);
	await expect.poll(() => sentPositions(frames)).toEqual([0, 10, 100, 110]);
	expect(failures).toBe(1);
});

it('sends the place a mover stopped at after the tick that carried it failed', async () => {
	const { platform, peers: [ws], frames } = await listen(['__cursor:room']);
	const cursor = createCursor({ throttle: 0, topicThrottle: 15, minMove: 5, binary: false });
	onTestFinished(() => cursor.clear());
	cursor.update(ws, 'room', { x: 0, y: 0 }, platform);
	await expect.poll(() => sentPositions(frames)).toEqual([0]);
	let failures = 0;
	const failing = { x: 10, y: 0 };
	cursor.update(ws, 'room', failing, platform);
	failing.toJSON = () => { failures++; throw new Error('not serializable'); };
	// Within minMove of the queued position, so only the settle timer is left to send it.
	cursor.update(ws, 'room', { x: 10, y: 0 }, platform);
	expect(cursor.stats().jitterDropped).toBe(1);
	await expect.poll(() => sentPositions(frames)).toEqual([0, 10]);
	expect(failures).toBe(1);
});

// A separate process ensures an exception escaping a real timer fails the test.
it.each([['trailing', 20], ['settle', 1]])('recovers after a failed cursor %s timer', (_timer, x) => {
	const output = execFileSync(process.execPath, ['--input-type=module', '-e', `
		import { once } from 'node:events';
		import { setTimeout as delay } from 'node:timers/promises';
		import assert from 'node:assert/strict';
		import { WebSocket } from 'ws';
		import { createTestServer } from './src/testing.js';
		import { createCursor } from './src/plugins/cursor/server.js';

		let peer;
		const server = await createTestServer({
			authorizeWireSubscribe: false,
			handler: { open(ws) { peer = ws; ws.subscribe('__cursor:room'); } }
		});
		const cursor = createCursor({ throttle: 100, topicThrottle: 0, minMove: 5, binary: false, position: p => p });
		const client = new WebSocket(server.wsUrl);
		const moves = [];
		client.on('message', data => {
			const frame = JSON.parse(data.toString());
			if (frame.event === 'update') moves.push(frame.data.data.x);
		});
		try {
			await once(client, 'open');
			await delay(110);
			const move = data => cursor.update(peer, 'room', data, server.platform);
			const x = Number(process.argv[1]);
			const pending = { x, y: x };
			let reads = 0;
			move({ x: 0, y: 0 });
			move(pending);
			Object.defineProperty(pending, 'x', { get() { reads++; throw new Error('position unavailable'); } });
			for (let i = 0; i < 200 && !reads; i++) await delay(10);
			assert.equal(reads, 1);
			move({ x, y: x });
			for (let i = 0; i < 200 && moves.length < 2; i++) await delay(10);
			assert.deepEqual(moves, [0, x]);
			assert.equal(reads, 1);
			console.log('delivered');
		} finally {
			cursor.clear();
			client.terminate();
			await server.close();
		}
	`, String(x)], { cwd: new URL('../', import.meta.url), encoding: 'utf8', timeout: 10000 });
	expect(output.trim()).toBe('delivered');
}, 15000);
