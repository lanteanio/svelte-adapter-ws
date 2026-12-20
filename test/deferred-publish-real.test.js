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
		expect(report.attributes).toEqual({ path: expect.any(String), errorId: 'ADAPTER-ERR-THROTTLE-PUBLISH' });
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
