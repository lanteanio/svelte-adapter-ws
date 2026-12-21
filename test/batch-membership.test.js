import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { startWireSurface } from './helpers/wire-lanes.js';

const topics = ['one', 'two', 'three'];
const events = topics.map((topic, i) => ({ topic, event: 'update', data: i }));
const caps = ['batch'];

describe.each(['production', 'createTestServer'])('%s topic delivery', (surface) => {
	let server;
	let origin;
	let received;
	beforeAll(async () => {
		server = await startWireSurface(surface);
		origin = await createTestServer({ __onPublish(frame) {
			received = frame;
		} });
	}, 60000);
	afterEach(async () => { await server.disconnect(); });
	afterAll(async () => {
		await origin?.close();
		await server?.stop();
	});

	// Use a direct send on the same connection to bound the complete set of frames.
	async function deliveries(peer, receiver = server) {
		receiver.platform.send(peer.socket, 'control', 'end', null);
		expect(await peer.waitFor(f => f.event === 'end', 5000)).not.toBeNull();
		return peer.frames.map(raw => JSON.parse(raw)).filter(f => f.type === 'batch' || f.event === 'update');
	}

	it('uses memberships after serialization without preparing an event twice', async () => {
		const peer = await server.connect(topics, caps);
		let calls = 0;
		const commits = [];
		const data = { toJSON() {
			calls++;
			peer.socket.unsubscribe('one');
			return 0;
		} };
		server.platform.publishBatched([{ ...events[0], data }, ...events.slice(1)], {
			onCommit: entry => commits.push(entry.topic)
		});
		expect(calls).toBe(1);
		expect(commits).toEqual(topics);
		expect(await deliveries(peer)).toMatchObject(events.slice(1));
	});

	it('keeps event destinations and commit arguments stable during serialization', async () => {
		const first = await server.connect(['one'], caps);
		const other = await server.connect(['two'], caps);
		const later = { topic: 'one', event: 'update', data: 2 };
		const commits = [];
		const data = { toJSON() {
			Object.assign(later, { topic: 'two', event: 'changed', data: 3 });
			return 1;
		} };
		server.platform.publishBatched([{ topic: 'one', event: 'update', data }, later], {
			onCommit: entry => commits.push(entry)
		});
		const second = { topic: 'one', event: 'update', data: 2 };
		expect(commits[1]).toMatchObject(second);
		expect(await deliveries(first)).toMatchObject([{ type: 'batch', events: [
			{ topic: 'one', event: 'update', data: 1 }, second
		] }]);
		expect(await deliveries(other)).toEqual([]);
	});

	it('lets commit callbacks reuse the caller array', async () => {
		const peer = await server.connect(topics, caps);
		const input = events.slice();
		const commits = [];
		server.platform.publishBatched(input, { onCommit(entry) {
			input.length = 0;
			commits.push(entry.topic);
		} });
		expect(commits).toEqual(topics);
		expect(await deliveries(peer)).toMatchObject([{ type: 'batch', events }]);
	});

	describe.each(['local', 'relayed'])('%s', (route) => {
		function publish(messages, receiver = server) {
			if (route === 'local') return receiver.platform.publishBatched(messages);
			received = null;
			origin.platform.publishBatched(messages);
			expect(received?.kind).toBe('publishBatched');
			receiver.receiveBatch(received);
		}

		it('ignores a socket that disconnected before publication', async () => {
			const departing = await server.connect(topics, caps);
			const remaining = await server.connect(topics, caps);
			departing.close();
			await expect.poll(() => server.sockets().includes(departing.socket)).toBe(false);
			publish(events);
			expect(await deliveries(remaining)).toMatchObject([{ type: 'batch', events }]);
		});

		it('delivers each event only to its own subscribers', async () => {
			const peers = [];
			for (const topic of topics) {
				const peer = await server.connect(['control'], caps);
				peer.socket.subscribe(topic);
				peers.push(peer);
			}
			publish(events);
			for (const [i, peer] of peers.entries()) {
				expect(await deliveries(peer)).toMatchObject([events[i]]);
			}
		});

		it('splits the events when a direct subscriber holds only the first topic', async () => {
			const all = await server.connect(topics, caps);
			const one = await server.connect(['control'], caps);
			one.socket.subscribe('one');
			publish(events);
			expect(await deliveries(one)).toMatchObject([events[0]]);
			expect(await deliveries(all)).toMatchObject(events);
		});

		it('distinguishes different members with equal topic counts', async () => {
			const first = await server.connect(topics, caps);
			const other = await server.connect(['control'], caps);
			for (const topic of topics.slice(1)) {
				first.socket.unsubscribe(topic);
				other.socket.subscribe(topic);
			}
			publish(events);
			expect(await deliveries(first)).toMatchObject([events[0]]);
			expect(await deliveries(other)).toMatchObject(events.slice(1));
		});

		it('checks capabilities including clients without a hello', async () => {
			const plain = await server.connect(['control']);
			plain.socket.subscribe('one');
			publish([events[0]]);
			expect(await deliveries(plain)).toMatchObject([events[0]]);
		});

		it('checks the next recipient after a policy changes its membership', async () => {
			const receiver = await startWireSurface(surface);
			try {
				const first = await receiver.connect(topics, caps);
				const other = await receiver.connect(topics, caps);
				let changed = false;
				receiver.platform.authorizeDelivery(ws => {
					if (ws === first.socket && !changed) {
						changed = true;
						other.socket.unsubscribe('one');
					}
					return true;
				});
				publish(events, receiver);
				expect(changed).toBe(true);
				expect(await deliveries(first, receiver)).toMatchObject([{ type: 'batch', events }]);
				expect(await deliveries(other, receiver)).toMatchObject(events.slice(1));
			} finally {
				await receiver.stop();
			}
		});

		it('uses a single frame when the same clients hold every topic', async () => {
			const direct = await server.connect(['control'], caps);
			const tracked = await server.connect(topics, caps);
			for (const topic of topics) direct.socket.subscribe(topic);
			publish(events);
			for (const peer of [direct, tracked]) {
				expect(await deliveries(peer)).toMatchObject([{ type: 'batch', events }]);
			}
		});

		it('hoists the topic only for peers that negotiated it', async () => {
			const plain = await server.connect(['control'], caps);
			const hoist = await server.connect(['control'], ['batch', 'batch.hoist:1']);
			for (const peer of [plain, hoist]) peer.socket.subscribe('one');
			publish([events[0]]);
			expect(await deliveries(plain)).toMatchObject([{ type: 'batch', events: [events[0]] }]);
			const frames = await deliveries(hoist);
			expect(frames).toMatchObject([{ type: 'batch', topic: 'one', events: [{ data: 0 }] }]);
			const item = frames[0].events[0];
			expect(item).not.toHaveProperty('topic');
			expect(item.event ?? frames[0].event).toBe('update');
		});
	});
});
