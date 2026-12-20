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
			received = frame.kind;
			server.receiveBatch(frame);
		} });
	}, 60000);
	afterEach(async () => { await server.disconnect(); });
	afterAll(async () => {
		await origin?.close();
		await server?.stop();
	});

	// Use a direct send on the same connection to bound the complete set of frames.
	async function deliveries(peer) {
		server.platform.send(peer.socket, 'control', 'end', null);
		expect(await peer.waitFor(f => f.event === 'end', 5000)).not.toBeNull();
		return peer.frames.map(raw => JSON.parse(raw)).filter(f => f.type === 'batch' || f.event === 'update');
	}

	describe.each(['local', 'relayed'])('%s', (route) => {
		function publish(messages) {
			if (route === 'local') return server.platform.publishBatched(messages);
			received = null;
			origin.platform.publishBatched(messages);
			expect(received).toBe('publishBatched');
		}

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
			expect(await deliveries(hoist)).toMatchObject([{ type: 'batch', topic: 'one', events: [{ data: 0 }] }]);
		});
	});
});
