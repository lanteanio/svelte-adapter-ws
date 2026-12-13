import { once } from 'node:events';
import { WebSocket } from 'ws';
import { expect, it } from 'vitest';
import { createGroup } from '../src/plugins/groups/server.js';
import { createTestServer } from '../src/testing.js';

async function connected(run) {
	const sockets = [];
	const clients = [];
	const server = await createTestServer({ handler: { open(ws) { sockets.push(ws); } } });
	try {
		const connect = async () => {
			const ws = new WebSocket(server.wsUrl);
			const frames = [];
			clients.push(ws);
			ws.on('message', (data, binary) => {
				if (!binary) frames.push(JSON.parse(data.toString()));
			});
			await once(ws, 'open');
			return { ws, frames, socket: sockets.at(-1) };
		};
		await run(server.platform, connect);
	} finally {
		for (const client of clients) client.terminate();
		await server.close();
	}
}

async function advertiseCompact(peer, ref) {
	peer.ws.send(JSON.stringify({ type: 'hello', caps: ['game.fanout:1'] }));
	peer.ws.send(JSON.stringify({ type: 'subscribe', topic: 'other-game-room', ref }));
	await expect.poll(() => peer.frames.some(frame => frame.type === 'subscribed' && frame.ref === ref)).toBe(true);
}

async function receivedThroughBarrier(platform, peer) {
	platform.send(peer.socket, 'probe', 'barrier', null);
	await expect.poll(() => peer.frames.some(frame => frame.topic === 'probe' && frame.event === 'barrier')).toBe(true);
}

it('delivers a deferred game publication to a member who joins during authorization', async () => {
	await connected(async (platform, connect) => {
		const first = await connect();
		const joiner = await connect();
		for (let ref = 1; ref <= 3; ref++) await advertiseCompact(await connect(), ref);
		const group = createGroup('deferred-game-members');
		const topic = '__group:' + group.name;
		try {
			expect(group.join(first.socket, platform)).toBe(true);
			const data = { moved: true };
			let deferred;
			let joined;
			platform.authorizeDelivery((socket, frame) => {
				if (socket === first.socket && frame.topic === 'probe' && frame.event === 'authorize') {
					deferred = platform.publishGame(null, topic, 'move', data);
					joined = group.join(joiner.socket, platform);
				}
				return true;
			});
			platform.send(first.socket, 'probe', 'authorize', null);
			expect(deferred).toEqual({ seq: null, delivered: 0 });
			expect(joined).toBe(true);
			const move = { topic, event: 'move', seq: 1, epoch: platform.topicEpoch(topic), data };
			await receivedThroughBarrier(platform, first);
			await receivedThroughBarrier(platform, joiner);
			expect(first.frames.filter(frame => frame.event === 'move')).toEqual([move]);
			expect(joiner.frames.filter(frame => frame.event === 'move')).toEqual([move]);
		} finally {
			group.close(platform);
		}
	});
});

it.each([0, 3])('uses actual topic membership with %i compact peers in other rooms', async (compactPeers) => {
	await connected(async (platform, connect) => {
		const current = await connect();
		const departed = await connect();
		for (let ref = 1; ref <= compactPeers; ref++) await advertiseCompact(await connect(), ref);
		const topic = 'game-native-membership';
		current.socket.subscribe(topic);
		await expect(platform.subscribe(departed.socket, topic)).resolves.toBeNull();
		departed.socket.unsubscribe(topic);
		expect(platform.publishGame(null, topic, 'move', 3)).toEqual({ seq: 1, delivered: 1 });
		await receivedThroughBarrier(platform, current);
		await receivedThroughBarrier(platform, departed);
		expect(current.frames.filter(frame => frame.event === 'move')).toEqual([{ topic, event: 'move', seq: 1, epoch: platform.topicEpoch(topic), data: 3 }]);
		expect(departed.frames.filter(frame => frame.event === 'move')).toEqual([]);
	});
});
