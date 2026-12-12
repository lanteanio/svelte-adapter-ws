import { expect } from 'vitest';
import { SMOOTH_CAPABILITY } from '../../src/plugins/smooth/codec.js';

// Count calls on real room members. One JSON-only reader stays in the room
// while binary readers join, receive updates, then disconnect.
export async function measureRoomDelivery(platform, state, connect, barrier, instrument) {
	const topic = 'smooth-decline-scale';
	const peers = [];
	const { codec, counts } = instrument();
	const expected = new Map();
	const open = async caps => {
		const peer = await connect([topic], caps);
		peers.push(peer);
		expected.set(peer, []);
	};
	const remove = async () => {
		const peer = peers.pop();
		peer.client.close();
		await expect.poll(() => state.wsConnections.has(peer.socket)).toBe(false);
	};
	try {
		await open([]);
		for (const size of [2, 8, 24, 3]) {
			while (peers.length < size) await open([SMOOTH_CAPABILITY]);
			while (peers.length > size) await remove();
			let serialized = 0;
			const data = { size, toJSON() { serialized++; return { size }; } };
			const before = counts.canEncode;
			platform.publishWire(topic, 'event', data, codec);
			expect(serialized).toBe(1);
			expect(counts.canEncode - before).toBe(1);
			const defaultOwner = peers[0].socket;
			const override = peers[1].socket;
			platform.publishWireBatch(topic, 'event', [
				{ data: { size: size + 100 } },
				{ data: { size: size + 200 }, excludeWs: override }
			], codec, { excludeWs: defaultOwner });
			expect(counts).toMatchObject({ canEncode: before + 6, encode: 0, onAttach: 0 });
			await Promise.all(peers.map(barrier));
			for (const peer of peers) {
				const values = expected.get(peer);
				values.push(size);
				if (peer.socket !== defaultOwner) values.push(size + 100);
				if (peer.socket !== override) values.push(size + 200);
				const messages = peer.client.frames.flatMap(raw => {
					try { return [JSON.parse(raw)]; } catch { return []; }
				}).filter(frame => frame.topic === topic && frame.event === 'event');
				expect(messages.map(frame => frame.data.size)).toEqual(values);
				expect(peer.binaryFrames).toHaveLength(0);
			}
		}
		platform.publishWire(topic, 'update', { key: 'p', data: { x: 1, y: 2 } }, codec);
		await Promise.all(peers.map(barrier));
		expect(counts.onAttach).toBe(2);
		expect(counts.encode).toBe(2);
		expect(peers.map(peer => peer.binaryFrames.length)).toEqual([0, 1, 1]);

		// Only the excluded peer gets the two-entry input this codec accepts.
		const accepts = (event, data) => event === 'update-batch' && data.updates.length === 2;
		const subset = {
			...codec,
			canEncode: accepts,
			encode(event, data) {
				return accepts(event, data) ? Uint8Array.from(data.updates) : null;
			}
		};
		platform.publishWireBatch(topic, 'update', [
			{ data: 1 }, { data: 2 }, { data: 3, excludeWs: peers[1].socket }
		], subset);
		await Promise.all(peers.map(barrier));
		expect(peers.map(peer => peer.binaryFrames.length)).toEqual([0, 2, 1]);
		expect(Array.from(peers[1].binaryFrames[1].payload)).toEqual([1, 2]);
	} finally {
		for (const peer of peers) peer.client.close();
		await expect.poll(() => peers.every(peer => !state.wsConnections.has(peer.socket))).toBe(true);
	}
}
