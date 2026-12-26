// What the server keeps for a connection that negotiated flow control: the
// last window it granted and the backlog the client reported, per connection.
// The client owns the queue and the deadline.

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WS_CAPS, WS_LEASE } from '../src/runtime/utils/ws-symbols.js';
import { startWireSurface } from './helpers/wire-lanes.js';

const caps = ['lease', 'batch', 'custom:1'];

for (const surface of ['production', 'createTestServer']) {
	describe('lease slot on ' + surface, () => {
		let server;
		beforeAll(async () => { server = await startWireSurface(surface); });
		afterAll(() => server?.stop());

		it('holds the grant and the reported backlog of its own connection', async () => {
			const peers = [await server.connect(['a'], caps), await server.connect(['a'], caps)];
			const leases = (peer) => peer.frames.map((raw) => JSON.parse(raw)).filter((f) => f.type === 'lease');
			const [own, other] = peers.map((peer) => peer.socket.getUserData());
			const [first] = leases(peers[0]);
			expect(own[WS_LEASE]).toMatchObject({ granted: first.count, saturation: 0 });

			peers[0].send({ type: 'request-n', n: 1, queued: 128 });
			await expect.poll(() => leases(peers[0]).length).toBe(2);
			expect(own[WS_LEASE]).toMatchObject({ granted: leases(peers[0])[1].count, saturation: 0.5 });
			expect(other[WS_LEASE]).toMatchObject({ granted: leases(peers[1])[0].count, saturation: 0 });

			own[WS_CAPS].delete('batch');
			expect([...other[WS_CAPS]]).toEqual(caps);
			own[WS_CAPS].add('batch');
		});

		it.runIf(surface === 'production')('records the window it granted last', async () => {
			const peer = await server.connect(['b'], caps);
			const slot = peer.socket.getUserData()[WS_LEASE];
			const { counters } = server.state;
			const leases = () => peer.frames.map((raw) => JSON.parse(raw)).filter((f) => f.type === 'lease');
			counters.totalSubscriptions += 1000;
			try {
				peer.send({ type: 'request-n', n: 1, queued: 0 });
				await expect.poll(() => leases().length).toBe(2);
			} finally {
				counters.totalSubscriptions -= 1000;
			}
			const narrowed = leases()[1].count;
			expect(narrowed).toBeLessThan(leases()[0].count);
			expect(slot.granted).toBe(narrowed);
		});
	});
}
