import { expect, it } from 'vitest';
import { createGroup } from '../src/plugins/groups/server.js';
import { startWireSurface } from './helpers/wire-lanes.js';

it('evaluates a group payload only for a role with recipients', async () => {
	const server = await startWireSurface('production');
	const group = createGroup('shift');
	try {
		const peer = await server.connect(['status']);
		group.join(peer.socket, server.platform, 'viewer');
		let reads = 0;
		const payload = { get count() {
			reads++;
			throw new Error('unavailable');
		} };
		group.publish(server.platform, 'notice', payload, 'admin');
		expect(reads).toBe(0);
		expect(() => group.publish(server.platform, 'notice', payload, 'viewer')).toThrow('unavailable');
		expect(reads).toBe(1);

		group.publish(server.platform, 'notice', { count: 2 }, 'viewer');
		const frame = await peer.waitFor(f => f?.event === 'notice', 2000);
		expect(frame?.parsed).toMatchObject({ topic: '__group:shift', data: { count: 2 } });
	} finally {
		group.close(server.platform);
		await server.stop();
	}
});
