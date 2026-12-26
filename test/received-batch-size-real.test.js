// The built server names a batch frame above 256 KiB in the log, also one it
// makes of messages from a bus. It does so once a minute, so this is a file of its own.
import { expect, it, vi } from 'vitest';
import { connectRealClient, REAL_BOOT_BUDGET_MS } from './helpers/real-runtime.js';
import { serverSurfaces } from './helpers/server-surfaces.js';

it('names a large frame of a received batch', async () => {
	const server = await serverSurfaces.find(([name]) => name === 'built production')[1]();
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	const client = await connectRealClient(server.wsUrl);
	try {
		client.send({ type: 'hello', caps: ['batch'] });
		client.send({ type: 'subscribe', topic: 'rows', ref: 1 });
		expect(await client.waitFor((frame) => frame?.type === 'subscribed', 3000)).not.toBeNull();
		const named = () => warn.mock.calls.filter(([line]) => String(line).includes('frame is')).length;
		const receive = (bytes) => server.platform.deliverReceivedBatch([1, 2, 3].map((id) => ({ topic: 'rows', event: 'set', data: { id, text: 'x'.repeat(bytes) } })));
		receive(80 * 1024);
		expect(named()).toBe(0);
		receive(90 * 1024);
		expect(named()).toBe(1);
		expect(await client.waitFor((frame) => frame?.type === 'batch' && frame.events.length === 3, 3000)).not.toBeNull();
	} finally {
		warn.mockRestore();
		client.close();
		await server.stop();
	}
}, REAL_BOOT_BUDGET_MS);
