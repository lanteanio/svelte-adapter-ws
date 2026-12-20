import { expect, it } from 'vitest';
import { connect } from '../src/client.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../src/client-runtime.js';
import { createScheduler, createSeededRng } from '../src/runtime/sim-core.js';
import { createTestServer } from '../src/testing.js';

it('keeps the quiet replacement socket when the device slept during backoff', async () => {
	const peers = [];
	const server = await createTestServer({ handler: { open(ws) { peers.push(ws); } } });
	// Let only the client clock sleep. Both sockets and their handshakes
	// run over loopback while the runtime scheduler drives the idle check.
	const clock = createScheduler({ startEpoch: 1000000 });
	const env = clock.buildEnv(createSeededRng(7));
	let sleep = 0;
	env.clock.now = () => clock.now() + sleep;
	setRuntimeEnv(env);
	globalThis.window = Object.assign(new EventTarget(), { location: new URL(server.wsUrl) });
	globalThis.document = Object.assign(new EventTarget(), { hidden: false });
	let connection;
	try {
		connection = connect({ url: server.wsUrl, reconnectInterval: 300000 });
		const status = [];
		connection.status.subscribe(value => status.push(value));
		await expect.poll(() => status.at(-1)).toBe('open');
		peers[0].end(1012, 'Restart');
		await expect.poll(() => status.at(-1)).toBe('disconnected');

		sleep = 120000;
		document.dispatchEvent(new Event('visibilitychange'));
		await expect.poll(() => status.at(-1)).toBe('open');
		expect(peers).toHaveLength(2);
		await clock.advanceTo(clock.now() + 30001);
		expect(clock.uncaught).toEqual([]);
		expect(status.at(-1)).toBe('open');
		expect(connection.send({ type: 'still-here' })).toBe(true);
	} finally {
		connection?.close();
		delete globalThis.document;
		delete globalThis.window;
		resetRuntimeEnv();
		await server.close();
	}
});
