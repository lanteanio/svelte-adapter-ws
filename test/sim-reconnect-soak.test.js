import { assert, it } from 'vitest';
import { runSim } from '../src/sim.js';

it('releases each connection and room subscription across 10,000 reconnects', async () => {
	const reconnects = 10_000;
	let closed = 0;
	const result = await runSim({
		seed: 'reconnect-soak',
		clients: 1,
		leakProbe: true,
		handler: {
			subscribe(ws, topic) { return topic === 'room' ? null : 'FORBIDDEN'; },
			close() { closed++; }
		},
		async scenario(api) {
			const { platform } = api.server;
			for (let cycle = 0; cycle <= reconnects; cycle++) {
				const client = api.connect();
				await api.advance();
				client.subscribe('room');
				await api.advance();
				assert.strictEqual(platform.connections, 1, `open on cycle ${cycle}`);
				assert.strictEqual(platform.subscribers('room'), 1, `subscribe on cycle ${cycle}`);

				api.publish('room', 'tick', cycle);
				await api.advance();
				const ticks = client.json().filter((frame) => frame?.event === 'tick');
				assert.deepEqual(ticks.map((frame) => frame.data), [cycle], `delivery on cycle ${cycle}`);

				client.close();
				await api.advance();
				// The platform tracks its own connections separately from the simulator.
				assert.strictEqual(platform.connections, 0, `close on cycle ${cycle}`);
				assert.strictEqual(platform.subscribers('room'), 0, `leave on cycle ${cycle}`);
			}
		}
	});

	assert.strictEqual(result.metrics.clients, reconnects + 1);
	assert.strictEqual(closed, reconnects + 1);
	assert.deepEqual(result.invariantViolations, []);
	assert.deepEqual(result.schedulerUncaught, []);
	assert.strictEqual(result.finalState.openConnections, 0);
	for (const name of ['connections', 'subscriptions']) {
		const metric = result.resourceGrowth.find((m) => m.name === name);
		assert.strictEqual(metric.max, 1, name);
		assert.strictEqual(metric.last, 0, name);
		assert.strictEqual(metric.leaking, false, name);
	}
});
