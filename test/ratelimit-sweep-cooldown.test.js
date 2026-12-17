// The expired-bucket sweep walks the whole map, so above 1,000 buckets it may
// run at most once per cleanup interval on the request path, and the cap
// pressure sweep at most once per second. The buckets here stay live, so a
// sweep frees nothing and the map stays above the threshold the whole time.
// Every sweep reads the exact clock once and nothing else on these paths does
// (no bans, no exhausted buckets), except evictOne at the cap, which reads it
// once per eviction.

import { describe, it, expect, afterEach } from 'vitest';
import { createRateLimit } from '../src/plugins/ratelimit/server.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../src/runtime/runtime.js';

/** @param {string} ip */
function mockWs(ip) {
	return { getUserData: () => ({ ip }) };
}

afterEach(() => resetRuntimeEnv());

function clock(start) {
	const c = { t: start, exactReads: 0 };
	setRuntimeEnv({
		clock: {
			now: () => c.t,
			monotonic: () => c.t,
			wallEpoch: () => { c.exactReads++; return c.t; }
		}
	});
	return c;
}

describe('ratelimit sweep cooldown with live buckets', () => {
	it('sweeps at most once per cleanup interval on consume', () => {
		const c = clock(10_000);
		const rl = createRateLimit({ points: 1_000_000, interval: 60_000 });
		const sockets = [];
		for (let i = 0; i < 2000; i++) sockets.push(mockWs('10.0.' + (i >> 8) + '.' + (i & 255)));
		for (const ws of sockets) rl.consume(ws);
		expect(c.exactReads, 'the first sweep above the threshold runs at once').toBe(1);

		c.exactReads = 0;
		for (let i = 0; i < 5000; i++) {
			c.t++;
			expect(rl.consume(sockets[i % sockets.length]).allowed).toBe(true);
		}
		expect(c.exactReads, 'no sweep inside the interval').toBe(0);

		c.t = 10_000 + 60_000;
		rl.consume(sockets[0]);
		rl.consume(sockets[1]);
		expect(c.exactReads, 'one sweep once the interval has passed').toBe(1);
	});

	it.each([[500, 1000], [120_000, 60_000]])('clamps a sweep interval of %i ms to %i ms', (interval, gap) => {
		const c = clock(10_000);
		const rl = createRateLimit({ points: 1_000_000, interval });
		const sockets = [];
		for (let i = 0; i < 2000; i++) sockets.push(mockWs('10.4.' + (i >> 8) + '.' + (i & 255)));
		for (const ws of sockets) rl.consume(ws);
		expect(c.exactReads).toBe(1);

		c.exactReads = 0;
		c.t = 10_000 + gap - 1;
		rl.consume(sockets[0]);
		expect(c.exactReads, 'no sweep before the clamped interval').toBe(0);
		c.t = 10_000 + gap;
		rl.consume(sockets[1]);
		expect(c.exactReads, 'one sweep at the clamped interval').toBe(1);
	});

	it('sweeps under cap pressure at most once per second', () => {
		const c = clock(10_000);
		const rl = createRateLimit({ points: 1_000_000, interval: 60_000, maxBuckets: 1500 });
		for (let i = 0; i < 1500; i++) rl.consume(mockWs('10.1.' + (i >> 8) + '.' + (i & 255)));
		expect(c.exactReads).toBe(1);

		c.exactReads = 0;
		c.t = 10_500;
		for (let i = 0; i < 100; i++) rl.consume(mockWs('10.2.0.' + i));
		expect(c.exactReads, 'one eviction per insert and no sweep').toBe(100);

		c.exactReads = 0;
		c.t = 11_000;
		rl.consume(mockWs('10.3.0.1'));
		expect(c.exactReads, 'one pressure sweep, then one eviction').toBe(2);
	});
});
