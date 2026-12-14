import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { buildRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

describe('createTestServer disabled hooks and wire subscribe authorization edge cases', () => {
	/** @type {Awaited<ReturnType<typeof createTestServer>> | null} */
	let server = null;
	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('accepts attribution: false and close: false without closing 1008 or emitting close-hook errors', async () => {
		const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
		const opened = vi.fn();
		try {
			server = await createTestServer({
				handler: {
					attribution: false,
					close: false,
					open: opened
				}
			});
			const client = await connectRealClient(server.wsUrl);
			await expect.poll(() => opened.mock.calls.length).toBe(1);
			client.close();
			await expect.poll(() => server.wsConnections.size).toBe(0);
			const logged = errors.mock.calls.flat().join('\n');
			expect(logged).not.toContain('ADAPTER-ERR-CLOSE-HOOK');
			expect(logged).not.toContain('Attribution failed');
		} finally {
			errors.mockRestore();
		}
	});

	it('preserves a server grant racing with a wire subscribe and revokes early subscriptions on legacy->strict escalation', async () => {
		let releaseGate;
		const gateStarted = new Promise((resolve) => {
			releaseGate = resolve;
		});
		let finishHook;
		const hookWait = new Promise((resolve) => { finishHook = resolve; });
		let holdTopic = true;

		server = await createTestServer({
			handler: {
				async subscribe(_ws, topic) {
					if (topic === 'race-topic' && holdTopic) {
						holdTopic = false;
						releaseGate();
						await hookWait;
					}
					return true;
				}
			}
		});

		const client = await connectRealClient(server.wsUrl);
		await expect.poll(() => server.wsConnections.size).toBe(1);
		const [ws] = [...server.wsConnections];

		// 1. Start server-side platform.subscribe('race-topic'), parked in async subscribe hook.
		const grantPromise = server.platform.subscribe(ws, 'race-topic');
		await gateStarted;

		// 2. While parked, client sends wire subscribes for both 'race-topic' and 'early-only'.
		client.send({ type: 'subscribe', topic: 'race-topic', ref: 10 });
		client.send({ type: 'subscribe', topic: 'early-only', ref: 11 });
		expect(await client.waitFor((f) => f?.type === 'subscribed' && f.ref === 11, 2000)).toBeTruthy();

		// 3. Finish server grant: post-await held branch must confirm server ownership.
		finishHook();
		expect(await grantPromise).toBeNull();

		// 4. Arm legacy first: user subscribe hook keeps 'early-only' alive, but must not lose EARLY_WIRE tracking.
		expect(server.platform.authorizeWireSubscribe('legacy')).toBe('legacy');
		expect(server.platform.subscribers('early-only')).toBe(1);
		expect(server.platform.subscribers('race-topic')).toBe(1);

		// 5. Escalate legacy -> strict: 'early-only' must be revoked, while server-granted 'race-topic' stays.
		expect(server.platform.authorizeWireSubscribe('strict')).toBe('strict');
		expect(server.platform.subscribers('early-only')).toBe(0);
		expect(server.platform.subscribers('race-topic')).toBe(1);
		expect((await client.waitFor((f) => f?.type === 'subscribe-denied', 2000))?.parsed)
			.toEqual({ type: 'subscribe-denied', topic: 'early-only', ref: 11, reason: 'FORBIDDEN' });

		client.close();
	});
});

describe('production platform.send guards and envelope prefix cache consistency', () => {
	it('rejects invalid receivers before running options/toJSON side effects and preserves send result if getUserData throws', async () => {
		const payload = buildRuntime();
		const warnings = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			const dir = pathToFileURL(payload.dir).href;
			const { platform } = await import(`${dir}/handler/platform.js`);
			const state = await import(`${dir}/handler/state.js`);
			const connStats = await import(`${dir}/handler/conn-stats.js`);
			const cache = await import(`${dir}/handler/envelope-cache.js`);

			state.envelopePrefixCache.clear();
			let optionRead = false;
			let toJsonCalled = false;
			const opts = { get seq() { optionRead = true; return 1; } };
			const data = { toJSON() { toJsonCalled = true; return 1; } };

			for (const bad of [{}, Object.create(null), { send: 'nope' }, false, null]) {
				expect(platform.send(bad, 'invalid-target-topic', 'ev', data, opts)).toBe(2);
			}
			expect(optionRead).toBe(false);
			expect(toJsonCalled).toBe(false);
			expect(state.envelopePrefixCache.size).toBe(0);

			// Enable stats and send to a valid receiver whose getUserData() throws after send() returns 1.
			connStats.setStatsEnabled(true);
			const abortsBefore = state.counters.closedWsAborts;
			const receiver = {
				send() { return 1; },
				getUserData() { throw new Error('closed after write'); }
			};
			expect(platform.send(receiver, 'stats-topic', 'ev', { ok: true })).toBe(1);
			expect(state.counters.closedWsAborts).toBe(abortsBefore);
			connStats.setStatsEnabled(false);

			// External inner-map delete/replacement must never serve a stale prefix or write to a detached bucket.
			cache.clearEnvelopePrefixCache();
			const p1 = cache.envelopePrefix('roomA', 'ev1');
			expect(cache.envelopePrefix('roomA', 'ev1')).toBe(p1);
			const originalBucket = state.envelopePrefixCache.get('ev1');
			originalBucket.delete('roomA');
			expect(cache.envelopePrefix('roomA', 'ev1')).toBe(p1);
			expect(originalBucket.has('roomA')).toBe(true);

			const replacement = new Map();
			state.envelopePrefixCache.set('ev1', replacement);
			const p2 = cache.envelopePrefix('roomB', 'ev1');
			expect(replacement.get('roomB')).toBe(p2);
			expect(originalBucket.has('roomB')).toBe(false);
		} finally {
			warnings.mockRestore();
			payload.cleanup();
		}
	});
});
