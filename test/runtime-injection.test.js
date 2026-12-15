import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, onTestFinished, vi } from 'vitest';
import { createScheduler, createSeededRng } from '../src/runtime/sim-core.js';
import { createChaosState, createTestServer } from '../src/testing.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../src/runtime/runtime.js';
import { WS_LEASE } from '../src/runtime/utils/ws-symbols.js';
import { scheduleFrame, cancelFrame } from '../src/plugins/cursor/cursor-store.js';
import * as client from '../src/client-runtime.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

it('uses the active runtime for chaos while preserving a caller-supplied RNG', () => {
	const defaults = createChaosState();
	const explicit = createChaosState({ random: () => 0.75 });
	setRuntimeEnv({ rng: { float: () => 0.25 } });
	onTestFinished(resetRuntimeEnv);
	for (const state of [defaults, explicit]) state.set({ scenario: 'drop-outbound', dropRate: 0.5 });
	expect(defaults.shouldDropOutbound()).toBe(true);
	expect(explicit.shouldDropOutbound()).toBe(false);
	for (const state of [defaults, explicit]) state.set({ scenario: 'ipc-reorder', maxJitterMs: 100 });
	expect(defaults.getDelayMs()).toBe(25);
	expect(explicit.getDelayMs()).toBe(75);
});

it('expires a negotiated lease on the injected monotonic clock', async () => {
	const scheduler = createScheduler();
	const server = await createTestServer({ handler: {} });
	onTestFinished(() => server.close());
	const conn = await connectRealClient(server.wsUrl);
	onTestFinished(() => conn.close());
	setRuntimeEnv({ clock: { monotonic: scheduler.now } });
	onTestFinished(resetRuntimeEnv);
	conn.send({ type: 'hello', caps: ['lease'] });
	expect(await conn.waitFor(f => f?.type === 'lease-ok', 3000)).not.toBeNull();
	const { gate } = server.wsConnections.values().next().value.getUserData()[WS_LEASE];
	expect(gate.live()).toBe(true);
	await scheduler.advanceTo(scheduler.now() + 9999);
	expect(gate.tryAcquire()).toBe(true);
	await scheduler.advanceTo(scheduler.now() + 1);
	expect(gate.tryAcquire()).toBe(false);
});

it('schedules and cancels virtual frames even when the browser provides native frames', async () => {
	const scheduler = createScheduler();
	const start = scheduler.now();
	const frames = [];
	const browser = new Map();
	vi.stubGlobal('requestAnimationFrame', cb => { browser.set(7, cb); return 7; });
	vi.stubGlobal('cancelAnimationFrame', id => browser.delete(id));
	onTestFinished(() => { client.resetRuntimeEnv(); vi.unstubAllGlobals(); });
	const native = scheduleFrame(() => frames.push('native'));
	expect(browser.size).toBe(1);
	cancelFrame(native);
	expect(browser.size).toBe(0);
	client.setRuntimeEnv(scheduler.buildEnv(createSeededRng(1)));
	const dropped = scheduleFrame(() => frames.push('cancelled'));
	scheduleFrame(() => frames.push('virtual'));
	expect(browser.size).toBe(0);
	client.resetRuntimeEnv();
	cancelFrame(dropped);
	await scheduler.advanceTo(start + 15);
	expect(frames).toEqual([]);
	await scheduler.advanceTo(start + 16);
	expect(frames).toEqual(['virtual']);
});

it('aborts only overdue warmup renders and releases completed deadlines', async () => {
	const payload = buildRuntime({
		native: true,
		serverSource: `
			export class Server {
				async init() {}
				async respond(request, { platform }) {
					const path = new URL(request.url).pathname;
					if (path === '/') return new Response('ready');
					platform[path] = request.signal;
					if (path === '/error') throw new Error('render failed');
					if (path === '/slow') await new Promise((_, reject) =>
						request.signal.addEventListener('abort', () => reject(request.signal.reason)));
					return new Response('ok');
				}
			}`
	});
	onTestFinished(() => payload.cleanup());
	const server = await bootRuntime(payload);
	onTestFinished(() => server.close());
	const runtime = await import(pathToFileURL(join(payload.dir, 'runtime.js')).href);
	const { warmSSR } = await import(pathToFileURL(join(payload.dir, 'handler/warmup.js')).href);
	const scheduler = createScheduler();
	runtime.setRuntimeEnv(scheduler.buildEnv(createSeededRng(2)), { force: true });
	onTestFinished(runtime.resetRuntimeEnv);
	const signals = {};
	const pending = warmSSR(['/ok', '/error', '/slow'], signals);
	await scheduler.advanceTo(scheduler.now() + 4999);
	expect(signals['/slow'].aborted).toBe(false);
	expect(scheduler.pending()).toBe(0);
	await scheduler.advanceTo(scheduler.now() + 1);
	expect(signals['/slow'].reason?.name).toBe('TimeoutError');
	expect(signals['/ok'].aborted).toBe(false);
	expect(signals['/error'].aborted).toBe(false);
	expect(await pending).toBe(1);
});
