import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, vi } from 'vitest';
import WebSocket from 'ws';
import { observeWsDrain } from '../src/runtime/handler/ws-drain-observer.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

it('polls stalled sockets together and tolerates cancellation and renewed pressure during notification', () => {
	vi.useFakeTimers();
	const sockets = [];
	const drained = [];
	try {
		for (let i = 0; i < 1000; i++) {
			const raw = { readyState: 1, bufferedAmount: 12 };
			const watch = observeWsDrain(raw, index => {
				drained.push(index);
				if (index === 0) {
					sockets[1].watch.cancel();
					raw.bufferedAmount = 1;
					watch.amount();
				}
			}, i);
			sockets.push({ raw, watch });
			watch.amount();
		}
		expect(vi.getTimerCount()).toBe(1);
		sockets[0].raw.bufferedAmount = sockets[1].raw.bufferedAmount = 0;
		sockets[2].raw.readyState = 3;
		vi.advanceTimersByTime(24);
		expect(drained).toEqual([]);
		vi.advanceTimersByTime(1);
		expect(drained).toEqual([0]);
		expect(vi.getTimerCount()).toBe(1);
		sockets[3].raw.bufferedAmount = 0;
		sockets[3].watch.check();
		expect(drained).toEqual([0, 3]);
		for (const { watch } of sockets) watch.cancel();
		expect(vi.getTimerCount()).toBe(0);
	} finally {
		for (const { watch } of sockets) watch.cancel();
		vi.useRealTimers();
	}
});

it('does not strand peers when a drain listener throws', () => {
	vi.useFakeTimers();
	const raw = { readyState: 1, bufferedAmount: 1 };
	let calls = 0;
	const a = observeWsDrain(raw, () => { throw new Error('drain callback'); });
	const b = observeWsDrain(raw, () => { calls++; });
	try {
		a.amount();
		b.amount();
		raw.bufferedAmount = 0;
		expect(() => vi.advanceTimersByTime(25)).toThrow('drain callback');
		expect(calls).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	} finally {
		a.cancel();
		b.cancel();
		vi.useRealTimers();
	}
});

it('shares idle and request timers across live connections and releases every handle on reply or close', async () => {
	const payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, idleTimeout: 120 })
		},
		wsHandlerSource: 'export function open() {}'
	});
	const load = file => import(pathToFileURL(join(payload.dir, file)).href);
	const clients = [];
	let runtime, env;
	try {
		runtime = await bootRuntime(payload);
		env = await load('runtime.js');
		const native = env.getRuntimeEnv().timers;
		const active = new Map();
		env.setRuntimeEnv({ timers: {
			set(fn, ms, ...args) {
				const handle = native.set(() => {
					active.delete(handle);
					fn(...args);
				}, ms);
				active.set(handle, ms);
				return handle;
			},
			clear(handle) {
				active.delete(handle);
				native.clear(handle);
			}
		} });
		const { wsConnections } = await load('handler/state.js');
		const { platform } = await load('handler/platform.js');
		const { WS_PENDING_REQUESTS } = await load('utils/ws-symbols.js');
		const url = 'ws://127.0.0.1:' + runtime.port + '/ws';
		clients.push(new WebSocket(url));
		await once(clients[0], 'message');
		const [peer] = wsConnections;
		for (let i = 1; i < 16; i++) clients.push(new WebSocket(url));
		await Promise.all(clients.slice(1).map(client => once(client, 'message')));
		expect(wsConnections.size).toBe(16);
		expect(active.size).toBe(1);
		const [idle] = active.keys();
		expect(idle.hasRef()).toBe(false);

		const circular = {};
		circular.self = circular;
		await expect(platform.request(peer, 'bad', circular)).rejects.toThrow(TypeError);
		expect(peer.getUserData()[WS_PENDING_REQUESTS].size).toBe(0);
		await expect(platform.request(peer, 'short', {}, { timeoutMs: 20 })).rejects.toThrow(/timed out|timeout/i);
		expect(active.size).toBe(1);

		for (const client of clients) client.on('message', raw => {
			const frame = JSON.parse(raw.toString());
			if (frame.event === 'echo') client.send(JSON.stringify({ type: 'reply', ref: frame.ref, data: 'ok' }));
		});
		const echoes = [...wsConnections].map(ws => platform.request(ws, 'echo', {}));
		expect(active.size).toBe(2);
		expect(await Promise.all(echoes)).toEqual(Array(16).fill('ok'));
		expect(active.size).toBe(1);
		// A second module copy can initiate a request on the same connection.
		// The original reply handler must release the timer from its owner.
		const copy = await import(pathToFileURL(join(payload.dir, 'handler/platform.js')).href + '?copy');
		expect(await copy.platform.request(peer, 'echo', {})).toBe('ok');
		expect(active.size).toBe(1);
		// Earlier copies register native timer handles without a cancellation hook.
		const older = peer.getUserData()[WS_PENDING_REQUESTS];
		function register(ref) {
			const { resolve, reject, promise } = Promise.withResolvers();
			const timer = env.setTimer(() => reject(new Error('deadline fired')), 2000);
			older.set(ref, { timer, resolve, reject, status: 1, held: false });
			return promise;
		}
		const answered = register(1001);
		clients[0].send(JSON.stringify({ type: 'reply', ref: 1001, data: 'answered' }));
		expect(await answered).toBe('answered');
		expect(active.size).toBe(1);
		const unanswered = expect(register(1002)).rejects.toThrow(/closed/i);
		const pending = Promise.allSettled([...wsConnections].map(ws => platform.request(ws, 'unanswered', {})));
		expect(active.size).toBe(3);
		for (const client of clients) client.close();
		const results = await pending;
		await unanswered;
		expect(results).toHaveLength(16);
		for (const result of results) expect(result.reason?.message).toMatch(/closed/i);
		expect(active.size).toBe(0);
	} finally {
		for (const client of clients) client.terminate();
		env?.resetRuntimeEnv();
		await runtime?.close();
		payload.cleanup();
	}
}, 30000);
