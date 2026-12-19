// Reconnect and wake edges of the browser client, driven by a manual clock
// and scripted sockets.

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { get } from 'svelte/store';
import { WIRE_REVISION } from '../src/runtime/utils/wire-revision.js';

let sockets;
let windowListeners;
let client;
let runtime;
let clock;

class MockSocket {
	static CONNECTING = 0;
	static OPEN = 1;
	static CLOSING = 2;
	static CLOSED = 3;
	constructor(url) {
		this.url = url;
		this.readyState = 0;
		this.bufferedAmount = 0;
		this.sent = [];
		sockets.push(this);
	}
	send(data) { this.sent.push(JSON.parse(data)); }
	// A browser reports CLOSING here and fires the close event much later.
	close() { if (this.readyState < 2) this.readyState = 2; }
	welcome() {
		this.readyState = 1;
		this.onopen?.();
		this.receive({ type: 'welcome', sessionId: 's' + sockets.length, wireRevision: WIRE_REVISION });
	}
	receive(message) { this.onmessage?.({ data: JSON.stringify(message) }); }
	drop(code = 1006) {
		this.readyState = 3;
		this.onclose?.({ code, reason: '' });
	}
	ofType(type) { return this.sent.filter((frame) => frame.type === type); }
}

function manualClock() {
	let wall = 100_000;
	let mono = 100_000;
	let id = 0;
	const timers = new Map();
	const add = (fn, ms, every) => { timers.set(++id, { fn, at: wall + ms, every }); return id; };
	return {
		env: {
			clock: { now: () => wall, monotonic: () => mono, wallEpoch: () => wall },
			timers: {
				set: (fn, ms) => add(fn, Math.max(0, ms || 0), 0),
				setInterval: (fn, ms) => add(fn, ms, ms),
				clear: (handle) => timers.delete(handle),
				clearInterval: (handle) => timers.delete(handle),
				queueMicrotask: (fn) => queueMicrotask(fn)
			}
		},
		/** Both clocks move, then every due timer fires once, as after a stall. */
		advance(wallMs, monoMs = wallMs) {
			wall += wallMs;
			mono += monoMs;
			for (const [handle, timer] of [...timers]) {
				if (timer.at > wall || !timers.has(handle)) continue;
				if (timer.every) timer.at = wall + timer.every;
				else timers.delete(handle);
				timer.fn();
			}
		}
	};
}

const emit = (type) => { for (const fn of [...(windowListeners.get(type) ?? [])]) fn(new Event(type)); };
const settle = () => Promise.resolve().then(() => {}).then(() => {});

beforeEach(async () => {
	vi.resetModules();
	sockets = [];
	windowListeners = new Map();
	clock = manualClock();
	vi.stubGlobal('WebSocket', MockSocket);
	vi.stubGlobal('window', {
		location: { protocol: 'http:', host: 'localhost' },
		addEventListener(type, fn) {
			if (!windowListeners.has(type)) windowListeners.set(type, new Set());
			windowListeners.get(type).add(fn);
		},
		removeEventListener(type, fn) { windowListeners.get(type)?.delete(fn); }
	});
	runtime = await import('../src/client-runtime.js');
	runtime.setRuntimeEnv(clock.env);
	client = await import('../src/client.js');
});

afterEach(() => {
	runtime.resetRuntimeEnv();
	vi.unstubAllGlobals();
});

describe('client reconnect and wake edges', () => {
	it('drops subscribes queued under the old lease, which the reopen already covers', async () => {
		const conn = client.connect({ url: 'ws://localhost/ws', reconnectInterval: 10 });
		sockets[0].welcome();
		sockets[0].receive({ type: 'lease', count: 0, ttlMs: 60_000 });
		const stop = conn.on('room').subscribe(() => {});
		await settle();
		expect(sockets[0].ofType('subscribe')).toHaveLength(0);

		sockets[0].drop();
		clock.advance(100);
		sockets[1].welcome();
		sockets[1].receive({ type: 'lease', count: 10, ttlMs: 60_000 });
		await settle();
		expect(sockets[1].ofType('subscribe-batch').map((frame) => frame.topics)).toEqual([['room']]);
		expect(sockets[1].ofType('subscribe')).toHaveLength(0);
		stop();
		conn.close();
	});

	it('spends a finite retry budget on a wake while the old socket is still closing', () => {
		const conn = client.connect({ url: 'ws://localhost/ws', maxReconnectAttempts: 1 });
		sockets[0].welcome();
		emit('offline');
		expect(sockets[0].readyState).toBe(2);
		emit('online');
		expect(sockets).toHaveLength(2);
		sockets[1].drop();
		clock.advance(600_000);
		expect(sockets).toHaveLength(2);
		expect(get(conn.status)).toBe('failed');
		conn.close();
	});

	it('keeps a healthy socket through two sleeps with no awake time between them', () => {
		const conn = client.connect({ url: 'ws://localhost/ws', maxReconnectAttempts: 1 });
		sockets[0].welcome();
		sockets[0].receive({ type: 'hello-ok', liveness: true });
		clock.advance(36_000);
		expect(sockets[0].ofType('liveness')).toHaveLength(1);
		clock.advance(25_000, 200);
		clock.advance(25_000, 200);
		expect(sockets[0].readyState).toBe(1);
		sockets[0].receive({ type: 'liveness' });
		expect(get(conn.status)).toBe('open');
		conn.close();
	});
});
