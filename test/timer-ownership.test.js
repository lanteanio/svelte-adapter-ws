import { afterEach, expect, it, vi } from 'vitest';
import { performance } from 'node:perf_hooks';
import * as closes from '../src/runtime/utils/close-frame.js';
import { monotonicNow } from '../src/runtime/runtime.js';
import { createCursor } from '../src/plugins/cursor/server.js';
import { mockPlatform, mockWs } from './_helpers.js';

afterEach(() => {
	vi.useRealTimers();
	vi.restoreAllMocks();
});

it('preserves each runtime copy\'s close intent and permits cross-copy cancellation', async () => {
	const other = await import('../src/runtime/utils/close-frame.js?second');
	vi.useFakeTimers();
	const events = [];
	function schedule(owner, code) {
		const ws = Object.create({
			end() {},
			getBufferedAmount: () => 2048,
			close() {
				events.push([owner.getCloseDeadlineIntent(this)?.code, owner.isDeferredRecoveryClose(this)]);
			}
		});
		owner.guardCloseFrames(ws, { maxBackpressure: 1024, closeDrainTimeoutMs: 100, isRecoveryClose: () => true });
		ws.end(code, 'bye');
		return ws;
	}
	schedule(closes, 1000);
	schedule(other, 1001);
	closes.clearPendingClose(schedule(other, 1008));
	vi.advanceTimersByTime(100);
	expect(events).toEqual([[1000, true], [1001, true]]);
	expect(vi.getTimerCount()).toBe(0);
});

it.each(['clearPendingClose', 'flushPendingClose'])('%s cancels an individual deadline from an earlier runtime', (action) => {
	vi.useFakeTimers();
	const pending = globalThis[Symbol.for('adapter-uws.ws.pending-closes')];
	const state = globalThis[Symbol.for('adapter-uws.ws.pending-closes-state')];
	const ended = [];
	const ws = Object.create({
		end(code, reason) { ended.push([code, reason]); },
		getBufferedAmount: () => 0
	});
	const count = state.count;
	const timer = setTimeout(() => ended.push('expired'), 100);
	pending.set(ws, { timer, code: 1000, sent: 'bye', neededBytes: 7, maxBackpressure: 1024 });
	state.count++;
	try {
		closes[action](ws);
		expect(vi.getTimerCount()).toBe(0);
		expect(pending.has(ws)).toBe(false);
		expect(state.count).toBe(count);
		expect(ended).toEqual(action === 'flushPendingClose' ? [[1000, 'bye']] : []);
	} finally {
		if (pending.delete(ws)) state.count--;
		clearTimeout(timer);
	}
});

it('uses one timer per cursor cadence and cancels all remaining deadlines on clear', () => {
	vi.useFakeTimers();
	const cursor = createCursor({ throttle: 20, topicThrottle: 0, minMove: 3 });
	const platform = mockPlatform();
	for (let i = 0; i < 400; i++) {
		const ws = mockWs({ id: String(i) });
		cursor.update(ws, 'board', { x: 0, y: 0 }, platform);
		cursor.update(ws, 'board', { x: i % 2 ? 1 : 5, y: 0 }, platform);
	}
	expect(vi.getTimerCount()).toBe(3); // trailing, settle and the roster refresh
	platform.reset();
	vi.advanceTimersByTime(19);
	expect(platform.published).toHaveLength(0);
	vi.advanceTimersByTime(1);
	expect(platform.published.filter(event => event.event === 'update')).toHaveLength(400);
	expect(vi.getTimerCount()).toBe(1); // only the roster remains
	const ws = mockWs({ id: 'later' });
	cursor.update(ws, 'board', { x: 0, y: 0 }, platform);
	cursor.update(ws, 'board', { x: 4, y: 0 }, platform);
	expect(vi.getTimerCount()).toBe(2);
	cursor.clear();
	expect(vi.getTimerCount()).toBe(0);
});

it('continues reading the monotonic clock when only the scheduler is instrumented', () => {
	const clock = vi.spyOn(performance, 'now');
	vi.spyOn(globalThis, 'setTimeout');
	monotonicNow();
	expect(clock).toHaveBeenCalled();
});

it.each([
	['leading', 0, 0],
	['leading repeat', 0, 0],
	['settled', 1, 16],
	['trailing', 10, 20]
])('respects a nested cursor update during a %s broadcast', (phase, outer, wait) => {
	vi.useFakeTimers();
	const cursor = createCursor({ throttle: phase === 'trailing' ? 20 : 0, topicThrottle: 0, minMove: 3, binary: false });
	const ws = mockWs({ id: 'mover' });
	const seen = [];
	let nested = false;
	const move = x => cursor.update(ws, 'board', { x, y: 0 }, platform);
	const platform = {
		...mockPlatform(),
		publish(_topic, event, frame) {
			if (event !== 'update') return;
			seen.push(frame.data.x);
			if (!nested && frame.data.x === outer) {
				nested = true;
				move(10);
			}
		}
	};
	move(0);
	if (wait) move(outer);
	vi.advanceTimersByTime(wait);
	if (phase === 'leading repeat' || phase === 'settled') move(10);
	vi.advanceTimersByTime(40);
	move(0);
	vi.advanceTimersByTime(40);
	expect(seen).toEqual(phase === 'settled' ? [0, 1, 10, 0] : [0, 10, 0]);
	expect(cursor.list('board')[0].data.x).toBe(0);
	cursor.clear();
});

it('rolls back a failed cursor publication without undoing a nested success', () => {
	vi.useFakeTimers();
	const scratch = {};
	const cursor = createCursor({
		throttle: 0, topicThrottle: 0, minMove: 3, binary: false,
		position: data => Object.assign(scratch, data)
	});
	const ws = mockWs({ id: 'mover' });
	const seen = [];
	const move = x => cursor.update(ws, 'board', { x, y: 0 }, platform);
	const platform = {
		...mockPlatform(),
		publish(_topic, event, frame) {
			if (event !== 'update') return;
			const x = frame.data.x;
			if (x === 5 || x === 20) {
				if (x === 20) move(10);
				throw new Error('publish failed');
			}
			seen.push(x);
		}
	};
	move(0);
	expect(() => move(5)).toThrow('publish failed');
	move(0);
	expect(() => move(20)).toThrow('publish failed');
	move(10);
	vi.advanceTimersByTime(40);
	expect(seen).toEqual([0, 10]);
	cursor.clear();
});
