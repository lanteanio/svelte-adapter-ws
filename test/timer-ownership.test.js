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
