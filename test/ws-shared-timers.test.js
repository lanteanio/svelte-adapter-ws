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
