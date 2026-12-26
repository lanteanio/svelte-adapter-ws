import { afterEach, describe, expect, it, vi } from 'vitest';
import {
	createMessageAdmission,
	runAdmittedMessageHook,
	runAdmittedMessageWork
} from '../src/runtime/utils/message-admission.js';
import { setOperationalEventSink } from '../src/runtime/diagnostic.js';
import { assert } from '../src/runtime/utils.js';

function isThenable(value) {
	return value !== null && (typeof value === 'object' || typeof value === 'function') && typeof value.then === 'function';
}

function deferred() {
	let resolve;
	let reject;
	const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
	return { promise, resolve, reject };
}

function fakeSocket(ud = {}) {
	const closes = [];
	return {
		closes,
		getUserData: () => ud,
		end(code, reason) { closes.push([code, reason]); }
	};
}

afterEach(() => {
	setOperationalEventSink(null);
	vi.restoreAllMocks();
});

describe('runAdmittedMessageWork synchronous fast paths', () => {
	it('returns synchronously without allocating a Promise when admission is disabled', () => {
		const admission = createMessageAdmission(undefined);
		const ws = fakeSocket();
		const events = [];
		setOperationalEventSink((record) => { events.push(record); });

		const syncResult = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(8) }, () => 42, () => {});
		expect(syncResult).toBe(42);
		expect(isThenable(syncResult)).toBe(false);
		expect(ws.closes).toEqual([]);
		expect(events).toEqual([]);

		const threwResult = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(8) }, () => {
			throw new Error('sync fail');
		}, () => {});
		expect(threwResult).toBeUndefined();
		expect(isThenable(threwResult)).toBe(false);
		expect(ws.closes).toEqual([[1011, 'Message handling error']]);
		expect(events.filter((e) => e.event === 'ws.message-work.failed')).toHaveLength(1);
	});

	it('handles async Promise resolve and reject when admission is disabled', async () => {
		const admission = createMessageAdmission(undefined);
		const ws = fakeSocket();
		const events = [];
		setOperationalEventSink((record) => { events.push(record); });

		const resolved = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, async () => 'ok', () => {});
		expect(isThenable(resolved)).toBe(true);
		await expect(resolved).resolves.toBe('ok');
		expect(ws.closes).toEqual([]);

		const rejected = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, async () => {
			throw new Error('async fail');
		}, () => {});
		expect(isThenable(rejected)).toBe(true);
		await expect(rejected).resolves.toBeUndefined();
		expect(ws.closes).toEqual([[1011, 'Message handling error']]);
		expect(events.filter((e) => e.event === 'ws.message-work.failed')).toHaveLength(1);
	});

	it('runs uncontended sync work synchronously and releases the concurrency slot immediately when admission is enabled', () => {
		const admission = createMessageAdmission({ perConnectionConcurrent: 1, globalConcurrent: 1 });
		const ws = fakeSocket();
		const onOverload = vi.fn();

		const result = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(16) }, () => {
			expect(admission.active).toBe(1);
			return 'done';
		}, onOverload);
		expect(result).toBe('done');
		expect(isThenable(result)).toBe(false);
		expect(admission.active).toBe(0);
		expect(onOverload).not.toHaveBeenCalled();

		const throwResult = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(16) }, () => {
			expect(admission.active).toBe(1);
			throw new Error('boom');
		}, onOverload);
		expect(throwResult).toBeUndefined();
		expect(isThenable(throwResult)).toBe(false);
		expect(admission.active).toBe(0);
		expect(ws.closes).toEqual([[1011, 'Message handling error']]);
	});

	it('releases the slot synchronously even when a test invariant failure throws', () => {
		const admission = createMessageAdmission({ perConnectionConcurrent: 1 });
		const ws = fakeSocket();
		expect(() => runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, () => {
			expect(admission.active).toBe(1);
			assert(false, 'test.sync.invariant');
		}, () => {})).toThrow('test.sync.invariant');
		expect(admission.active).toBe(0);
	});

	it('propagates async test invariant failures under enabled concurrency admission and drains queued waiters', async () => {
		const admission = createMessageAdmission({ perConnectionConcurrent: 1, maxQueue: 1 });
		const ws = fakeSocket();
		const gate = deferred();

		const first = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, async () => {
			await gate.promise;
			assert(false, 'test.async.invariant');
		}, () => {});
		expect(admission.active).toBe(1);

		let queuedRan = false;
		const second = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, () => {
			queuedRan = true;
			return 'drained';
		}, () => {});
		expect(admission.queued).toBe(1);

		gate.resolve();
		await expect(first).rejects.toThrow('test.async.invariant');
		await expect(second).resolves.toBe('drained');
		expect(queuedRan).toBe(true);
		expect(admission.active).toBe(0);
		expect(admission.queued).toBe(0);
	});

	it('releases concurrency permits without double-reading .then for hostile thenables and throwing constructor getters', async () => {
		const admission = createMessageAdmission({ perConnectionConcurrent: 1, maxQueue: 1 });
		const events = [];
		setOperationalEventSink((record) => { events.push(record); });

		// 1. Throwing .then getter releases permit synchronously and contains the error.
		const ws1 = fakeSocket();
		const throwingThenable = {};
		Object.defineProperty(throwingThenable, 'then', {
			get() { throw new Error('then getter boom'); }
		});
		const res1 = runAdmittedMessageWork(admission, ws1, { data: new ArrayBuffer(4) }, () => throwingThenable, () => {});
		expect(res1).toBeUndefined();
		expect(isThenable(res1)).toBe(false);
		expect(admission.active).toBe(0);
		expect(ws1.closes).toEqual([[1011, 'Message handling error']]);

		// 2. Native Promise with a throwing constructor getter releases permit and contains the error.
		const ws2 = fakeSocket();
		const badCtorPromise = Promise.resolve('ignored');
		Object.defineProperty(badCtorPromise, 'constructor', {
			get() { throw new Error('constructor getter boom'); }
		});
		const res2 = runAdmittedMessageWork(admission, ws2, { data: new ArrayBuffer(4) }, () => badCtorPromise, () => {});
		expect(isThenable(res2)).toBe(true);
		await expect(res2).resolves.toBeUndefined();
		expect(admission.active).toBe(0);
		expect(ws2.closes).toEqual([[1011, 'Message handling error']]);

		// 3. Single-read .then getter is read exactly once (both admission on and admission off).
		for (const gate of [admission, createMessageAdmission(undefined)]) {
			let reads = 0;
			const oneReadThenable = {
				get then() {
					reads++;
					if (reads > 1) throw new Error('then read twice');
					return (resolve) => { resolve('once'); };
				}
			};
			const ws3 = fakeSocket();
			const res3 = runAdmittedMessageWork(gate, ws3, { data: new ArrayBuffer(4) }, () => oneReadThenable, () => {});
			await expect(res3).resolves.toBe('once');
			expect(reads).toBe(1);
			expect(ws3.closes).toEqual([]);
			expect(gate.active).toBe(0);
		}
		expect(events.filter((e) => e.event === 'ws.message-work.failed')).toHaveLength(2);
	});

	it('calls onOverload synchronously and returns non-Promise on immediate rejection', () => {
		const admission = createMessageAdmission({ perConnectionRate: 1, rateWindowMs: 60_000 }, () => 0);
		const ws = fakeSocket();
		const overloads = [];
		const onOverload = (_ws, decision) => { overloads.push(decision); };

		expect(runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, () => 1, onOverload)).toBe(1);
		const rejected = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, () => 2, onOverload);
		expect(rejected).toBeUndefined();
		expect(isThenable(rejected)).toBe(false);
		expect(overloads).toHaveLength(1);
		expect(overloads[0]).toMatchObject({ ok: false, reason: 'rate_limit', scope: 'connection' });

		// Closed sockets skip onOverload synchronously.
		admission.close(ws);
		const closedRes = runAdmittedMessageWork(admission, ws, { data: new ArrayBuffer(4) }, () => 3, onOverload);
		expect(closedRes).toBeUndefined();
		expect(isThenable(closedRes)).toBe(false);
		expect(overloads).toHaveLength(1);
	});

	it('retains independent ArrayBuffer and Uint8Array payload copies synchronously when queued', async () => {
		const admission = createMessageAdmission({ perConnectionConcurrent: 1, maxQueue: 2 });
		const ws = fakeSocket();
		const gate = deferred();
		const seen = [];

		const first = runAdmittedMessageWork(admission, ws, { data: new Uint8Array([1]).buffer }, async (_ws, ctx) => {
			seen.push(new Uint8Array(ctx.data)[0]);
			await gate.promise;
			return 'first';
		}, () => {});
		expect(isThenable(first)).toBe(true);
		expect(admission.active).toBe(1);

		const abBacking = new Uint8Array([10, 20]);
		const queuedAb = runAdmittedMessageWork(admission, ws, { data: abBacking.buffer }, (_ws, ctx) => {
			expect(ctx.data).toBeInstanceOf(ArrayBuffer);
			seen.push(new Uint8Array(ctx.data)[0]);
			return 'second';
		}, () => {});

		const viewBacking = new Uint8Array([99, 30, 40, 99]);
		const subView = new Uint8Array(viewBacking.buffer, 1, 2);
		const queuedView = runAdmittedMessageWork(admission, ws, { data: subView }, (_ws, ctx) => {
			expect(ctx.data).toBeInstanceOf(Uint8Array);
			seen.push(ctx.data[0]);
			return 'third';
		}, () => {});

		// Mutate source buffers immediately after enqueue (simulating uWS buffer reuse).
		abBacking[0] = 0xff;
		viewBacking[1] = 0xfe;

		expect(admission.queued).toBe(2);
		gate.resolve();
		await expect(Promise.all([first, queuedAb, queuedView])).resolves.toEqual(['first', 'second', 'third']);
		expect(seen).toEqual([1, 10, 30]);
		expect(admission.active).toBe(0);
		expect(admission.queued).toBe(0);
	});

	it('runAdmittedMessageHook avoids Promise allocation when hook is absent or immediately rejected', async () => {
		const disabled = createMessageAdmission(undefined);
		const ws = fakeSocket();
		const absent = runAdmittedMessageHook(disabled, undefined, ws, { data: new ArrayBuffer(4) }, () => {});
		expect(absent).toBeUndefined();
		expect(isThenable(absent)).toBe(false);

		const strict = createMessageAdmission({ perConnectionRate: 1, rateWindowMs: 60_000 }, () => 0);
		const overloads = [];
		const first = runAdmittedMessageHook(strict, () => {}, ws, { data: new ArrayBuffer(4) }, (_w, d) => overloads.push(d));
		expect(isThenable(first)).toBe(false);
		const second = runAdmittedMessageHook(strict, () => {}, ws, { data: new ArrayBuffer(4) }, (_w, d) => overloads.push(d));
		expect(second).toBeUndefined();
		expect(isThenable(second)).toBe(false);
		expect(overloads).toHaveLength(1);
		await first;
	});
});
