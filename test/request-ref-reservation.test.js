import { expect, it } from 'vitest';
import { reserveRequestRef } from '../src/runtime/utils/request-outcome.js';

it('skips refs that an earlier runtime copy holds without a recorded floor', () => {
	// An older copy registers pending entries directly and records no floor.
	const pending = new Map([[1, {}], [2, {}]]);
	expect(reserveRequestRef(pending, 1)).toBe(3);
	pending.set(3, {});
	expect(reserveRequestRef(pending, 1)).toBe(4);
});

it('keeps refs above the recorded floor after earlier requests settle', () => {
	const pending = new Map();
	expect(reserveRequestRef(pending, 1)).toBe(1);
	expect(reserveRequestRef(pending, 1)).toBe(2);
	pending.clear();
	expect(reserveRequestRef(pending, 1)).toBe(3);
});
