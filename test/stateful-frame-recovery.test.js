import { describe, expect, it } from 'vitest';
import { BitReader, BitWriter } from '../src/runtime/wire-bits.js';
import { createStreamSlot, readStreamValue, writeStreamValue } from '../src/runtime/wire-stream.js';

describe('v1 temporal samples', () => {
	it.each([0x7ff80000, 0x7ff00000, 0xfff00000])('keeps the first sample open after non-finite high word %i', hi => {
		const bad = new BitWriter();
		bad.writeBits(hi, 32);
		bad.writeBits(0, 32);
		const slot = createStreamSlot();
		expect(() => readStreamValue(new BitReader(bad.finish()), slot)).toThrow(RangeError);
		expect(slot.has).toBe(false);
		const valid = new BitWriter();
		writeStreamValue(valid, createStreamSlot(), 1.5);
		expect(readStreamValue(new BitReader(valid.finish()), slot)).toBe(1.5);
	});

	it.each([
		['window reuse before assignment', 1.5, [[0b110, 3]]],
		['window beyond the word', 1.5, [[0b111, 3], [63, 6], [63, 6], [0, 32], [0, 32]]],
		['XOR result is NaN', 1.5, [[0b111, 3], [1, 6], [0, 6], [1, 1]]],
		['short window payload', 1.5, [[0b111, 3], [2, 6], [29, 6], [5, 3]]],
		['integer delta after a fraction', 1.5, [[0, 2]]],
		['integer overflow', Number.MAX_SAFE_INTEGER, [[0b010, 3], [1, 7]]]
	])('retains the previous sample and window after %s', (_, first, fields) => {
		const bits = new BitWriter();
		const enc = createStreamSlot();
		writeStreamValue(bits, enc, first);
		for (const [value, width] of fields) bits.writeBits(value, width);
		const input = new BitReader(bits.finish());
		const slot = createStreamSlot();
		expect(readStreamValue(input, slot)).toBe(first);
		const saved = { ...slot };
		expect(() => readStreamValue(input, slot)).toThrow(RangeError);
		expect(slot).toEqual(saved);
		const next = new BitWriter();
		writeStreamValue(next, enc, 2.5);
		expect(readStreamValue(new BitReader(next.finish()), slot)).toBe(2.5);
	});
});
