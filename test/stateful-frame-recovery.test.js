import { describe, expect, it } from 'vitest';
import {
	CURSOR_SCHEMA_VERSION_DICT, CURSOR_SCHEMA_VERSION_TIME, CURSOR_SCHEMA_VERSION_STREAM,
	CursorDecodeDict, CursorStreamEncodeDict, encodeCursor, decodeCursor
} from '../src/plugins/cursor/codec.js';
import { ByteWriter } from '../src/runtime/wire.js';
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

function withExtraByte(frame) {
	const extra = new Uint8Array(frame.length + 1);
	extra.set(frame);
	return extra;
}

describe('cursor frame completion', () => {
	it.each([
		['update', { key: 'a', data: { x: 1, y: 2 } }],
		['bulk', [{ key: 'a', data: { x: 1, y: 2 } }]],
		['join', { key: 'a', user: { name: 'A' } }],
		['catalog', [{ key: 'a', user: { name: 'A' } }]],
		['remove', { key: 'a' }]
	])('requires the exact end of a raw %s', (event, data) => {
		const frame = encodeCursor(event, data);
		expect(decodeCursor(withExtraByte(frame))).toBeNull();
		expect(decodeCursor(frame)).toEqual({ event, data });
	});

	it.each([NaN, Infinity, -Infinity])('discards %s before committing stamped or bulk keys', bad => {
		const dict = new CursorDecodeDict();
		for (const bulk of [false, true]) {
			const w = new ByteWriter();
			w.u8(bulk ? 2 : 1);
			w.varint(bulk ? 1 : 100);
			w.varint(0);
			w.varint(0);
			w.str('a');
			w.f32(bulk ? 1 : bad);
			w.f32(bulk ? bad : 1);
			expect(decodeCursor(w.take(), dict, bulk ? CURSOR_SCHEMA_VERSION_DICT : CURSOR_SCHEMA_VERSION_TIME)).toBeNull();
			expect(dict.byId.size).toBe(0);
			expect(dict.lastT).toBe(-1);
		}
	});

	it('preserves stream positions, keys and time until the last byte and padding are checked', () => {
		let t = 1000;
		const enc = new CursorStreamEncodeDict(() => (t += 16));
		const dec = new CursorDecodeDict();
		const read = bytes => decodeCursor(bytes, dec, CURSOR_SCHEMA_VERSION_STREAM);
		for (let i = 0; i < 3; i++) {
			const data = { key: 's1', data: { x: 10 + i, y: 20 + i } };
			const frame = encodeCursor('update', data, enc);
			if (i === 0) {
				expect(read(withExtraByte(frame))).toBeNull();
				expect(dec.byId.size).toBe(0);
				expect(dec.slots.size).toBe(0);
				expect(dec.lastT).toBe(-1);
			}
			if (i === 2) {
				const dirty = frame.slice();
				dirty[dirty.length - 1] |= 1;
				expect(read(dirty)).toBeNull();
				expect(dec.slots.get('s1').x.prev).toBe(11);
				expect(dec.lastT).toBe(t - 16);
			}
			expect(read(frame)).toEqual({ event: 'update', data, t });
		}
		const empty = encodeCursor('bulk', [], enc);
		expect(read(withExtraByte(empty))).toBeNull();
		expect(dec.lastT).toBe(t - 16);
		expect(read(empty)).toEqual({ event: 'bulk', data: [], t });
	});
});
