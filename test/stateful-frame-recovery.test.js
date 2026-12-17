import { describe, expect, it } from 'vitest';
import {
	CURSOR_SCHEMA_VERSION_DICT, CURSOR_SCHEMA_VERSION_TIME, CURSOR_SCHEMA_VERSION_STREAM,
	CursorDecodeDict, CursorStreamEncodeDict, encodeCursor, decodeCursor
} from '../src/plugins/cursor/codec.js';
import {
	OP_STATE, OP_XY, OP_STATE_DELTA, OP_STATE_DELTA_SAME,
	SmoothEncodeDict, SmoothDecodeDict, encodeSmooth, decodeSmooth,
	encodeSmoothCommandBatch, decodeSmoothCommandBatch
} from '../src/plugins/smooth/codec.js';
import { ByteReader, ByteWriter } from '../src/runtime/wire.js';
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
		['window reuse before assignment with a full payload', 1.5, [[0b110, 3], [0, 32], [1, 32]]],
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

it('accepts a complete command batch and rejects bytes beyond the last command', () => {
	const batch = [{ id: 2, cmd: 'left' }, { id: 4, cmd: 'right' }];
	const payload = encodeSmoothCommandBatch(batch);
	expect(decodeSmoothCommandBatch(withExtraByte(payload))).toBeNull();
	expect(decodeSmoothCommandBatch(payload)).toEqual(batch);
});

it.each([128, 129])('reads floats inside an offset slice of %i bytes', length => {
	const bytes = new Uint8Array(length + 7).fill(255);
	const view = new DataView(bytes.buffer);
	view.setFloat32(4, -1.25);
	view.setFloat64(8, 1 / 3);
	view.setUint32(16, 0x80000000);
	view.setUint32(20, 0x7f800000);
	view.setUint32(24, 0x7fc00000);
	const r = new ByteReader(bytes.subarray(3, length + 3));
	expect(r.u8()).toBe(255);
	expect(r.f32()).toBe(-1.25);
	expect(r.f64()).toBe(1 / 3);
	expect(r.f32()).toBe(-0);
	expect(r.f32()).toBe(Infinity);
	expect(r.f32()).toBeNaN();
	expect(r.remaining).toBe(length - 25);
	r.pos = length - 3;
	expect(() => r.f32()).toThrow(RangeError);
	expect(r.remaining).toBe(3);
	expect(() => r.f64()).toThrow(RangeError);
	expect(r.remaining).toBe(3);
});

it('rejects a detached buffer before decoding a frame', () => {
	const detached = new Uint8Array(8);
	structuredClone(detached.buffer, { transfer: [detached.buffer] });
	expect(() => new ByteReader(detached)).toThrow(TypeError);
});

it('keeps the previous cursor stream until a staged replacement and its references finish', () => {
	let tick = 0;
	const encoder = new CursorStreamEncodeDict(() => ++tick, 1);
	const decoder = new CursorDecodeDict(1);
	const read = bytes => decodeCursor(bytes, decoder, CURSOR_SCHEMA_VERSION_STREAM);
	const point = (key, x) => ({ key, data: { x, y: -2 } });
	const first = encodeCursor('update', point('a', 1), encoder);
	expect(read(first)?.data.key).toBe('a');
	const replacement = encodeCursor('bulk', [point('b', 8), point('b', 9)], encoder);
	expect(read(replacement.subarray(0, -1))).toBeNull();
	expect(decoder.byId.get(0)).toBe('a');
	expect(decoder.slots.get('a').x.prev).toBe(1);
	const padded = new Uint8Array(replacement.length + 7).fill(255);
	padded.set(replacement, 3);
	expect(read(padded.subarray(3, -4))?.data).toEqual([point('b', 8), point('b', 9)]);
	expect(decoder.slots.has('a')).toBe(false);
	const next = encodeCursor('update', point('b', 10), encoder);
	expect(read(withExtraByte(next))).toBeNull();
	expect(decoder.slots.get('b').x.prev).toBe(9);
	expect(read(next)?.data).toEqual(point('b', 10));
});

describe('cursor frame completion', () => {
	it.each(['update', 'bulk'])('reads a %s position once before advancing the stream', event => {
		let t = 0;
		const enc = new CursorStreamEncodeDict(() => ++t);
		const dec = new CursorDecodeDict();
		const send = data => {
			const entry = { key: 'p', data };
			const payload = encodeCursor(event, event === 'update' ? entry : [entry], enc);
			const frame = decodeCursor(payload, dec, CURSOR_SCHEMA_VERSION_STREAM);
			return event === 'update' ? frame?.data : frame?.data[0];
		};
		let reads = 0;
		expect(send({ get x() { return ++reads > 2 ? Infinity : 10; }, y: 1 })).toEqual({ key: 'p', data: { x: 10, y: 1 } });
		expect(reads).toBe(1);
		expect(send({ x: 11, y: 2 })).toEqual({ key: 'p', data: { x: 11, y: 2 } });
	});

	it.each(['join', 'catalog'])('leaves the dictionary unchanged after a non-JSON %s user', event => {
		const enc = new CursorStreamEncodeDict(() => 1);
		const dec = new CursorDecodeDict();
		const entry = { key: 'p', user: { toJSON() {} } };
		expect(encodeCursor(event, event === 'join' ? entry : [entry], enc)).toBeNull();
		const next = { key: 'p', data: { x: 1, y: 2 } };
		expect(decodeCursor(encodeCursor('update', next, enc), dec, CURSOR_SCHEMA_VERSION_STREAM)?.data).toEqual(next);
	});

	it.each(['remove', 'join', 'catalog'])('keeps the original %s key across property reads', event => {
		const enc = new CursorStreamEncodeDict(() => 1);
		const dec = new CursorDecodeDict();
		let reads = 0;
		const entry = { get key() { return ++reads === 1 ? 'p' : 'different'; }, user: null };
		const payload = encodeCursor(event, event === 'catalog' ? [entry] : entry, enc);
		const frame = decodeCursor(payload, dec, CURSOR_SCHEMA_VERSION_STREAM);
		expect((event === 'catalog' ? frame?.data[0] : frame?.data)?.key).toBe('p');
	});

	it('keeps negative zero and the sign of later positions on one stream', () => {
		let time = 0;
		const enc = new CursorStreamEncodeDict(() => ++time);
		const dec = new CursorDecodeDict();
		for (const x of [1, -0, 0.5, -0.5, 2, -0, 0, 1]) {
			const payload = encodeCursor('update', { key: 'p', data: { x, y: 1 } }, enc);
			const frame = decodeCursor(payload, dec, CURSOR_SCHEMA_VERSION_STREAM);
			expect(frame.data.data.x).toBe(x);
		}
	});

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

describe('single Smooth updates', () => {
	it.each([
		[OP_STATE, [1, 2, 3]],
		[OP_XY, { x: 1.5, y: 2.5 }],
		[OP_STATE_DELTA, { tag: 'hello' }]
	])('retains the initial stamp and keys after a partial or extended update (opcode %i)', (op, data) => {
		const dec = new SmoothDecodeDict();
		const row = { key: 'a', data };
		const frame = encodeSmooth('update', row, new SmoothEncodeDict(() => 200));
		expect(frame[0]).toBe(op);
		expect(decodeSmooth(withExtraByte(frame), dec)).toBeNull();
		if (op === OP_STATE) {
			const bad = frame.slice();
			bad[bad.length - 1] = 0x78;
			expect(decodeSmooth(bad, dec)).toBeNull();
		}
		expect(dec.lastT).toBe(-1);
		expect(dec.byId.size).toBe(0);
		expect(dec.fields.byId.size).toBe(0);
		expect(dec.baseline.size).toBe(0);
		expect(decodeSmooth(frame, dec)).toEqual({ event: 'update', data: row, t: 200 });
	});

	it.each([NaN, Infinity, -Infinity])('discards an XY pair containing %s', x => {
		const dec = new SmoothDecodeDict();
		const w = new ByteWriter();
		w.u8(OP_XY);
		w.varint(200);
		w.varint(0);
		w.varint(0);
		w.str('a');
		w.f32(x);
		w.f32(1);
		expect(decodeSmooth(w.take(), dec)).toBeNull();
		expect(dec.byId.size).toBe(0);
		expect(dec.lastT).toBe(-1);
	});

	it('can retry a delta, its repeat set and removal on the same connection', () => {
		let t = 100;
		const enc = new SmoothEncodeDict(() => (t += 16));
		const dec = new SmoothDecodeDict();
		const key = 'a';
		let previous = { tag: 'hello' };
		const update = data => encodeSmooth('update', { key, data }, enc);
		expect(decodeSmooth(update(previous), dec)?.data).toEqual({ key, data: previous });
		for (let i = 0; i < 3; i++) {
			const data = { tag: 'hello', x: 10 + i, y: 20 + i };
			const frame = update(data);
			expect(frame[0]).toBe(i ? OP_STATE_DELTA_SAME : OP_STATE_DELTA);
			const fields = [...dec.fields.byId];
			expect(decodeSmooth(withExtraByte(frame), dec)).toBeNull();
			expect(decodeSmooth(frame.subarray(0, -1), dec)).toBeNull();
			if (i === 2) {
				const dirty = frame.slice();
				dirty[dirty.length - 1] |= 1;
				expect(decodeSmooth(dirty, dec)).toBeNull();
			}
			expect(dec.lastT).toBe(t - 16);
			expect([...dec.fields.byId]).toEqual(fields);
			expect(dec.baseline.get(key)).toEqual(previous);
			if (i) expect(dec.slots.get(key).get('x').prev).toBe(previous.x);
			else expect(dec.slots.size).toBe(0);
			expect(decodeSmooth(frame, dec)).toEqual({ event: 'update', data: { key, data }, t });
			previous = data;
		}
		// Introducing z after x and y must consume both existing streams once.
		previous = { tag: 'hello', x: 13, y: 23, z: 30 };
		const extended = update(previous);
		expect(extended[0]).toBe(OP_STATE_DELTA);
		expect(decodeSmooth(extended, dec)).toEqual({ event: 'update', data: { key, data: previous }, t });
		const remove = encodeSmooth('remove', { key }, enc);
		expect(decodeSmooth(withExtraByte(remove), dec)).toBeNull();
		expect(dec.baseline.get(key)).toEqual(previous);
		expect(dec.slots.has(key)).toBe(true);
		expect(dec.lastNum.has(key)).toBe(true);
		expect(decodeSmooth(remove, dec)).toEqual({ event: 'remove', data: { key } });
		expect(dec.baseline.has(key)).toBe(false);
	});

	it('rejects extra bytes when a delta adds a numeric field to existing streams', () => {
		let t = 100;
		const enc = new SmoothEncodeDict(() => (t += 16));
		const dec = new SmoothDecodeDict();
		const key = 'a';
		const update = data => encodeSmooth('update', { key, data }, enc);
		for (const data of [{ tag: 'k', x: 1, y: 2 }, { tag: 'k', x: 2, y: 3 }]) {
			expect(decodeSmooth(update(data), dec)?.data).toEqual({ key, data });
		}
		const data = { tag: 'k', x: 3, y: 4, z: 5 };
		const frame = update(data);
		expect(frame[0]).toBe(OP_STATE_DELTA);
		const view = () => ({
			lastT: dec.lastT, fields: [...dec.fields.byId], baseline: dec.baseline.get(key),
			streams: [...dec.slots.get(key).keys()], x: dec.slots.get(key).get('x').prev
		});
		const before = view();
		expect(decodeSmooth(withExtraByte(frame), dec)).toBeNull();
		const dirty = frame.slice();
		dirty[dirty.length - 1] |= 1;
		expect(decodeSmooth(dirty, dec)).toBeNull();
		expect(view()).toEqual(before);
		expect(decodeSmooth(frame, dec)).toEqual({ event: 'update', data: { key, data }, t });
	});

	it('evicts the oldest key only when the replacement frame completes', () => {
		const enc = new SmoothEncodeDict(() => 100, 2);
		const dec = new SmoothDecodeDict(2);
		for (const [key, x] of [['a', 1], ['b', 2], ['c', 3]]) {
			const row = { key, data: { x, tag: key } };
			const frame = encodeSmooth('update', row, enc);
			if (key === 'c') {
				expect(decodeSmooth(frame.subarray(0, -1), dec)).toBeNull();
				expect([...dec.baseline.keys()]).toEqual(['a', 'b']);
			}
			expect(decodeSmooth(frame, dec)?.data).toEqual(row);
		}
		expect([...dec.baseline.keys()]).toEqual(['b', 'c']);
	});
});

describe('stream value encoding', () => {
	it('falls back to the float encoding for an integer difference that is not exact', () => {
		const values = [1, -0, -0, 0.125, -0, 0, -1, Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER];
		const bw = new BitWriter();
		const enc = createStreamSlot();
		for (const value of values) writeStreamValue(bw, enc, value);
		const br = new BitReader(bw.finish());
		const dec = createStreamSlot();
		expect(values.map(() => readStreamValue(br, dec))).toEqual(values);
		const slot = Object.assign(createStreamSlot(), { has: true, prev: -1, prevDelta: Number.MAX_SAFE_INTEGER });
		const w = new BitWriter();
		writeStreamValue(w, slot, Number.MAX_SAFE_INTEGER);
		expect(new BitReader(w.finish()).readBit()).toBe(1);
		expect(slot.prevDelta).toBe(0);
	});

	it('refuses a nonfinite value without advancing the slot', () => {
		for (const value of [Infinity, -Infinity, NaN]) {
			const slot = createStreamSlot();
			expect(() => writeStreamValue(new BitWriter(), slot, value)).toThrow(RangeError);
			expect(slot).toEqual(createStreamSlot());
		}
	});
});
