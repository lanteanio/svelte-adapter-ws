import { describe, it, expect } from 'vitest';
import { encodeCell, decodeCell } from '../src/plugins/smooth/cell-codec.js';
import { encodeSmooth, decodeSmooth, SmoothEncodeDict, SmoothDecodeDict } from '../src/plugins/smooth/codec.js';

describe('CellSnap row identities', () => {
	it.each(['update', 'remove', 'cell-batch'])('writes the first valid numeric binding for %s without reading its alias', event => {
		let reads = 0;
		const row = {
			get entityId() { return ++reads === 1 ? 7 : 9; },
			get key() { throw new Error('an alias cannot override an entity id'); },
			t: 1, data: { x: 1, y: 2 }
		};
		const batch = event === 'cell-batch';
		const frame = encodeCell(event, batch ? { t: 1, entries: [row] } : row);
		const { data } = decodeCell(frame);
		expect(batch ? data.entries[0] : data).toMatchObject({ entityId: 7, key: '7' });
		expect(reads).toBe(1);
	});

	it.each(['alias', 0])('captures fallback key %s once for a grouped removal', key => {
		let reads = 0;
		const row = { entityId: -1, get key() { return ++reads === 1 ? key : 'other'; } };
		const frame = encodeCell('cell-batch', { t: 1, removes: [row] });
		const expected = typeof key === 'number' ? { key: String(key), entityId: key } : { key };
		expect(decodeCell(frame).data.entries).toEqual([{ event: 'remove', ...expected }]);
		expect(reads).toBe(1);
	});
});

describe('Smooth row identities', () => {
	it.each([
		['position', { x: 1, y: 2 }],
		['delta', { health: 42, name: 'player' }],
		['JSON', [1, 2]]
	])('retains the validated key for a %s update', (_kind, data) => {
		const enc = new SmoothEncodeDict(() => 10);
		let reads = 0;
		const row = { get key() { return ++reads === 1 ? 'a' : 'b'; }, data };
		const frame = encodeSmooth('update', row, enc);
		expect(decodeSmooth(frame, new SmoothDecodeDict(), 1).data).toEqual({ key: 'a', data });
		expect(reads).toBe(1);
	});

	it('keeps the original key when an application encoder changes the row', () => {
		const row = { key: 'a', data: 7 };
		const enc = new SmoothEncodeDict(() => 10, {
			encodeBinary(value) { row.key = 'b'; return Uint8Array.of(value); }
		});
		const dec = new SmoothDecodeDict({ decodeBinary: bytes => bytes[0] });
		const frame = encodeSmooth('update', row, enc);
		expect(decodeSmooth(frame, dec, 1).data).toEqual({ key: 'a', data: 7 });
	});

	it('removes the same key from the frame and the delta history', () => {
		const enc = new SmoothEncodeDict(() => 10);
		const dec = new SmoothDecodeDict();
		const send = (event, data) => decodeSmooth(encodeSmooth(event, data, enc), dec, 1).data;
		const row = { key: 'a', data: { health: 42 } };
		expect(send('update', row)).toEqual(row);
		let reads = 0;
		expect(send('remove', { get key() { return ++reads <= 2 ? 'a' : 'b'; } })).toEqual({ key: 'a' });
		expect(reads).toBe(1);
		expect(enc.baseline.has('a')).toBe(false);
		expect(send('update', row)).toEqual(row);
	});
});

describe('Smooth acknowledgement headers', () => {
	it.each([{ x: 1, y: 2 }, { health: 42 }, ['ready']])('uses the original id and timestamp for state %j', (state) => {
		const enc = new SmoothEncodeDict(() => 10);
		const dec = new SmoothDecodeDict();
		let ids = 0;
		let stamps = 0;
		const frame = encodeSmooth('ack', {
			get id() { return ++ids; },
			get t() { return ++stamps * 10; },
			state
		}, enc);
		expect(decodeSmooth(frame, dec, 1).data).toEqual({ id: 1, t: 10, state });
		expect([ids, stamps]).toEqual([1, 1]);
		const next = { id: 2, t: 20, state };
		expect(decodeSmooth(encodeSmooth('ack', next, enc), dec, 1).data).toEqual(next);
	});

	it('keeps position frames independent through nested and later writes', () => {
		const enc = new SmoothEncodeDict(() => 10);
		const first = { id: 1, t: 10, state: { x: 1, y: 2 } };
		const second = { id: 2, t: 20, state: { x: -3, y: 5 } };
		let nested;
		let stamp = null;
		Object.defineProperty(enc, 'lastAckT', {
			get() { return stamp; },
			set(value) {
				stamp = value;
				nested = encodeSmooth('ack', second, new SmoothEncodeDict(() => 20));
			}
		});
		const frame = encodeSmooth('ack', first, enc);
		encodeSmooth('ack', first, new SmoothEncodeDict(() => 10));
		for (const [bytes, expected] of [[frame, first], [nested, second]]) {
			expect(bytes.buffer.byteLength).toBe(bytes.byteLength);
			expect(decodeSmooth(bytes, new SmoothDecodeDict(), 1).data).toEqual(expected);
		}
	});
});
