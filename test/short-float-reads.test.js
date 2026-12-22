import { expect, it } from 'vitest';
import { decodeCell, encodeCell } from '../src/plugins/smooth/cell-codec.js';
import { decodeSmoothCommandBatch, encodeSmoothCommandBatch } from '../src/plugins/smooth/codec.js';
import { ByteReader } from '../src/runtime/wire.js';
import { decodeValue, encodeValue } from '../src/runtime/wire-value.js';

it('decodes the floats of a short frame without creating a view of it', () => {
	const point = encodeCell('update', { key: 'p', data: { x: 1.5, y: -2.25 }, t: 1 });
	const commands = encodeSmoothCommandBatch([{ id: 1, cmd: { dx: 1 / 7, dy: 0.5 } }]);
	const value = encodeValue([1 / 3, 0.25]);
	const long = encodeValue(Array.from({ length: 40 }, (_, i) => i + 0.1));

	const Native = globalThis.DataView;
	let views = 0;
	globalThis.DataView = new Proxy(Native, {
		construct(target, args) {
			views++;
			return Reflect.construct(target, args);
		}
	});
	try {
		expect(decodeCell(point).data.data).toEqual({ x: 1.5, y: -2.25 });
		expect(decodeSmoothCommandBatch(commands)).toEqual([{ id: 1, cmd: { dx: 1 / 7, dy: 0.5 } }]);
		expect(decodeValue(value)).toEqual([1 / 3, 0.25]);
		expect(views).toBe(0);
		expect(decodeValue(long)).toHaveLength(40);
		expect(views).toBe(1);
	} finally {
		globalThis.DataView = Native;
	}
});

it('refuses a detached payload before the first read', () => {
	const bytes = new Uint8Array(8);
	structuredClone(bytes.buffer, { transfer: [bytes.buffer] });
	expect(() => new ByteReader(bytes)).toThrow(TypeError);
	expect(new ByteReader(new Uint8Array()).done).toBe(true);
});
