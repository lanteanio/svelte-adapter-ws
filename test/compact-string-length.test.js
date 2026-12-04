import { describe, expect, it } from 'vitest';
import { ByteReader, ByteWriter } from '../src/runtime/wire.js';

describe('compact string length validation', () => {
	it.each([NaN, Infinity, Number.MAX_SAFE_INTEGER + 1])('rejects a decoded length of %s', (length) => {
		const reader = new ByteReader(new Uint8Array(8));
		reader.varint = () => length;
		expect(() => reader.str()).toThrow(RangeError);
	});

	it('accepts a UTF-8 string that uses all remaining bytes', () => {
		const writer = new ByteWriter();
		writer.str('caf\u00e9');
		const reader = new ByteReader(writer.take());
		expect(reader.str()).toBe('caf\u00e9');
		expect(reader.done).toBe(true);
	});
});
