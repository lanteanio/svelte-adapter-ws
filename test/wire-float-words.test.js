import { execFileSync } from 'node:child_process';
import { expect, it } from 'vitest';
import { BitReader, BitWriter } from '../src/runtime/wire-bits.js';
import {
	createStreamSlot, readSmoothValue, readStreamValue, writeSmoothValue, writeStreamValue
} from '../src/runtime/wire-stream.js';

// Keep both words in the small-integer range so boxing a number cannot be
// mistaken for allocating a pair. Disable inlining and escape analysis in
// the child, and sample the allocating form as a positive control.
it('reuses the float words on both stream paths', () => {
	const profile = execFileSync(process.execPath, ['--jitless', '--input-type=module', '-e', `
		import { Session } from 'node:inspector/promises';
		import { BitReader, BitWriter, f64ToWords } from './src/runtime/wire-bits.js';
		import { createStreamSlot, writeStreamValue, readStreamValue, writeSmoothValue, readSmoothValue } from './src/runtime/wire-stream.js';
		const session = new Session();
		session.connect();
		await session.post('HeapProfiler.enable');
		const a = 1 + Number.EPSILON, b = 1 + Number.EPSILON * 3;
		function sample(write, read) {
			const writer = new BitWriter(), enc = createStreamSlot();
			write(writer, enc, a);
			write(writer, enc, b);
			const reader = new BitReader(writer.finish()), dec = createStreamSlot();
			if (read(reader, dec) !== a || read(reader, dec) !== b || !reader.done) throw Error('round trip');
		}
		function control() { return f64ToWords(a); }
		function round() {
			control();
			sample(writeStreamValue, readStreamValue);
			sample(writeSmoothValue, readSmoothValue);
		}
		for (let i = 0; i < 32; i++) round();
		await session.post('HeapProfiler.startSampling', {
			samplingInterval: 64, includeObjectsCollectedByMinorGC: true, includeObjectsCollectedByMajorGC: true
		});
		for (let i = 0; i < 512; i++) round();
		const { profile } = await session.post('HeapProfiler.stopSampling');
		session.disconnect();
		const sites = [];
		function visit(node, parent) {
			const name = node.callFrame.functionName;
			if (node.selfSize && (name === 'readSpan' || name === 'f64ToWords')) sites.push([parent, name]);
			for (const child of node.children) visit(child, name);
		}
		visit(profile.head, '');
		console.log(JSON.stringify(sites));
	`], { encoding: 'utf8', cwd: new URL('..', import.meta.url) });
	expect(JSON.parse(profile)).toEqual([['control', 'f64ToWords']]);
});

it.each([
	['original', writeStreamValue, readStreamValue, '400921fb54442d18e07f00193de3bea0f4e3b0016fc2a2c515da33ff7ffffffffffff6401ffffffffffffec00000000000000040'],
	['Smooth', writeSmoothValue, readSmoothValue, 'a00490fdaa22168c503f800c9ef1df507a719800b7e151628aed11ffbffffffffffffa200fffffffffffff400000000000000020']
])('keeps %s bytes and the previous sample across nested bit operations', (_, write, read, hex) => {
	const values = [Math.PI, -Math.E, Number.MIN_VALUE, Number.MAX_VALUE, 1 + Number.EPSILON, 1 + 3 * Number.EPSILON];
	function nested() {
		const writer = new BitWriter(), enc = createStreamSlot();
		writeSmoothValue(writer, enc, 0.1);
		writeSmoothValue(writer, enc, 0.2);
		const reader = new BitReader(writer.finish()), dec = createStreamSlot();
		readSmoothValue(reader, dec);
		if (readSmoothValue(reader, dec) !== 0.2) throw Error('nested round trip');
	}
	class Writer extends BitWriter {
		writeBit(bit) { nested(); super.writeBit(bit); }
		writeBits(bits, n) { nested(); super.writeBits(bits, n); }
	}
	class Reader extends BitReader {
		readBit() { nested(); return super.readBit(); }
		readBits(n) { nested(); return super.readBits(n); }
	}
	const writer = new Writer(), enc = createStreamSlot();
	for (const value of values) write(writer, enc, value);
	const bytes = writer.finish();
	expect(Buffer.from(bytes).toString('hex')).toBe(hex);
	const reader = new Reader(bytes), dec = createStreamSlot();
	expect(values.map(() => read(reader, dec))).toEqual(values);
	expect(reader.done).toBe(true);

	const short = new Reader(bytes.subarray(0, 12)), slot = createStreamSlot();
	expect(read(short, slot)).toBe(values[0]);
	const previous = { ...slot };
	expect(() => read(short, slot)).toThrow(RangeError);
	expect(slot).toEqual(previous);
});
