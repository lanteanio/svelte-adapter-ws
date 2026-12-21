import { expect, it } from 'vitest';
import {
	CursorDecodeDict, CursorStreamEncodeDict, CURSOR_SCHEMA_VERSION_STREAM, decodeCursor, encodeCursor
} from '../src/plugins/cursor/codec.js';

it('decodes a known cursor in a single update without staging a map', () => {
	const encoder = new CursorStreamEncodeDict(() => 1000);
	const decoder = new CursorDecodeDict();
	const point = x => ({ key: 'a', data: { x, y: 2 } });
	const read = bytes => decodeCursor(bytes, decoder, CURSOR_SCHEMA_VERSION_STREAM)?.data;
	expect(read(encodeCursor('update', point(1), encoder))).toEqual(point(1));
	const frames = [2, 3, 5.5, 5.5].map(x => encodeCursor('update', point(x), encoder));

	const NativeMap = globalThis.Map;
	let maps = 0;
	// A proxy keeps instanceof working for the maps created above.
	globalThis.Map = new Proxy(NativeMap, {
		construct(target, args) {
			maps++;
			return Reflect.construct(target, args);
		}
	});
	try {
		new Map();
		expect(maps).toBe(1);
		expect(read(frames[0].subarray(0, -1))).toBeUndefined();
		expect(frames.map(read)).toEqual([2, 3, 5.5, 5.5].map(point));
		expect(maps).toBe(1);
	} finally {
		globalThis.Map = NativeMap;
	}
});
