import { describe, it, expect } from 'vitest';
import { encodeCell, decodeCell } from '../src/plugins/smooth/cell-codec.js';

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
