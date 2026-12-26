import { expect, it, vi } from 'vitest';
import { decodeCell, encodeCell } from '../src/plugins/smooth/cell-codec.js';
import { decodeSmooth, encodeSmooth, SmoothDecodeDict, SmoothEncodeDict } from '../src/plugins/smooth/codec.js';

it('drops the remaining template fields when a wide record renames one of them', () => {
	const fields = name => Object.fromEntries(Array.from({ length: 40 }, (_, i) => [i === 5 ? name : 'reuse' + i, i]));
	const read = data => decodeCell(encodeCell('update', { key: 'p', data, t: 1 })).data.data;
	for (let i = 0; i < 3; i++) expect(read(fields('reuse5'))).toEqual(fields('reuse5'));
	const renamed = read(fields('other'));
	expect(renamed).toEqual(fields('other'));
	expect(Object.keys(renamed)).toEqual(Object.keys(fields('other')));
});

it('looks up the streams again when an entity returns between two groups', () => {
	const encoder = new SmoothEncodeDict(() => 1), decoder = new SmoothDecodeDict();
	const row = (key, x) => ({ key, data: { x, hp: 100 - x, name: key } });
	const group = x => ['update-batch', { updates: [row('a', x), row('b', x)] }];
	for (const [event, data] of [
		group(1), group(2), group(3), group(4),
		['remove', { key: 'a' }], ['update', row('a', 50)], ['update', row('a', 52)],
		group(5), group(6)
	]) expect(decodeSmooth(encodeSmooth(event, data, encoder), decoder)).toMatchObject({ event, data });
});

it('reads the current streams after a group that adds or removes an entity', () => {
	const encoder = new SmoothEncodeDict(() => 1), decoder = new SmoothDecodeDict();
	const group = (x, extra = []) => {
		const updates = [...['a', 'b'].map(key => ({ key, data: { x, hp: 100 - x } })), ...extra];
		expect(decodeSmooth(encodeSmooth('update-batch', { updates }, encoder), decoder)?.data).toEqual({ updates });
	};
	for (const x of [1, 3, 6]) group(x);
	group(10, [{ key: 'c', data: { x: 1 } }]);
	for (const x of [15, 21]) group(x);
	group(28, [{ key: 'c', remove: true }]);
	for (const x of [36, 45]) group(x);
});
