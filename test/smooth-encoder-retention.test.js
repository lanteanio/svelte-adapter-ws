import { expect, it, vi } from 'vitest';
import { encodeCell, decodeCell } from '../src/plugins/smooth/cell-codec.js';
import { encodeSmooth, decodeSmooth, SmoothEncodeDict, SmoothDecodeDict } from '../src/plugins/smooth/codec.js';
import { ByteWriter } from '../src/runtime/wire.js';

function payload(event, id, state) {
	const row = { key: 'p', data: state };
	return event === 'ack' ? { id, t: 10 * id, state } : event === 'update' ? row : { updates: [row] };
}

/** Size of the scratch buffer an encode starts with. */
function scratchBytes(encode) {
	let first;
	const ensure = ByteWriter.prototype._ensure;
	const spy = vi.spyOn(ByteWriter.prototype, '_ensure').mockImplementation(function (need) {
		first ??= this._buf.length;
		return ensure.call(this, need);
	});
	try {
		encode();
	} finally {
		spy.mockRestore();
	}
	return first;
}

it.each(['update', 'update-batch'])('shares one caller-owned %s baseline between connections', event => {
	const encoders = [new SmoothEncodeDict(() => 10), new SmoothEncodeDict(() => 10)];
	const baseline = enc => enc.baseline.get('p').state;
	for (const [index, state] of [
		{ hp: 10, name: 'a', inventory: { gold: 1 } },
		{ hp: 11, name: 'a', inventory: { gold: 1 } },
		{ hp: 11, name: 'b' }
	].entries()) {
		const data = payload(event, index + 1, state);
		for (const enc of encoders) expect(encodeSmooth(event, data, enc)).toBeInstanceOf(Uint8Array);
		expect(baseline(encoders[0])).toBe(state);
		expect(baseline(encoders[1])).toBe(state);
	}
});

it('isolates the ack baseline from in-place state mutations without leaking caller objects', () => {
	const enc = new SmoothEncodeDict(() => 10);
	const dec = new SmoothDecodeDict();
	const state = { hp: 10, items: ['a'] };
	const first = encodeSmooth('ack', payload('ack', 1, state), enc);
	expect(decodeSmooth(first, dec, 1).data.state).toEqual({ hp: 10, items: ['a'] });
	state.items.push('b');
	const second = encodeSmooth('ack', payload('ack', 2, state), enc);
	expect(decodeSmooth(second, dec, 1).data.state).toEqual({ hp: 10, items: ['a', 'b'] });
});

it('counts value nodes separately for every cell frame and acknowledgement', () => {
	const list = Array.from({ length: 1000 }, (_, i) => i);
	const cell = { key: 'p', t: 10, data: { list } };
	const cellBytes = encodeCell('update', cell);
	const enc = new SmoothEncodeDict(() => 10);
	const dec = new SmoothDecodeDict();
	for (let i = 1; i <= 100; i++) {
		expect(encodeCell('update', cell)).toEqual(cellBytes);
		const ack = encodeSmooth('ack', payload('ack', i, list), enc);
		// An array acknowledgement that overran the node limit would travel as JSON text.
		expect(Buffer.from(ack).includes('[0,1,2')).toBe(false);
		expect(decodeSmooth(ack, dec, 1).data.state).toEqual(list);
	}
});

it('returns the value nodes of a discarded cell group entry', () => {
	const list = Array.from({ length: 20000 }, (_, i) => i % 90);
	// The date forces this entry to JSON after its list was already written compactly.
	const dated = { list, when: new Date(0) };
	const entries = [
		{ key: 'a', data: dated },
		{ key: 'b', data: dated },
		{ key: 'c', data: { list } },
		{ key: 'd', data: { list } }
	];
	const group = encodeCell('cell-batch', { t: 10, entries });
	const compact = encodeCell('cell-batch', { t: 10, entries: entries.slice(2) });
	// Past the four-byte group header the last two entries match a group that never retried.
	expect(Buffer.from(group.slice(-(compact.length - 4)))).toEqual(Buffer.from(compact.slice(4)));
	expect(decodeCell(group).data.entries.map(entry => entry.data)).toEqual([
		{ list, when: dated.when.toJSON() }, { list, when: dated.when.toJSON() }, { list }, { list }
	]);
});

it('does not retain the scratch buffer of a large cell frame', () => {
	const small = () => encodeCell('update', { key: 'p', t: 10, data: { hp: 1 } });
	encodeCell('update', { key: 'p', t: 10, data: { text: '\u00e9'.repeat(100000) } });
	expect(scratchBytes(small)).toBeLessThanOrEqual(65536);
});

it.each([
	['text', { text: '\u00e9'.repeat(100000) }],
	['array', ['\u00e9'.repeat(100000)]],
	['numeric', Object.fromEntries(Array.from({ length: 40000 }, (_, i) => ['f' + i, i / 3]))]
])('does not retain the scratch buffer of a large %s acknowledgement', (_kind, state) => {
	encodeSmooth('ack', payload('ack', 1, state), new SmoothEncodeDict(() => 10));
	const enc = new SmoothEncodeDict(() => 10);
	expect(scratchBytes(() => encodeSmooth('ack', payload('ack', 1, ['ready']), enc))).toBeLessThanOrEqual(65536);
});
