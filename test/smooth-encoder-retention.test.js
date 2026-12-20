import { expect, it, vi } from 'vitest';
import { encodeCell, decodeCell } from '../src/plugins/smooth/cell-codec.js';
import { encodeSmooth, decodeSmooth, SmoothEncodeDict, SmoothDecodeDict } from '../src/plugins/smooth/codec.js';
import { ByteWriter } from '../src/runtime/wire.js';

function payload(event, id, state) {
	const row = { key: 'p', data: state };
	return event === 'ack' ? { id, t: 10 * id, state } : event === 'update' ? row : { updates: [row] };
}

function acknowledgements() {
	const enc = new SmoothEncodeDict(() => 10), dec = new SmoothDecodeDict();
	return (id, state) => {
		const frame = encodeSmooth('ack', payload('ack', id, state), enc);
		expect(frame).toBeInstanceOf(Uint8Array);
		return decodeSmooth(frame, dec, 1).data.state;
	};
}

it.each(['ack', 'update', 'update-batch'])('does not revisit an old getter when comparing or removing a field in %s', event => {
	const enc = new SmoothEncodeDict(() => 10), dec = new SmoothDecodeDict();
	function exchange(id, state) {
		const bytes = encodeSmooth(event, payload(event, id, state), enc);
		// An update must resend even a matching literal from a previous getter.
		if (id === 2 && event !== 'ack') expect(Buffer.from(bytes).includes('first')).toBe(true);
		const data = decodeSmooth(bytes, dec).data;
		return event === 'ack' ? data.state : event === 'update' ? data.data : data.updates[0].data;
	}
	let reads = 0;
	function current(value) {
		if (++reads > 3) throw Error('expired row');
		return value;
	}
	expect(exchange(1, {
		get label() { return current('first'); },
		get score() { return current(Math.PI); },
		get extra() { return current('removed'); }
	})).toEqual({ label: 'first', score: Math.PI, extra: 'removed' });
	expect(exchange(2, { label: 'first', score: Math.PI })).toEqual({ label: 'first', score: Math.PI });
	expect(exchange(3, { score: Math.E })).toEqual({ score: Math.E });
	expect(reads).toBe(3);
});

it('reads nested ACK getters in the current key order', () => {
	const ack = acknowledgements();
	expect(ack(1, { info: { a: 1, b: 2 } })).toEqual({ info: { a: 1, b: 2 } });
	let reads = 0;
	const info = { get b() { return ++reads; }, get a() { return ++reads; } };
	expect(ack(2, { info })).toEqual({ info: { b: 1, a: 2 } });
	expect(reads).toBe(2);
});

it('keeps the first ACK read when a proxy changes its key order during encoding', () => {
	const ack = acknowledgements();
	ack(1, { info: { x: 0, y: 0 } });
	let reads = 0;
	const info = new Proxy({ get x() { return ++reads; }, get y() { return ++reads; } }, {
		ownKeys: () => reads ? ['y', 'x'] : ['x', 'y']
	});
	expect(ack(2, { info })).toEqual({ info: { x: 1, y: 2 } });
	expect(reads).toBe(2);
});

it.each(['object', 'array'])('keeps each %s occurrence when a later ACK field needs JSON', kind => {
	const ack = acknowledgements();
	const make = n => kind === 'array' ? [n] : { hp: n };
	expect(ack(1, { a: make(1), b: make(1) })).toEqual({ a: make(1), b: make(1) });
	let reads = 0;
	const live = Object.defineProperty(make(0), kind === 'array' ? 0 : 'hp', {
		enumerable: true, get() { return ++reads; }
	});
	// The first occurrence matches the baseline. The next one changes.
	expect(ack(2, { a: live, b: live, date: new Date(0) })).toEqual({
		a: make(1), b: make(2), date: '1970-01-01T00:00:00.000Z'
	});
	expect(reads).toBe(2);
	expect(ack(3, { a: make(1), b: make(3) })).toEqual({ a: make(1), b: make(3) });
});

it.each(['first', 'seeded', 'changed', 'array'])('preserves the original array length when a getter resizes it during ACK encoding (%s)', mode => {
	for (const length of [1, 3]) for (const json of [false, true]) {
		const ack = acknowledgements();
		if (mode === 'seeded') ack(1, { info: [1, 2] });
		if (mode === 'changed') ack(1, { nested: { x: 1, info: [1, 2] } });
		const info = [1, 2];
		let reads = 0;
		Object.defineProperty(info, 0, {
			get() { info.length = length; return ++reads; }
		});
		const date = json ? new Date(0) : undefined;
		const state = ack(2, mode === 'array' ? [info, date]
			: mode === 'changed' ? { nested: { x: 2, info }, date } : { info, date });
		const result = mode === 'array' ? state[0] : mode === 'changed' ? state.nested.info : state.info;
		expect(result).toStrictEqual(length === 1 ? [1, null] : [1, 2]);
		if (json) expect(mode === 'array' ? state[1] : state.date).toBe('1970-01-01T00:00:00.000Z');
		expect(reads).toBe(1);
		expect(ack(3, { info: [1, 3] })).toEqual({ info: [1, 3] });
	}
});

it('calls a captured serializer with its receiver even when it shadows call', () => {
	let reads = 0;
	function serialize(key) { return this.name + '/' + key; }
	serialize.call = null;
	const field = { name: 'player', get toJSON() { reads++; return serialize; } };
	const frame = encodeSmooth('update', payload('update', 1, { field }), new SmoothEncodeDict(() => 10));
	expect(frame).toBeInstanceOf(Uint8Array);
	expect(decodeSmooth(frame, new SmoothDecodeDict(), 1).data.data).toEqual({ field: 'player/field' });
	expect(reads).toBe(1);
});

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

it('keeps acknowledgement literals through a nested write, JSON retry and later buffer reuse', () => {
	const enc = new SmoothEncodeDict(() => 10), dec = new SmoothDecodeDict();
	const send = (id, state) => encodeSmooth('ack', payload('ack', id, state), enc);
	let inner, reads = 0;
	const outer = send(2, { name: 'outside', info: { get x() {
		reads++;
		inner = send(1, { name: 'inside', keys: [1, 2] });
		return 42;
	} } });
	const json = send(3, { name: 'retry', time: new Date(0) });
	expect(send(4, { name: 'unused', data: { toJSON() { throw new Error('stop'); } } })).toBeNull();
	const next = send(5, { name: 'outside', info: { x: 43 } });
	expect(reads).toBe(1);
	const receive = frame => decodeSmooth(frame, dec, 1).data.state;
	expect(receive(inner)).toEqual({ name: 'inside', keys: [1, 2] });
	expect(receive(outer)).toEqual({ name: 'outside', info: { x: 42 } });
	expect(receive(json)).toEqual({ name: 'retry', time: '1970-01-01T00:00:00.000Z' });
	expect(receive(next)).toEqual({ name: 'outside', info: { x: 43 } });
	expect(enc._singlePlan.buffer).toBeNull();
	expect(enc._singlePlan.litBytes).toBeNull();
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
