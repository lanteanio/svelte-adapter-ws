// What finding an item's container costs, and which containers an update may
// name. Both are measured through admitUpdate. The cost is a count of
// `doc.share` entries visited, so machine load cannot change the result.

import { afterEach, describe, expect, it, vi } from 'vitest';
import * as Y from 'yjs';
import { createCrdtAuthority } from '../src/plugins/crdt/replica.js';

const walk = vi.hoisted(() => ({ steps: 0, encodes: 0, encoding: false }));

vi.mock(import('yjs'), async (importOriginal) => {
	const actual = await importOriginal();
	class CountingShare extends Map {
		*[Symbol.iterator]() {
			for (const entry of super.entries()) {
				if (!walk.encoding) walk.steps++;
				yield entry;
			}
		}
		entries() { return this[Symbol.iterator](); }
		*keys() { for (const [key] of this) yield key; }
		*values() { for (const [, value] of this) yield value; }
		forEach(fn, self) { for (const [key, value] of this) fn.call(self, value, key, this); }
	}
	return {
		...actual,
		Doc: class extends actual.Doc {
			constructor(options) {
				super(options);
				this.share = new CountingShare();
			}
		},
		// Yjs itself searches the root map for every root item it encodes.
		// Count those calls apart from the lookups made by the admission.
		encodeStateAsUpdate(...args) {
			walk.encodes++;
			walk.encoding = true;
			try { return actual.encodeStateAsUpdate(...args); } finally { walk.encoding = false; }
		}
	};
});

/** @param {number[]} out @param {number} n */
function varUint(out, n) {
	while (n > 127) { out.push((n & 127) | 128); n = Math.floor(n / 128); }
	out.push(n);
}

/** @param {number[]} out @param {string} text */
function varString(out, text) {
	const bytes = Buffer.from(text);
	varUint(out, bytes.length);
	out.push(...bytes);
}

/**
 * Encode list items of one client. Every reference points at client 1.
 * @param {number} client
 * @param {number} clock
 * @param {Array<{ left?: number, right?: number, parent?: number, root?: string, sub?: string, length?: number }>} items
 */
function frame(client, clock, items) {
	const out = [];
	varUint(out, 1);
	varUint(out, items.length);
	varUint(out, client);
	varUint(out, clock);
	for (const { left, right, parent, root, sub, length = 1 } of items) {
		const anchored = left !== undefined || right !== undefined;
		out.push(8 | (left !== undefined ? 128 : 0) | (right !== undefined ? 64 : 0) | (sub !== undefined ? 32 : 0));
		for (const anchor of [left, right]) {
			if (anchor !== undefined) { varUint(out, 1); varUint(out, anchor); }
		}
		if (!anchored) {
			if (root !== undefined) { varUint(out, 1); varString(out, root); }
			else { varUint(out, 0); varUint(out, 1); varUint(out, /** @type {number} */ (parent)); }
			if (sub !== undefined) varString(out, sub);
		}
		varUint(out, length);
		for (let i = 0; i < length; i++) out.push(125, 0);
	}
	varUint(out, 0);
	return Uint8Array.from(out);
}

/** @type {Array<{ destroy(): void }>} */
const open = [];
afterEach(() => { for (const item of open.splice(0)) item.destroy(); });

/** @param {Uint8Array} state @param {object} [options] */
async function authorityWith(state, options) {
	const authority = createCrdtAuthority({ persist: { load: () => state }, ...options });
	open.push(authority);
	await authority.acquire('t');
	return authority;
}

describe('container lookups', () => {
	/** @param {number} roots @param {number} count */
	async function measure(roots, count) {
		const seed = new Y.Doc();
		open.push(seed);
		seed.clientID = 1;
		seed.transact(() => {
			for (let i = 0; i < roots; i++) seed.getArray('list-' + i).insert(0, [0, 1]);
		});
		const authority = await authorityWith(Y.encodeStateAsUpdate(seed), { maxSamePositionInserts: 1024 });
		// Between the two elements of the root that was created last.
		const anchored = { left: 2 * (roots - 1), right: 2 * (roots - 1) + 1 };
		const named = { root: 'list-' + (roots - 1) };
		const items = Array.from({ length: count }, () => anchored);
		const first = frame(2, 0, [anchored]);
		const later = frame(2, 1, items);
		const frames = {
			parked: later,
			'parked again': later,
			retried: first,
			integrating: frame(3, 0, items),
			'integrated again': frame(3, 0, items),
			named: frame(4, 0, Array.from({ length: count }, () => named)),
			// Starts on the last item of client 2 and runs one past it.
			overlapping: frame(2, count, [{ ...anchored, length: 2 }])
		};
		const result = {};
		for (const [label, bytes] of Object.entries(frames)) {
			walk.steps = walk.encodes = 0;
			const { applied, code } = authority.admitUpdate('t', bytes);
			result[label] = { applied, code, steps: walk.steps, encodes: walk.encodes };
		}
		return result;
	}

	it('cost the same with more root types and stay within the update size', async () => {
		const count = 100;
		const small = await measure(200, count);
		const large = await measure(400, count);
		expect(large).toEqual(small);
		for (const [label, { steps }] of Object.entries(small)) expect(steps, label).toBeLessThanOrEqual(count);
		expect(Object.entries(small).map(([label, { applied, code }]) => [label, applied, code])).toEqual([
			['parked', true, null],
			['parked again', false, 'DUPLICATE'],
			['retried', true, null],
			['integrating', true, null],
			['integrated again', false, 'DUPLICATE'],
			['named', true, null],
			['overlapping', true, null]
		]);
		// Only the frame that releases held edits rebuilds the document.
		for (const [label, { encodes }] of Object.entries(small)) {
			if (label !== 'retried') expect(encodes, label).toBe(0);
		}
	});
});

describe('containers an update names', () => {
	const seed = new Y.Doc();
	seed.clientID = 1;
	seed.getText('notes').insert(0, 'ab');  // clocks 0 and 1
	seed.getText('title').insert(0, 'cd');  // clocks 2 and 3
	const map = seed.getMap('m');
	map.set('k', 'v');                      // clock 4
	map.set('j', 'w');                      // clock 5
	map.set('n', new Y.Map());              // clock 6
	map.set('o', new Y.Map());              // clock 7
	map.get('n').set('x', 1);               // clock 8
	map.get('o').set('x', 2);               // clock 9
	const state = Y.encodeStateAsUpdate(seed);

	/** @param {number} clock @param {object} item */
	const edit = (clock, item) => frame(2, clock, [item]);

	it.each([
		['anchors in two roots', { left: 1, right: 2 }],
		['anchors in a root and a nested map', { left: 1, right: 8 }],
		['anchors under two keys of one map', { left: 4, right: 5 }],
		['anchors in two nested maps under one key', { left: 8, right: 9 }],
		['a map value as the container', { parent: 4, sub: 'z' }],
		['a text character as the container', { parent: 0, sub: 'z' }]
	])('refuses %s, sent directly or ahead of a missing edit', async (_name, item) => {
		for (const clock of [0, 1]) {
			const authority = await authorityWith(state);
			const before = authority.documentBytes('t');
			expect(authority.admitUpdate('t', edit(clock, item))).toMatchObject({
				ok: false, applied: false, bytes: null, code: 'MALFORMED_UPDATE'
			});
			expect(authority.documentBytes('t')).toBe(before);
			expect(authority.diff('t')).toEqual(state);
		}
	});

	it.each([
		['a nested map', { parent: 6, sub: 'z' }, (doc) => doc.getMap('m').get('n').toJSON(), { x: 1, z: 0 }],
		['a root map by name', { root: 'm', sub: 'z' }, (doc) => doc.getMap('m').get('z'), 0],
		['a root map the document does not have', { root: 'new', sub: 'z' }, (doc) => doc.getMap('new').toJSON(), { z: 0 }],
		['a place between two elements', { left: 0, right: 1 }, (doc) => doc.getArray('notes').toArray(), ['a', 0, 'b']]
	])('admits %s, sent directly or ahead of a missing edit', async (_name, item, read, expected) => {
		for (const clock of [0, 1]) {
			const authority = await authorityWith(state);
			const update = edit(clock, item);
			expect(authority.admitUpdate('t', update)).toMatchObject({ ok: true, applied: true, bytes: update });
			if (clock === 1) {
				expect(authority.admitUpdate('t', update).code).toBe('DUPLICATE');
				expect(authority.admitUpdate('t', edit(0, { root: 'm', sub: 'first' })).applied).toBe(true);
			}
			const copy = new Y.Doc();
			open.push(copy);
			Y.applyUpdate(copy, authority.diff('t'));
			expect(copy.store.pendingStructs).toBeNull();
			expect(read(copy)).toEqual(expected);
		}
	});

	it('continues a held run only in the root that holds it', async () => {
		const authority = await authorityWith(state);
		expect(authority.admitUpdate('t', edit(0, { root: 'notes' })).applied).toBe(true);
		const held = authority.diff('t');
		expect(authority.admitUpdate('t', edit(0, { root: 'title', length: 2 })).code).toBe('MALFORMED_UPDATE');
		expect(authority.admitUpdate('t', edit(0, { root: 'new', length: 2 })).code).toBe('MALFORMED_UPDATE');
		expect(authority.diff('t')).toEqual(held);
		expect(authority.admitUpdate('t', edit(0, { root: 'notes', length: 2 }))).toMatchObject({ ok: true, applied: true });
	});

	it('compares a name the document does not have with the items that use it', async () => {
		// Two new roots in one update: a later item may sit between neighbors
		// of one of them, never between neighbors of both.
		const build = (right) => {
			const out = [];
			varUint(out, 2);
			varUint(out, 1); varUint(out, 3); varUint(out, 0);
			out.push(200); varUint(out, 2); varUint(out, 0); varUint(out, 2); varUint(out, right);
			varUint(out, 1); out.push(125, 0);
			varUint(out, 3); varUint(out, 2); varUint(out, 0);
			for (const root of ['left', 'left', 'right']) {
				out.push(8); varUint(out, 1); varString(out, root); varUint(out, 1); out.push(125, 0);
			}
			varUint(out, 0);
			return Uint8Array.from(out);
		};
		expect((await authorityWith(state)).admitUpdate('t', build(2)).code).toBe('MALFORMED_UPDATE');
		expect((await authorityWith(state)).admitUpdate('t', build(1))).toMatchObject({ ok: true, applied: true });
	});
});
