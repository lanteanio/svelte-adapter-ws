import { expect, it, vi } from 'vitest';
import * as Y from 'yjs';
import { createCrdtAuthority } from '../src/plugins/crdt/replica.js';

/** One client's delete ranges and no structs, as a Yjs v1 update. @param {number[]} ranges @param {number[]} [tail] */
const deletes = (ranges, tail = []) => new Uint8Array([0, 1, 1, ranges.length / 2, ...ranges, ...tail]);

it('refuses a malformed update that only deletes and keeps the document', async () => {
	const authority = createCrdtAuthority();
	await authority.acquire('doc');
	const doc = new Y.Doc();
	doc.clientID = 1;
	doc.getText('t').insert(0, 'abcdef');
	try {
		expect(authority.admitUpdate('doc', Y.encodeStateAsUpdate(doc)).applied).toBe(true);
		const before = authority.diff('doc');
		const malformed = {
			trailingByte: deletes([0, 1], [0]),
			truncated: deletes([0, 1]).subarray(0, 5),
			overlap: deletes([0, 3, 2, 1]),
			descending: deletes([3, 1, 0, 1]),
			emptyRange: deletes([1, 0]),
			sameClientTwice: new Uint8Array([0, 2, 1, 1, 0, 1, 1, 1, 2, 1])
		};
		for (const [name, update] of Object.entries(malformed)) {
			expect(authority.admitUpdate('doc', update).code, name).toBe('MALFORMED_UPDATE');
			expect(authority.diff('doc'), name).toEqual(before);
		}
		expect(authority.admitUpdate('doc', deletes([0, 1, 2, 1])).applied).toBe(true);
		const stored = new Y.Doc();
		Y.applyUpdate(stored, authority.diff('doc'));
		expect(stored.getText('t').toString()).toBe('bdef');
		stored.destroy();
	} finally {
		authority.destroy();
		doc.destroy();
	}
});

it('tries a concurrent write over a container on a copy, and one over a plain value in place', async () => {
	const authority = createCrdtAuthority();
	await authority.acquire('doc');
	const editors = [1, 2].map((clientID) => Object.assign(new Y.Doc(), { clientID }));
	const destroyed = vi.spyOn(Y.Doc.prototype, 'destroy');
	try {
		const first = editors[0].getMap('m');
		first.set('container', new Y.Map([['a', 1]]));
		first.set('plain', 1);
		expect(authority.admitUpdate('doc', Y.encodeStateAsUpdate(editors[0])).applied).toBe(true);
		// The second editor has not seen the values, so its updates delete nothing by name.
		for (const [key, copies] of [['plain', 0], ['container', 1]]) {
			const vector = Y.encodeStateVector(editors[1]);
			editors[1].getMap('m').set(key, 2);
			destroyed.mockClear();
			expect(authority.admitUpdate('doc', Y.encodeStateAsUpdate(editors[1], vector)).applied).toBe(true);
			expect(destroyed.mock.calls.length, key).toBe(copies);
		}
		const stored = new Y.Doc();
		Y.applyUpdate(stored, authority.diff('doc'));
		expect(stored.getMap('m').toJSON()).toEqual({ container: 2, plain: 2 });
	} finally {
		destroyed.mockRestore();
		authority.destroy();
		for (const editor of editors) editor.destroy();
	}
});

it('takes text typed offline into a span that others filled meanwhile', async () => {
	const online = new Y.Doc();
	online.clientID = 1;
	const text = online.getText('t');
	text.insert(0, 'xy');
	const offline = new Y.Doc();
	offline.clientID = 2;
	Y.applyUpdate(offline, Y.encodeStateAsUpdate(online));
	offline.getText('t').insert(1, 'a');
	// Two writers in turn, so no two items merge.
	for (let i = 0; i < 12_000; i++) {
		online.clientID = 3 + (i % 2);
		text.insert(1 + i, 'b');
	}
	const stored = Y.encodeStateAsUpdate(online);
	const authority = createCrdtAuthority({ persist: { load: () => stored } });
	try {
		await authority.acquire('doc');
		Y.applyUpdate(offline, stored);
		offline.getText('t').insert(offline.getText('t').toString().indexOf('a') + 1, 'c');
		const update = Y.encodeStateAsUpdate(offline, authority.stateVector('doc'));
		expect(authority.admitUpdate('doc', update)).toMatchObject({ applied: true });
		const result = new Y.Doc();
		Y.applyUpdate(result, authority.diff('doc'));
		expect(result.getText('t').toString()).toBe(offline.getText('t').toString());
		result.destroy();
	} finally {
		authority.destroy();
		online.destroy();
		offline.destroy();
	}
});
