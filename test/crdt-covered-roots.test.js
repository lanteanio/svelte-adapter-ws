import { expect, it } from 'vitest';
import * as Y from 'yjs';
import { createCrdtAuthority } from '../src/plugins/crdt/replica.js';

function update(name, remove = false) {
	const doc = new Y.Doc();
	doc.clientID = 5;
	const text = doc.getText(name);
	text.insert(0, 'ab');
	if (remove) text.delete(0, 1);
	const bytes = Y.encodeStateAsUpdate(doc);
	doc.destroy();
	return bytes;
}

it('counts covered roots only when the update can reach the document', async () => {
	const authority = createCrdtAuthority({ maxRootTypes: 1 });
	await authority.acquire('doc');
	try {
		expect(authority.admitUpdate('doc', update('title'))).toMatchObject({ applied: true });
		const before = authority.diff('doc', new Uint8Array([0]));

		// The same client and clock range are already integrated.
		expect(authority.admitUpdate('doc', update('other'))).toMatchObject({
			ok: true, applied: false, code: 'DUPLICATE'
		});
		// A delete set can still change state even when all inserts are covered.
		expect(authority.admitUpdate('doc', update('other', true))).toMatchObject({
			ok: false, applied: false, code: 'ROOT_TYPES_LIMIT_EXCEEDED', limit: 1, actual: 2
		});
		expect(authority.diff('doc', new Uint8Array([0]))).toEqual(before);
		expect(authority.admitUpdate('doc', update('title', true))).toMatchObject({ applied: true });
	} finally {
		authority.destroy();
	}
});

it('counts a partly stored item where its new part goes', async () => {
	const authority = createCrdtAuthority({ maxSamePositionInserts: 1 });
	const docs = [1, 2].map(clientID => Object.assign(new Y.Doc(), { clientID }));
	const [first, second] = docs;
	const rival = new Y.Doc();
	rival.clientID = 3;
	const result = new Y.Doc();
	await authority.acquire('doc');
	try {
		first.getText('title').insert(0, 'a');
		second.getText('title').insert(0, 'x');
		for (const doc of docs) {
			expect(authority.admitUpdate('doc', Y.encodeStateAsUpdate(doc), { source: 'cluster' })).toMatchObject({ applied: true });
		}
		Y.applyUpdate(rival, Y.encodeStateAsUpdate(first));
		rival.getText('title').insert(1, 'z');

		// Both runs start at the root. Only their second characters are new.
		first.getText('title').insert(1, 'b');
		second.getText('title').insert(1, 'y');
		const [one, two] = docs.map(doc => Y.encodeStateAsUpdate(doc));
		expect(authority.admitUpdate('doc', Y.mergeUpdates([one, Y.encodeStateAsUpdate(rival)]))).toMatchObject({
			ok: false, applied: false, code: 'UPDATE_TOO_COMPLEX', limit: 1, actual: 2
		});
		expect(authority.admitUpdate('doc', Y.mergeUpdates([one, two]))).toMatchObject({ applied: true });
		Y.applyUpdate(result, authority.diff('doc', new Uint8Array([0])));
		expect(result.getText('title').toString()).toBe('abxy');
	} finally {
		authority.destroy();
		for (const doc of [...docs, rival, result]) doc.destroy();
	}
});
