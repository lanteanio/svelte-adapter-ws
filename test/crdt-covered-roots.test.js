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
