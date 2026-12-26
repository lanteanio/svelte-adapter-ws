import { execFileSync } from 'node:child_process';
import { expect, it } from 'vitest';
import * as Y from 'yjs';
import { createCrdtAuthority } from '../src/plugins/crdt/replica.js';

// Reading a root or a text payload outside ASCII takes a view of the input. A
// byte-for-byte cache hit returns before that scan. Keep both the scanner and Yjs live.
class Update extends Uint8Array {
	reads = 0;
	subarray(...range) {
		this.reads++;
		return super.subarray(...range);
	}
}

function scanned(authority, topic, bytes, source = 'client') {
	const input = new Update(bytes);
	expect(authority.admitUpdate(topic, input, { source }).code).toBe('DUPLICATE');
	return input.reads > 0;
}

function frame(id, length = 400) {
	function encode(chars) {
		const doc = new Y.Doc();
		doc.clientID = id;
		doc.getText('title').insert(0, 'y');
		doc.getText('body').insert(0, 'x'.repeat(chars));
		const bytes = Y.encodeStateAsUpdate(doc);
		doc.destroy();
		return bytes;
	}
	const overhead = encode(length).length - length;
	const bytes = encode(length - overhead);
	expect(bytes.length).toBe(length);
	return bytes;
}

it('releases the cache owner on unload and destroy while the authority remains reachable', () => {
	// Count Y.Doc instances in an isolated V8 context with no other replicas.
	execFileSync(process.execPath, ['--input-type=module', '-e', `
		import { queryObjects } from 'node:v8';
		import { readFileSync } from 'node:fs';
		import assert from 'node:assert/strict';
		import * as Y from 'yjs';
		import { createCrdtAuthority } from './src/plugins/crdt/replica.js';

		const authority = createCrdtAuthority();
		const bytes = readFileSync(0);
		const before = queryObjects(Y.Doc);
		for (const end of ['release', 'destroy']) {
			await authority.acquire('doc');
			assert.equal(authority.admitUpdate('doc', bytes).applied, true);
			assert.equal(authority.admitUpdate('doc', bytes).code, 'DUPLICATE');
			assert.equal(queryObjects(Y.Doc), before + 1);
			if (end === 'release') authority.release('doc');
			else authority.destroy();
			await new Promise(resolve => setImmediate(resolve));
			assert.equal(queryObjects(Y.Doc), before);
			assert.equal(authority.admitUpdate('doc', bytes).code, end === 'release' ? 'UNLOADED' : 'DESTROYED');
		}
	`], { input: frame(4), stdio: 'pipe' });
});
