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

it.each([256, 257])('keeps cluster proofs separate from client limits at %i bytes', async length => {
	const authority = createCrdtAuthority({ maxUpdateStructs: 1 });
	try {
		await authority.acquire('doc');
		const bytes = frame(3, length);
		expect(authority.admitUpdate('doc', bytes, { source: 'cluster' }).applied).toBe(true);
		expect(scanned(authority, 'doc', bytes, 'cluster')).toBe(true);
		expect(scanned(authority, 'doc', bytes, 'cluster')).toBe(false);
		expect(authority.admitUpdate('doc', bytes)).toMatchObject({ code: 'UPDATE_TOO_COMPLEX', limit: 1, actual: 2 });
	} finally { authority.destroy(); }
});

it('owns proven bytes, checks the whole update and keeps separate proofs by document and source', async () => {
	const authority = createCrdtAuthority();
	try {
		await authority.acquire('a');
		await authority.acquire('b');
		const bytes = frame(3);
		const input = Buffer.from(bytes);
		expect(authority.admitUpdate('a', input).applied).toBe(true);
		expect(authority.admitUpdate('a', input).code).toBe('DUPLICATE');
		input.set(frame(4));
		expect(scanned(authority, 'a', bytes)).toBe(false);
		expect(authority.admitUpdate('a', input).applied).toBe(true);
		expect(authority.admitUpdate('b', bytes).applied).toBe(true);
		expect(scanned(authority, 'a', bytes, 'cluster')).toBe(true);
		for (const source of ['client', 'cluster']) expect(scanned(authority, 'a', bytes, source)).toBe(false);
		const corrupt = bytes.slice();
		corrupt[corrupt.length - 1] = 0xff;
		expect(authority.admitUpdate('a', corrupt).code).toBe('MALFORMED_UPDATE');
	} finally { authority.destroy(); }
});

it('promotes hits among eight alternating inserts and retains each small document entry', async () => {
	const authority = createCrdtAuthority();
	const small = frame(4, 256);
	const inserts = Array.from({ length: 9 }, (_, i) => frame(10 + i, 257));
	try {
		for (const topic of ['a', 'b']) {
			await authority.acquire(topic);
			expect(authority.admitUpdate(topic, small).applied).toBe(true);
			expect(scanned(authority, topic, small)).toBe(true);
		}
		for (const bytes of inserts) expect(authority.admitUpdate('a', bytes).applied).toBe(true);
		for (const bytes of inserts.slice(0, 8)) expect(scanned(authority, 'a', bytes)).toBe(true);
		for (let i = 0; i < 16; i++) expect(scanned(authority, 'a', inserts[i % 8])).toBe(false);
		expect(scanned(authority, 'a', inserts[0])).toBe(false);
		expect(scanned(authority, 'a', inserts[8])).toBe(true);
		expect(scanned(authority, 'a', inserts[0])).toBe(false);
		expect(scanned(authority, 'a', inserts[1])).toBe(true);
		for (const topic of ['a', 'b']) expect(scanned(authority, topic, small)).toBe(false);
	} finally { authority.destroy(); }
});

it('keeps at most 1 MiB across documents even with a larger update limit', async () => {
	const max = 256 * 1024;
	const authority = createCrdtAuthority({ maxUpdateBytes: max + 1 });
	const bytes = frame(9, max);
	const over = frame(9, max + 1);
	try {
		for (const name of ['a', 'b', 'c', 'd', 'over', 'extra']) {
			await authority.acquire(name);
			const update = name === 'over' ? over : name === 'extra' ? frame(7) : bytes;
			expect(authority.admitUpdate(name, update).applied).toBe(true);
			expect(scanned(authority, name, update)).toBe(true);
			if (name === 'over') {
				expect(scanned(authority, name, update)).toBe(true);
				expect(scanned(authority, 'a', bytes)).toBe(false);
			}
		}
		expect(scanned(authority, 'a', bytes)).toBe(false);
		expect(scanned(authority, 'b', bytes)).toBe(true);
	} finally { authority.destroy(); }
});

it('reuses parked edits without losing them when their predecessors arrive', async () => {
	const authority = createCrdtAuthority();
	const edits = [2, 3].map(id => {
		const doc = new Y.Doc();
		doc.clientID = id;
		const text = doc.getText('t' + id);
		text.insert(0, 'gap');
		const first = Y.encodeStateAsUpdate(doc);
		const vector = Y.encodeStateVector(doc);
		text.insert(3, '\u00e9' + 'x'.repeat(400));
		const parked = Y.encodeStateAsUpdate(doc, vector);
		doc.destroy();
		return { first, parked, id };
	});
	const replica = new Y.Doc();
	try {
		await authority.acquire('doc');
		for (const { parked } of edits) expect(authority.admitUpdate('doc', parked).applied).toBe(true);
		expect(Y.decodeStateVector(authority.stateVector('doc')).size).toBe(0);
		for (const { parked } of edits) expect(scanned(authority, 'doc', parked)).toBe(true);
		for (const { parked } of edits) expect(scanned(authority, 'doc', parked)).toBe(false);
		for (const { first } of edits) expect(authority.admitUpdate('doc', first).applied).toBe(true);
		Y.applyUpdate(replica, authority.diff('doc'));
		for (const { id } of edits) expect(replica.getText('t' + id).toString()).toBe('gap\u00e9' + 'x'.repeat(400));
	} finally {
		authority.destroy();
		replica.destroy();
	}
});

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
