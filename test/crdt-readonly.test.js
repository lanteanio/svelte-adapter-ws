import { once } from 'node:events';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { WebSocketServer } from 'ws';
import * as Y from 'yjs';
import { connect } from '../src/client.js';
import { createCrdtChannel } from '../src/plugins/crdt/channel.js';

let server, conn, doc, channel, requests, uploads, acceptWrites;
const wait = predicate => vi.waitUntil(predicate, { timeout: 5000, interval: 5 });

function open() {
	conn = connect({ url: 'ws://127.0.0.1:' + server.address().port, maxReconnectAttempts: 0 });
}

beforeEach(async () => {
	server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
	await once(server, 'listening');
	server.on('connection', socket => socket.send(JSON.stringify({ type: 'welcome', wireRevision: 1, sessionId: 'book' })));
	open();
	doc = new Y.Doc();
	requests = [];
	uploads = [];
	acceptWrites = true;
	channel = createCrdtChannel({
		gc: false,
		transport: {
			sync(sv) {
				const request = Promise.withResolvers();
				requests.push({ sv, resolve: request.resolve });
				return request.promise;
			},
			sendUpdate(bytes) {
				uploads.push(bytes);
				if (acceptWrites) Y.applyUpdate(doc, new Uint8Array(bytes));
			}
		}
	});
});

afterEach(async () => {
	channel.destroy();
	doc.destroy();
	conn.close();
	for (const socket of server.clients) socket.terminate();
	await new Promise(resolve => server.close(resolve));
});

// Hold real state-vector exchanges at the reply boundary to interleave
// local edits, connection changes and live server frames deterministically.
async function reply(write, overrides = {}) {
	await wait(() => requests.length > 0);
	const { sv, resolve } = requests.shift();
	resolve({
		topic: 'book', access: { read: true, write },
		diff: Y.encodeStateAsUpdate(doc, new Uint8Array(sv)),
		sv: Y.encodeStateVector(doc), ...overrides
	});
	await new Promise(resolve => setImmediate(resolve));
	return sv;
}

async function pushUpdate(update) {
	const socket = [...server.clients].find(peer => peer.readyState === 1);
	let received = false;
	const off = conn.events.subscribe(ev => { if (ev?.event === 'barrier') received = true; });
	socket.send(JSON.stringify({ topic: channel.topic, event: 'crdt', data: { op: 'update', bytes: [...update] } }));
	socket.send(JSON.stringify({ topic: 'probe', event: 'barrier' }));
	await wait(() => received);
	off();
}

it('corrects rejected map, array and text writes on existing facets, then applies live server changes', async () => {
	const map = channel.map(), list = channel.array('list'), text = channel.text('title');
	map.set('private', true);
	list.push('wrong');
	text.insert(0, 'draft');
	const draft = text.anchorRange(0, 5);
	const changes = [], deltas = [], titles = [];
	const off = map.onChange(keys => changes.push([...keys].sort()));
	list.onChange(delta => deltas.push(delta));
	text.onChange(() => titles.push(text.toString()));
	doc.getMap('root').set('allowed', 1);
	doc.getArray('list').push(['A', 'B']);
	doc.getText('title').insert(0, 'book');
	await reply(false);
	expect(channel.synced).toBe(true);
	expect(map.toJSON()).toEqual({ allowed: 1 });
	expect(list.toArray()).toEqual(['A', 'B']);
	expect(changes).toEqual([['allowed', 'private']]);
	expect(deltas).toEqual([[{ delete: 1 }, { insert: ['A', 'B'] }]]);
	expect(titles).toEqual(['book']);
	expect(text.resolveRange(draft)).toBeNull();
	const anchor = text.anchorRange(0, 4);
	off();
	const basis = Y.encodeStateVector(doc);
	doc.getMap('root').set('allowed', 2);
	doc.getArray('list').delete(0, 1);
	doc.getText('title').insert(4, '!');
	await pushUpdate(Y.encodeStateAsUpdate(doc, basis));
	expect(map.get('allowed')).toBe(2);
	expect(changes).toHaveLength(1);
	expect(list.toArray()).toEqual(['B']);
	expect(deltas[1]).toEqual([{ delete: 1 }]);
	expect(titles).toEqual(['book', 'book!']);
	expect(text.resolveRange(anchor)).toEqual({ start: 0, end: 4 });
	expect(uploads).toEqual([]);
});

it('restores an offline deletion on downgrade, retries a corrupt snapshot and retains racing frames', async () => {
	const map = channel.map();
	map.set('accepted', 1);
	await reply(true);
	expect(doc.getMap('root').get('accepted')).toBe(1);
	conn.close();
	expect(channel.synced).toBe(false);
	map.delete('accepted');
	open();
	await reply(false);
	expect(channel.readOnly).toBe(true);
	expect(channel.synced).toBe(false);
	expect(() => map.set('blocked', 3)).toThrow('read-only');
	expect(await reply(false, { diff: [255] })).toEqual([0]);
	expect(channel.degraded).toBe(true);
	expect(map.has('accepted')).toBe(false);
	channel.resync();
	await wait(() => requests.length > 0);
	const snapshot = Y.encodeStateAsUpdate(doc), sv = Y.encodeStateVector(doc);
	doc.getMap('root').set('live', 2);
	await pushUpdate(Y.encodeStateAsUpdate(doc, sv));
	await reply(false, { diff: snapshot, sv });
	expect(channel.synced).toBe(true);
	expect(channel.degraded).toBe(false);
	expect(map.toJSON()).toEqual({ accepted: 1, live: 2 });
	expect(uploads).toHaveLength(1);
	channel.resync();
	await reply(true);
	map.set('after', 3);
	expect(doc.getMap('root').toJSON()).toEqual({ accepted: 1, live: 2, after: 3 });
});

it.each([
	['an unnamed document', { topic: undefined }],
	['a missing snapshot', { diff: null }],
	['an unavailable snapshot', { diff: [], sv: [] }],
	['a malformed vector', { sv: [256] }],
	['a malformed access record', { access: [] }],
	['a non-boolean write flag', { access: { read: true, write: 0 } }]
])('retains offline edits after a read-only reply with %s, then syncs when writable', async (_, fields) => {
	const map = channel.map();
	map.set('draft', 3);
	const changes = [];
	map.onChange(keys => changes.push([...keys]));
	await reply(false, fields);
	expect(channel.synced).toBe(false);
	expect(channel.degraded).toBe(true);
	expect(map.get('draft')).toBe(3);
	expect(changes).toEqual([]);
	expect(uploads).toHaveLength(0);

	channel.resync();
	await reply(true);
	expect(channel.synced).toBe(true);
	expect(doc.getMap('root').get('draft')).toBe(3);
	expect(uploads).toHaveLength(1);
});

it.each(['set', 'delete'])('retains the draft when a snapshot omits the basis of a %s', async operation => {
	const map = channel.map();
	map.set('draft', 3);
	const remote = doc.getMap('root');
	remote.set('base', 1);
	const before = Y.encodeStateVector(doc);
	if (operation === 'delete') remote.delete('base');
	else remote.set('next', 2);
	await reply(false, { diff: Y.encodeStateAsUpdate(doc, before), sv: undefined });
	expect(channel.synced).toBe(false);
	expect(channel.degraded).toBe(true);
	expect(map.toJSON()).toEqual({ draft: 3 });

	channel.resync();
	await reply(false, { sv: undefined });
	expect(channel.synced).toBe(true);
	expect(map.toJSON()).toEqual(operation === 'delete' ? {} : { base: 1, next: 2 });
	expect(uploads).toHaveLength(0);
});

it('accepts a server snapshot with a matching vector and heals its pending updates', async () => {
	const map = channel.map();
	map.set('draft', 3);
	const writer = new Y.Doc();
	const updates = [];
	writer.on('update', update => updates.push(update));
	writer.getMap('root').set('base', 1);
	writer.getMap('root').set('next', 2);
	writer.destroy();
	Y.applyUpdate(doc, updates[1]);
	await reply(false);
	expect(channel.synced).toBe(true);
	expect(map.has('draft')).toBe(false);
	await pushUpdate(updates[0]);
	expect(map.toJSON()).toEqual({ base: 1, next: 2 });
	expect(uploads).toHaveLength(0);
});

it('only replaces the mounted document and permits an omitted vector on a complete snapshot', async () => {
	const map = channel.map();
	await reply(true);
	acceptWrites = false;
	map.set('draft', 1);
	channel.resync();
	await reply(false);
	await reply(false, { topic: 'different' });
	expect(channel.degraded).toBe(true);
	expect(map.has('draft')).toBe(true);

	doc.getMap('root').set('accepted', 2);
	channel.resync();
	await reply(false, { topic: undefined, sv: undefined });
	expect(channel.synced).toBe(true);
	expect(map.toJSON()).toEqual({ accepted: 2 });
});

it('keeps offline edits if access is restored before the replacement snapshot arrives', async () => {
	doc.getMap('root').set('base', 1);
	await reply(true);
	conn.close();
	channel.map().set('local', 2);
	open();
	await reply(false);
	expect(await reply(true)).toEqual([0]);
	expect(channel.readOnly).toBe(false);
	expect(doc.getMap('root').toJSON()).toEqual({ base: 1, local: 2 });
	expect(uploads).toHaveLength(1);
});

it('honours unsubscribe and teardown inside a correction, even for an empty server', async () => {
	const map = channel.map();
	map.set('draft', 1);
	const calls = [];
	map.onChange(() => { calls.push('first'); off(); });
	const off = map.onChange(() => calls.push('removed'));
	map.onChange(() => { calls.push('last'); channel.destroy(); });
	map.onChange(() => calls.push('destroyed'));
	await reply(false);
	expect(calls).toEqual(['first', 'last']);
	expect(channel.synced).toBe(false);
	expect(uploads).toEqual([]);
});

it('recovers a rejected online edit racing a downgrade from an empty replica', async () => {
	await reply(true);
	channel.resync();
	await wait(() => requests.length === 1);
	// The first online write leaves the channel before revocation arrives.
	acceptWrites = false;
	channel.map().set('lost', 1);
	expect(doc.getMap('root').has('lost')).toBe(false);
	await reply(false);
	expect(channel.synced).toBe(false);
	expect(await reply(false)).toEqual([0]);
	expect(channel.synced).toBe(true);
	expect(channel.map().toJSON()).toEqual({});
	expect(uploads).toHaveLength(1);
});
