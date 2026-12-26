import { afterAll, beforeAll, expect, it } from 'vitest';
import { once } from 'node:events';
import { WebSocketServer } from 'ws';
import * as Y from 'yjs';
import { connect, ready } from '../src/client.js';
import { createCrdtChannel } from '../src/plugins/crdt/channel.js';

let listener, connection, peer;
const start = async () => {
	connection = connect({ url: 'ws://127.0.0.1:' + listener.address().port + '/ws' });
	await ready();
};

beforeAll(async () => {
	listener = new WebSocketServer({ host: '127.0.0.1', port: 0 });
	listener.on('connection', socket => {
		peer = socket;
		socket.send(JSON.stringify({ type: 'welcome', sessionId: 'live', wireRevision: 1 }));
	});
	await once(listener, 'listening');
	await start();
});
afterAll(async () => {
	connection?.close();
	await new Promise(resolve => listener.close(resolve));
});

// A real state-vector exchange. The connection supplies lifecycle events,
// and the authority records both accepted writes and attempts while denied.
function mount() {
	const doc = new Y.Doc();
	const folder = new Y.Map();
	doc.getMap('root').set('folder', folder);
	folder.set('title', 'book');
	const requests = [], writes = [];
	let allowed = true, corrupt = false, gate;
	const channel = createCrdtChannel({
		reconcileIntervalMs: 0,
		transport: {
			async sync(sv) {
				requests.push(sv);
				if (gate) await gate;
				const full = sv.length === 1 && sv[0] === 0;
				if (full && requests.length > 1) allowed = true;
				return {
					topic: 'book', access: { read: true, write: allowed },
					diff: Y.encodeStateAsUpdate(doc, Uint8Array.from(sv)),
					sv: corrupt && full ? Uint8Array.of(0) : Y.encodeStateVector(doc)
				};
			},
			sendUpdate(bytes) {
				writes.push(allowed);
				if (allowed) Y.applyUpdate(doc, Uint8Array.from(bytes));
			}
		}
	});
	return {
		channel, folder, requests, writes,
		deny() { allowed = false; },
		hold() {
			let release;
			gate = new Promise(resolve => { release = resolve; });
			return release;
		},
		allow() { allowed = true; },
		corrupt(value) { corrupt = value; },
		destroy() { channel.destroy(); doc.destroy(); }
	};
}

it.each([false, true])('keeps a denied delta out of the next writable sync (bad first snapshot: %s)', async bad => {
	const m = mount(), ch = m.channel, root = ch.map();
	try {
		await expect.poll(() => ch.synced).toBe(true);
		const closed = once(peer, 'close');
		connection.close();
		await closed;
		await expect.poll(() => ch.synced).toBe(false);
		root.get('folder').set('local', 'rejected');
		root.set('draft', 13);
		m.deny();
		m.corrupt(bad);
		await start();
		if (bad) {
			await expect.poll(() => ch.degraded || ch.synced).toBe(true);
			expect(ch.readOnly).toBe(true);
			expect(() => root.set('draft', 14)).toThrow(/read-only/);
			m.corrupt(false);
			ch.resync();
		}
		await expect.poll(() => ch.synced && !ch.readOnly).toBe(true);
		expect(m.requests[1].length).toBeGreaterThan(1);
		expect(m.requests[2]).toEqual([0]);
		expect(m.writes).toEqual([]);
		expect(root.toJSON()).toEqual({ folder: { title: 'book' } });
		root.get('folder').set('saved', true);
		expect(m.folder.toJSON()).toEqual({ title: 'book', saved: true });
	} finally { m.destroy(); }
});

it.each([false, true])('discards nested read-only edits (inside a correction callback: %s)', async inside => {
	const m = mount(), ch = m.channel, root = ch.map();
	try {
		m.deny();
		root.set('draft', true);
		const mutate = () => root.get('folder').set('local', 'rejected');
		if (inside) root.onChange(() => { if (ch.readOnly) mutate(); });
		await expect.poll(() => ch.synced && ch.readOnly).toBe(true);
		if (!inside) mutate();
		// An edit made by the callback of a correction is corrected at once.
		expect(root.get('folder').has('local')).toBe(!inside);
		m.allow();
		ch.resync();
		await expect.poll(() => ch.synced && !ch.readOnly).toBe(true);
		expect(m.writes).toEqual([]);
		expect(root.get('folder').has('local')).toBe(false);
		expect(m.folder.has('local')).toBe(false);
	} finally { m.destroy(); }
});

it('withholds a pending grant until the nested edit has been corrected', async () => {
	const m = mount(), ch = m.channel, root = ch.map();
	try {
		m.deny();
		await expect.poll(() => ch.synced && ch.readOnly).toBe(true);
		const release = m.hold();
		m.allow();
		const states = [];
		ch.onState(s => {
			if (!s.access?.write) return;
			states.push(s.synced);
			if (!s.synced) root.set('draft', 13);
		});
		ch.resync();
		await expect.poll(() => m.requests.length).toBe(2);
		root.get('folder').set('local', 'rejected');
		release();
		await expect.poll(() => ch.synced && !ch.readOnly).toBe(true);
		expect(m.requests[1].length).toBeGreaterThan(1);
		expect(m.requests[2]).toEqual([0]);
		expect(m.writes).toEqual([]);
		expect(states).toEqual([true]);
		expect(root.get('folder').has('local')).toBe(false);
	} finally { m.destroy(); }
});
