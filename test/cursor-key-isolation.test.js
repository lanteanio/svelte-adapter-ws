// Opaque random cursor keys across independent trackers sharing one room on a
// real WebSocket server, plus residency-bounded key rotation on eviction,
// remove and clear. Runs on every OS (including Windows, where reuseport
// multi-worker clustering is unavailable).
import { afterEach, describe, expect, it } from 'vitest';
import { connect } from '../src/client.js';
import { cursor } from '../src/plugins/cursor/client.js';
import { createCursor } from '../src/plugins/cursor/server.js';
import { createTestServer } from '../src/testing.js';
import { connectRealClient } from './helpers/real-runtime.js';

const BASE64URL_16 = /^[A-Za-z0-9_-]{16}$/;

async function waitFor(check, label) {
	const deadline = Date.now() + 4000;
	while (!check()) {
		if (Date.now() >= deadline) throw new Error(label);
		await new Promise((r) => setTimeout(r, 5));
	}
}

/** A snapshot is only for a connection that holds the topic. */
async function join(client, topic) {
	client.send({ type: 'subscribe', topic, ref: 'join' });
	expect(await client.waitFor((f) => f?.type === 'subscribed' && f.ref === 'join', 3000)).not.toBeNull();
}

describe('cursor opaque random keys across trackers and residency rotation', () => {
	let server = null;
	let observer = null;
	let stop = null;
	let trackers = [];
	const peers = [];

	afterEach(async () => {
		stop?.();
		observer?.close();
		for (const p of peers.splice(0)) p.close();
		for (const t of trackers.splice(0)) t.clear();
		await server?.close();
		server = observer = stop = null;
	});

	it('assigns distinct 16-char base64url keys on independent trackers and removes only the departing mover', async () => {
		const trackerA = createCursor({ throttle: 0, topicThrottle: 0, select: (u) => ({ name: u.name }) });
		const trackerB = createCursor({ throttle: 0, topicThrottle: 0, select: (u) => ({ name: u.name }) });
		trackers.push(trackerA, trackerB);

		const byTracker = new Map([['a', trackerA], ['b', trackerB]]);
		server = await createTestServer({
			authorizeWireSubscribe: false,
			handler: {
				upgrade({ headers }) {
					return {
						name: headers['x-name'] || 'observer',
						slot: headers['x-slot'] || 'a'
					};
				},
				message(ws, ctx) {
					const t = byTracker.get(ws.getUserData().slot) || trackerA;
					return t.hooks.message(ws, ctx);
				},
				close(ws, ctx) {
					const t = byTracker.get(ws.getUserData().slot) || trackerA;
					return t.hooks.close(ws, ctx);
				}
			}
		});

		const topic = 'shared-board';
		const moverA = await connectRealClient(server.wsUrl, { headers: { 'x-name': 'alpha', 'x-slot': 'a' } });
		const moverB = await connectRealClient(server.wsUrl, { headers: { 'x-name': 'bravo', 'x-slot': 'b' } });
		peers.push(moverA, moverB);

		await join(moverA, topic);
		moverA.send({ type: 'cursor-snapshot', topic });
		const youA = await moverA.waitFor((f) => f?.topic === '__cursor:' + topic && f.event === 'you', 3000);
		await join(moverB, topic);
		moverB.send({ type: 'cursor-snapshot', topic });
		const youB = await moverB.waitFor((f) => f?.topic === '__cursor:' + topic && f.event === 'you', 3000);

		const keyA = youA?.parsed.data.key;
		const keyB = youB?.parsed.data.key;
		expect(keyA).toMatch(BASE64URL_16);
		expect(keyB).toMatch(BASE64URL_16);
		expect(keyA).not.toBe(keyB);

		let latest = new Map();
		observer = connect({ url: server.wsUrl });
		stop = cursor(topic).subscribe((value) => { latest = value; });
		await waitFor(() => server.platform.subscribers('__cursor:' + topic) === 3, 'all three subscribed');

		moverA.send({ type: 'cursor', topic, data: { x: 11, y: 1 } });
		moverB.send({ type: 'cursor', topic, data: { x: 22, y: 2 } });
		await waitFor(() => latest.get(keyA)?.data.x === 11 && latest.get(keyB)?.data.x === 22, 'both movers visible');
		expect(latest.size).toBe(2);
		expect(latest.get(keyA).user.name).toBe('alpha');
		expect(latest.get(keyB).user.name).toBe('bravo');

		moverA.close();
		await waitFor(() => !latest.has(keyA), 'moverA removed');
		expect(latest.size).toBe(1);
		expect(latest.get(keyB)).toMatchObject({ user: { name: 'bravo' }, data: { x: 22, y: 2 } });
	});

	it('rotates the key and emits a fresh you and join when readmitted after eviction, remove or clear', async () => {
		const tracker = createCursor({ throttle: 0, topicThrottle: 0, maxConnections: 1, select: (u) => ({ name: u.name }) });
		trackers.push(tracker);
		let n = 0;
		let wsA = null;
		server = await createTestServer({
			authorizeWireSubscribe: false,
			handler: {
				...tracker.hooks,
				upgrade() { return { name: 'user-' + ++n }; },
				open(ws) { if (ws.getUserData().name === 'user-1') wsA = ws; }
			}
		});

		const topic = 'rotate-board';
		const a = await connectRealClient(server.wsUrl);
		const b = await connectRealClient(server.wsUrl);
		peers.push(a, b);

		const cursorFrames = (c, event) => c.frames
			.map((r) => { try { return JSON.parse(r); } catch { return null; } })
			.filter((f) => f?.topic === '__cursor:' + topic && f.event === event)
			.map((f) => f.data);

		// Snapshot gives a its initial key; first move reuses it and broadcasts join.
		await join(a, topic);
		a.send({ type: 'cursor-snapshot', topic });
		await waitFor(() => cursorFrames(a, 'you').length === 1, 'snapshot you for a');
		const firstKey = cursorFrames(a, 'you')[0].key;
		expect(firstKey).toMatch(BASE64URL_16);
		a.send({ type: 'cursor', topic, data: { x: 1, y: 1 } });
		await waitFor(() => cursorFrames(a, 'join').some((d) => d.key === firstKey && d.renew === true), 'initial join for a');
		expect(cursorFrames(a, 'you').map((d) => d.key)).toEqual([firstKey, firstKey]);

		// b's snapshot allocates its wsState under maxConnections: 1, evicting a
		// and emitting a remove for firstKey; then b's move populates the room.
		await join(b, topic);
		b.send({ type: 'cursor-snapshot', topic });
		await waitFor(() => cursorFrames(b, 'you').length === 1, 'you for b');
		await waitFor(() => cursorFrames(a, 'remove').some((d) => d.key === firstKey), 'remove for evicted firstKey');
		b.send({ type: 'cursor', topic, data: { x: 2, y: 2 } });
		await waitFor(
			() => tracker.list(topic).length === 1 && tracker.list(topic)[0].user.name === 'user-2' && tracker.list(topic)[0].data.x === 2,
			'b landed in room'
		);

		// Readmitting a evicts b, draws a fresh key and emits a new you + join.
		a.send({ type: 'cursor', topic, data: { x: 3, y: 3 } });
		await waitFor(() => cursorFrames(a, 'you').length === 3, 'you after eviction readmission');
		const afterEvictKey = cursorFrames(a, 'you')[2].key;
		expect(afterEvictKey).toMatch(BASE64URL_16);
		expect(afterEvictKey).not.toBe(firstKey);
		await waitFor(() => cursorFrames(a, 'join').some((d) => d.key === afterEvictKey && d.renew === true), 'join after eviction readmission');
		await waitFor(
			() => tracker.list(topic).length === 1 && tracker.list(topic)[0].key === afterEvictKey && tracker.list(topic)[0].data.x === 3,
			'a landed after eviction'
		);

		// Explicit remove() ends residency so readmission draws another fresh key.
		tracker.remove(wsA, server.platform);
		await waitFor(() => tracker.list(topic).length === 0, 'removed a');
		await waitFor(() => cursorFrames(a, 'remove').some((d) => d.key === afterEvictKey), 'remove for afterEvictKey');
		a.send({ type: 'cursor', topic, data: { x: 4, y: 4 } });
		await waitFor(() => cursorFrames(a, 'you').length === 4, 'you after remove readmission');
		const afterRemoveKey = cursorFrames(a, 'you')[3].key;
		expect(afterRemoveKey).toMatch(BASE64URL_16);
		expect(afterRemoveKey).not.toBe(afterEvictKey);
		expect(afterRemoveKey).not.toBe(firstKey);
		await waitFor(() => cursorFrames(a, 'join').some((d) => d.key === afterRemoveKey && d.renew === true), 'join after remove readmission');
		await waitFor(
			() => tracker.list(topic).length === 1 && tracker.list(topic)[0].key === afterRemoveKey && tracker.list(topic)[0].data.x === 4,
			'a landed after remove'
		);

		// clear() ends residency so readmission draws yet another fresh key.
		tracker.clear();
		await waitFor(() => tracker.list(topic).length === 0, 'cleared');
		await waitFor(() => cursorFrames(a, 'remove').some((d) => d.key === afterRemoveKey), 'remove for afterRemoveKey');
		a.send({ type: 'cursor', topic, data: { x: 5, y: 5 } });
		await waitFor(() => cursorFrames(a, 'you').length === 5, 'you after clear readmission');
		const afterClearKey = cursorFrames(a, 'you')[4].key;
		expect(afterClearKey).toMatch(BASE64URL_16);
		expect(afterClearKey).not.toBe(afterRemoveKey);
		expect(afterClearKey).not.toBe(afterEvictKey);
		expect(afterClearKey).not.toBe(firstKey);
		await waitFor(() => cursorFrames(a, 'join').some((d) => d.key === afterClearKey && d.renew === true), 'join after clear readmission');
	});
});
