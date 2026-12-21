import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import * as Y from 'yjs';

class MockWebSocket {
	static CONNECTING = 0;
	static OPEN = 1;
	static CLOSING = 2;
	static CLOSED = 3;
	constructor(url) {
		this.url = url;
		this.readyState = MockWebSocket.CONNECTING;
		this._sent = [];
		this.binaryType = 'blob';
		MockWebSocket._last = this;
		queueMicrotask(() => {
			if (this.readyState === MockWebSocket.CONNECTING) {
				this.readyState = MockWebSocket.OPEN;
				this.onmessage?.({ data: '{"type":"welcome","wireRevision":1,"sessionId":"test"}' });
			}
		});
	}
	send(data) {
		this._sent.push(data);
	}
	close(code = 1000, reason = '') {
		this.readyState = MockWebSocket.CLOSED;
		this.onclose?.({ code, reason });
	}
	emit(obj) {
		this.onmessage?.({ data: JSON.stringify(obj) });
	}
}

globalThis.WebSocket = /** @type {any} */ (MockWebSocket);
globalThis.window = /** @type {any} */ ({ location: { protocol: 'http:', host: 'localhost:5173' } });

const clientModule = await import('../src/client.js');
const { createCrdtChannel } = await import('../src/plugins/crdt/channel.js');
const { CRDT_TOPIC_PREFIX } = await import('../src/plugins/crdt/client.js');

const flush = (ms = 15) => new Promise((r) => setTimeout(r, ms));

let topicCounter = 0;

function makeServer() {
	const name = 'doc-' + topicCounter++;
	const doc = new Y.Doc();
	const s = {
		name,
		doc,
		uploads: [],
		syncs: [],
		access: { read: true, write: true, comment: false },
		transport: {
			sendUpdate(bytes) {
				s.uploads.push(bytes);
				Y.applyUpdate(doc, new Uint8Array(bytes));
			},
			sync(sv) {
				s.syncs.push(sv);
				return Promise.resolve({
					topic: name,
					access: s.access,
					diff: Array.from(Y.encodeStateAsUpdate(doc, new Uint8Array(sv))),
					sv: Array.from(Y.encodeStateVector(doc))
				});
			}
		}
	};
	return s;
}

const wire = (s) => CRDT_TOPIC_PREFIX + s.name;

function captureUpdate(doc, fn) {
	let update = null;
	const grab = (u) => { update = u; };
	doc.on('update', grab);
	doc.transact(fn);
	doc.off('update', grab);
	return update;
}

const listeners = new Map();
let hidden = false;
let previousDocument;

const emit = next => {
	hidden = next;
	for (const fn of [...(listeners.get('visibilitychange') || [])]) fn();
};

beforeEach(async () => {
	listeners.clear();
	hidden = false;
	previousDocument = globalThis.document;
	globalThis.document = /** @type {any} */ ({
		get hidden() { return hidden; },
		addEventListener(type, fn) {
			if (!listeners.has(type)) listeners.set(type, new Set());
			listeners.get(type).add(fn);
		},
		removeEventListener(type, fn) { listeners.get(type)?.delete(fn); }
	});
	clientModule.connect().close();
	await flush(2);
	clientModule.connect();
});

afterEach(() => {
	clientModule.connect().close();
	if (previousDocument === undefined) delete globalThis.document;
	else globalThis.document = previousDocument;
});

describe('refocus recovery', () => {
	it('heals a degraded manual reconciliation immediately on refocus', async () => {
		const s = makeServer();
		let failNext = false;
		const sync = s.transport.sync;
		s.transport.sync = sv => {
			if (failNext) {
				s.syncs.push(sv);
				failNext = false;
				return Promise.reject(new Error('transient'));
			}
			return sync(sv);
		};
		const ch = createCrdtChannel({ transport: s.transport, reconcileIntervalMs: 0 });
		try {
			await flush();
			expect(s.syncs).toHaveLength(1);

			failNext = true;
			ch.resync();
			await flush();
			expect(ch.degraded).toBe(true);
			expect(s.syncs).toHaveLength(2);
			emit(true);
			emit(false);
			await flush();
			expect(ch.degraded).toBe(false);
			expect(ch.synced).toBe(true);
			expect(s.syncs).toHaveLength(3);
		} finally {
			ch.destroy();
		}
	});

	it('heals causally pending updates on refocus before timer recovery', async () => {
		const s = makeServer();
		const ch = createCrdtChannel({ transport: s.transport, reconcileIntervalMs: 0 });
		try {
			await flush();
			expect(s.syncs).toHaveLength(1);

			emit(true);
			const peer = new Y.Doc();
			Y.applyUpdate(peer, Y.encodeStateAsUpdate(s.doc));
			const u1 = captureUpdate(peer, () => peer.getMap('root').set('pending-refocus', 1));
			const u2 = captureUpdate(peer, () => peer.getMap('root').set('pending-refocus', 2));
			Y.applyUpdate(s.doc, u1);
			Y.applyUpdate(s.doc, u2);
			MockWebSocket._last.emit({ topic: wire(s), event: 'crdt', data: { op: 'update', bytes: Array.from(u2) } });
			await flush(2);
			expect(ch.map().get('pending-refocus')).toBeUndefined();
			expect(s.syncs).toHaveLength(1);
			emit(false);
			await flush();
			expect(s.syncs).toHaveLength(2);
			expect(ch.map().get('pending-refocus')).toBe(2);
		} finally {
			ch.destroy();
		}
	});
});
