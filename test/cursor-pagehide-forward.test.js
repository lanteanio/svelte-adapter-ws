// The canvas handle forwards the page lifecycle to its dedicated worker, which
// closes and reopens its own socket. The worker survives: its canvas can only
// be transferred once.

import { describe, it, expect, beforeEach, vi } from 'vitest';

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
	send(data) { this._sent.push(data); }
	close(code = 1000, reason = '') {
		this.readyState = MockWebSocket.CLOSED;
		this.onclose?.({ code, reason });
	}
}

class MockWorker {
	static instances = [];
	constructor(url, opts) {
		this.url = String(url);
		this.opts = opts;
		this.posted = [];
		this.terminated = false;
		this.onmessage = null;
		MockWorker.instances.push(this);
	}
	postMessage(msg, transfer) { this.posted.push({ msg, transfer }); }
	terminate() { this.terminated = true; }
}

class MockOffscreen {}

globalThis.WebSocket = /** @type {any} */ (MockWebSocket);
globalThis.Worker = /** @type {any} */ (MockWorker);
globalThis.OffscreenCanvas = /** @type {any} */ (MockOffscreen);
globalThis.window = /** @type {any} */ ({ location: { protocol: 'http:', host: 'localhost:5173' }, devicePixelRatio: 2 });
globalThis.requestAnimationFrame = /** @type {any} */ ((cb) => setTimeout(cb, 0));
globalThis.cancelAnimationFrame = clearTimeout;

const clientModule = await import('../src/client.js');
const cursorClient = await import('../src/plugins/cursor/client.js');
const { selfChannels } = await import('../src/plugins/cursor/cursor-store.js');

const flush = (ms = 10) => new Promise((r) => setTimeout(r, ms));

function makeCanvas() {
	const ctx = { clearRect() {}, beginPath() {}, fill() {}, drawImage() {}, arc() {}, globalCompositeOperation: 'source-over', fillStyle: '' };
	return {
		clientWidth: 300,
		clientHeight: 150,
		scrollLeft: 0,
		scrollTop: 0,
		width: 0,
		height: 0,
		ctx,
		_transfers: 0,
		transferControlToOffscreen() {
			if (this._transfers++ > 0) throw new Error('InvalidStateError: surface already transferred');
			return new MockOffscreen();
		},
		getContext(t) { return t === '2d' ? ctx : null; }
	};
}

let topicCounter = 0;
const freshTopic = () => 'board-' + topicCounter++;

beforeEach(async () => {
	try { clientModule.connect().close(); } catch { /* no singleton yet */ }
	MockWorker.instances.length = 0;
	MockWebSocket._last = null;
	await flush(2);
	clientModule.connect();
});

const ofType = (worker, type) => worker.posted.filter((p) => p.msg && p.msg.type === type);

describe('cursor worker page lifecycle forwarding', () => {
	it('forwards window pagehide and pageshow to the dedicated worker without terminating it', async () => {
		clientModule.connect().close();
		const win = Object.assign(new EventTarget(), { location: { protocol: 'http:', host: 'localhost:5173' }, devicePixelRatio: 2 });
		const doc = Object.assign(new EventTarget(), { hidden: false });
		vi.stubGlobal('window', win);
		vi.stubGlobal('document', doc);
		const conn = clientModule.connect();
		const canvas = makeCanvas();
		const handle = cursorClient.cursor(freshTopic(), { canvas, rendering: 'worker' });
		const stop = handle.mount();
		try {
			await flush();
			const worker = MockWorker.instances[0];
			expect(worker).toBeDefined();
			expect(ofType(worker, 'pagehide')).toHaveLength(0);
			win.dispatchEvent(new Event('pagehide'));
			expect(ofType(worker, 'pagehide')).toHaveLength(1);
			expect(worker.terminated).toBe(false);
			win.dispatchEvent(new Event('pageshow'));
			await flush(30);
			expect(ofType(worker, 'pageshow')).toHaveLength(1);
			expect(worker.terminated).toBe(false);
			expect(MockWorker.instances).toHaveLength(1);
			expect(canvas._transfers).toBeLessThanOrEqual(1);
		} finally {
			stop();
			conn.close();
			vi.unstubAllGlobals();
		}
	});

	it('releases the identity capture of move() when the canvas unmounts', async () => {
		const topic = freshTopic();
		const stop = cursorClient.cursor(topic, { canvas: makeCanvas(), rendering: 'worker' }).mount();
		await flush();
		cursorClient.move(topic, { x: 1, y: 2 });
		expect(selfChannels.has(topic)).toBe(true);
		stop();
		expect(selfChannels.has(topic)).toBe(false);
	});
});
