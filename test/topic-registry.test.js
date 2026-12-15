import { describe, expect, it } from 'vitest';
import {
	registerSocket,
	unregisterSocket,
	subscribeSocket,
	unsubscribeSocket,
	markSocketClosing,
	numSubscribers,
	subscribersOf
} from '../src/runtime/handler/topic-registry.js';
import { wrapWebSocket } from '../src/runtime/handler/ws-facade.js';
import { closeDrainOptions, onPeerClose } from '../src/runtime/handler/ws-close.js';

function fakeSocket(readyState = 1) {
	return /** @type {any} */ ({
		readyState,
		bufferedAmount: 0,
		sent: [],
		terminated: false,
		closed: false,
		send(payload, _opts, cb) {
			this.sent.push(payload);
			if (cb) cb();
		},
		close() {
			this.closed = true;
			this.readyState = 2;
		},
		terminate() {
			this.terminated = true;
			this.readyState = 2;
		},
		_socket: { remoteAddress: '127.0.0.1' }
	});
}

describe('O(1) CLOSING-aware numSubscribers in topic-registry', () => {
	it('tracks subscribe, unsubscribe, markSocketClosing, and unregisterSocket without double-decrement', () => {
		const topic = 'tr-unit-basic-' + Math.random();
		const s1 = fakeSocket(1);
		const s2 = fakeSocket(1);
		registerSocket(s1);
		registerSocket(s2);
		try {
			expect(numSubscribers(topic)).toBe(0);
			subscribeSocket(s1, topic);
			subscribeSocket(s1, topic); // duplicate subscribe is a no-op
			subscribeSocket(s2, topic);
			expect(numSubscribers(topic)).toBe(2);

			// Transition s1 into CLOSING before close event unregisters it.
			s1.readyState = 2;
			markSocketClosing(s1);
			expect(numSubscribers(topic)).toBe(1);
			// Subscribers set still retains s1 until unregisterSocket, matching prior semantics.
			expect(subscribersOf(topic)?.has(s1)).toBe(true);

			// Repeated markSocketClosing and subsequent unregisterSocket must not double-decrement.
			markSocketClosing(s1);
			expect(numSubscribers(topic)).toBe(1);
			unregisterSocket(s1);
			expect(numSubscribers(topic)).toBe(1);

			// Unsubscribing an open socket decrements cleanly.
			expect(unsubscribeSocket(s2, topic)).toBe(true);
			expect(unsubscribeSocket(s2, topic)).toBe(false);
			expect(numSubscribers(topic)).toBe(0);
		} finally {
			unregisterSocket(s1);
			unregisterSocket(s2);
		}
	});

	it('does not count sockets registered or subscribed while non-OPEN', () => {
		const topic = 'tr-unit-nonopen-' + Math.random();
		const closing = fakeSocket(2);
		const drifted = fakeSocket(1);
		registerSocket(closing);
		registerSocket(drifted);
		try {
			subscribeSocket(closing, topic);
			expect(numSubscribers(topic)).toBe(0);

			subscribeSocket(drifted, topic);
			expect(numSubscribers(topic)).toBe(1);

			// If readyState changed externally before a subsequent subscribe on another topic,
			// subscribeSocket reconciles the socket out of open counts.
			drifted.readyState = 2;
			const topic2 = topic + '-second';
			subscribeSocket(drifted, topic2);
			expect(numSubscribers(topic)).toBe(0);
			expect(numSubscribers(topic2)).toBe(0);
		} finally {
			unregisterSocket(closing);
			unregisterSocket(drifted);
		}
	});

	it('drops numSubscribers synchronously on facade.end(), facade.close(), and backpressure terminate', () => {
		const topic = 'tr-unit-facade-' + Math.random();
		const sEnd = fakeSocket(1);
		const sClose = fakeSocket(1);
		const sDrop = fakeSocket(1);
		sDrop.bufferedAmount = 4096;
		registerSocket(sEnd);
		registerSocket(sClose);
		registerSocket(sDrop);
		const fEnd = wrapWebSocket(sEnd, {}, { maxBackpressure: 1024, closeOnBackpressureLimit: false, compressionEnabled: false });
		const fClose = wrapWebSocket(sClose, {}, { maxBackpressure: 1024, closeOnBackpressureLimit: false, compressionEnabled: false });
		const fDrop = wrapWebSocket(sDrop, {}, { maxBackpressure: 1024, closeOnBackpressureLimit: true, compressionEnabled: false });
		try {
			fEnd.subscribe(topic);
			fClose.subscribe(topic);
			fDrop.subscribe(topic);
			expect(numSubscribers(topic)).toBe(3);

			// end() drops count synchronously even before unregisterSocket runs.
			fEnd.end(1000, 'bye');
			expect(sEnd.readyState).toBe(2);
			expect(numSubscribers(topic)).toBe(2);

			// close() drops count synchronously even before unregisterSocket runs.
			fClose.close();
			expect(sClose.readyState).toBe(2);
			expect(numSubscribers(topic)).toBe(1);

			// closeOnBackpressureLimit terminate drops count synchronously.
			expect(fDrop.send('too-much')).toBe(2);
			expect(sDrop.terminated).toBe(true);
			expect(numSubscribers(topic)).toBe(0);
		} finally {
			unregisterSocket(sEnd);
			unregisterSocket(sClose);
			unregisterSocket(sDrop);
		}
	});

	it('drops numSubscribers synchronously through closeDrainOptions WebSocket subclass close/peer-close/terminate', () => {
		const topic = 'tr-unit-wsclose-' + Math.random();
		class BaseWs {
			static OPEN = 1;
			readyState = 1;
			_closeFrameReceived = false;
			_closeCode = 1000;
			_closeMessage = Buffer.alloc(0);
			close() { this.readyState = 2; }
			terminate() { this.readyState = 2; }
		}
		const { WebSocket: ManagedWs } = closeDrainOptions(/** @type {any} */ (BaseWs), 5000);
		const a = /** @type {any} */ (new ManagedWs());
		const b = /** @type {any} */ (new ManagedWs());
		registerSocket(a);
		registerSocket(b);
		try {
			subscribeSocket(a, topic);
			subscribeSocket(b, topic);
			expect(numSubscribers(topic)).toBe(2);

			// Peer close frame triggers close() -> markSocketClosing BEFORE onPeerClose callback.
			let countInsidePeerClose = -1;
			onPeerClose(a, () => { countInsidePeerClose = numSubscribers(topic); });
			a._closeFrameReceived = true;
			a.close(1000);
			expect(countInsidePeerClose).toBe(1);
			expect(numSubscribers(topic)).toBe(1);

			// Direct terminate() on the managed WebSocket drops count synchronously.
			b.terminate();
			expect(numSubscribers(topic)).toBe(0);
		} finally {
			unregisterSocket(a);
			unregisterSocket(b);
		}
	});
});
