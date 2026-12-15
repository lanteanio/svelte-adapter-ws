// The facade contract in isolation: the tri-state send synthesized from
// bufferedAmount and the ceiling, and throw-on-closed for the accessors -
// the two behaviors the ws library does not provide and sibling packages
// depend on.

import { describe, expect, it, vi } from 'vitest';
import { Sender } from 'ws';
import { publishShared, wrapWebSocket, CLOSED_MESSAGE } from '../src/runtime/handler/ws-facade.js';
import { registerSocket, unregisterSocket } from '../src/runtime/handler/topic-registry.js';
import { createDeliveryAuthorization } from '../src/runtime/utils/delivery-authorization.js';

/**
 * @param {{ readyState?: number, bufferedAmount?: number }} [init]
 */
function fakeRawWs(init = {}) {
	/** @type {any} */
	const raw = {
		readyState: init.readyState ?? 1,
		bufferedAmount: init.bufferedAmount ?? 0,
		sent: /** @type {any[]} */ ([]),
		terminated: false,
		send(payload, _opts, cb) {
			this.sent.push(payload);
			if (cb) this._cb = cb;
		},
		terminate() { this.terminated = true; this.readyState = 3; },
		close() { this.readyState = 3; },
		_socket: { remoteAddress: '203.0.113.9' }
	};
	return raw;
}

/** @param {any} raw @param {object} [opts] */
function facadeFor(raw, opts = {}) {
	registerSocket(raw);
	return wrapWebSocket(raw, { tag: 'ud' }, {
		maxBackpressure: 1024,
		closeOnBackpressureLimit: false,
		compressionEnabled: false,
		...opts
	});
}

describe('tri-state send synthesis', () => {
	it('answers 1 for a clean flush', () => {
		const raw = fakeRawWs();
		const facade = facadeFor(raw);
		expect(facade.send('hello')).toBe(1);
		expect(raw.sent).toEqual(['hello']);
		unregisterSocket(raw);
	});

	it('answers 0 when bytes stay buffered behind backpressure', () => {
		const raw = fakeRawWs();
		raw.send = function (payload, _opts, cb) {
			this.sent.push(payload);
			this.bufferedAmount = 512;
			if (cb) this._cb = cb;
		};
		const facade = facadeFor(raw);
		expect(facade.send('queued')).toBe(0);
		expect(raw.sent).toEqual(['queued']);
		unregisterSocket(raw);
	});

	it('answers 2 and sheds without sending past the ceiling', () => {
		const raw = fakeRawWs({ bufferedAmount: 4096 });
		let dropped = 0;
		const facade = facadeFor(raw, { onDrop: (bytes) => { dropped = bytes; } });
		expect(facade.send('shed-me')).toBe(2);
		expect(raw.sent).toEqual([]);
		expect(dropped).toBe('shed-me'.length);
		expect(raw.terminated).toBe(false);
		unregisterSocket(raw);
	});

	it('terminates the pinned consumer under closeOnBackpressureLimit', () => {
		const raw = fakeRawWs({ bufferedAmount: 4096 });
		const facade = facadeFor(raw, { closeOnBackpressureLimit: true });
		expect(facade.send('shed-me')).toBe(2);
		expect(raw.terminated).toBe(true);
		unregisterSocket(raw);
	});

	it('fires the drain hook once per pressure episode when the buffer empties', () => {
		const raw = fakeRawWs();
		let drains = 0;
		raw.send = function (payload, _opts, cb) {
			this.sent.push(payload);
			this.bufferedAmount = 256;
			this._cb = cb;
		};
		const facade = facadeFor(raw, { onDrain: () => { drains++; } });
		expect(facade.send('a')).toBe(0);
		// Flush callback with bytes still buffered: no drain yet.
		raw._cb();
		expect(drains).toBe(0);
		// Buffer empties: exactly one drain.
		raw.bufferedAmount = 0;
		raw._cb();
		raw._cb();
		expect(drains).toBe(1);
		unregisterSocket(raw);
	});

	it('wakes the held delivery queue after raw transport bytes drain', () => {
		vi.useFakeTimers();
		// A raw protocol write can leave bytes without calling facade.send or
		// scheduling its write callback. Model only that transport pressure.
		const raw = fakeRawWs({ bufferedAmount: 32 });
		const gate = createDeliveryAuthorization();
		const decisions = [];
		gate.configure((_socket, delivery) => {
			decisions.push(delivery.event);
			return true;
		});
		const onDrain = vi.fn((socket) => gate.drain(socket));
		const facade = facadeFor(raw, { onDrain });
		const first = '{"topic":"room","event":"first"}';
		const second = '{"topic":"room","event":"second"}';
		try {
			expect(gate.send(facade, first)).toBe(0);
			expect(gate.send(facade, second)).toBe(0);
			vi.advanceTimersByTime(75);
			expect(decisions).toEqual([]);
			expect(onDrain).not.toHaveBeenCalled();
			expect(raw.sent).toEqual([]);

			raw.bufferedAmount = 0;
			vi.advanceTimersByTime(100);
			expect(raw.sent).toEqual([first, second]);
			expect(decisions).toEqual(['first', 'second']);
			expect(onDrain).toHaveBeenCalledExactlyOnceWith(facade);
			expect(gate.holding).toBe(0);
			expect(vi.getTimerCount()).toBe(0);
		} finally {
			gate.closed(facade);
			unregisterSocket(raw);
			vi.useRealTimers();
		}
	});
});

describe('throw-on-closed contract', () => {
	it('throws from every accessor a liveness sweep relies on', () => {
		const raw = fakeRawWs({ readyState: 3 });
		const facade = facadeFor(raw);
		for (const call of [
			() => facade.send('x'),
			() => facade.subscribe('t'),
			() => facade.unsubscribe('t'),
			() => facade.getBufferedAmount(),
			() => facade.publish('t', 'x')
		]) {
			expect(call).toThrow(CLOSED_MESSAGE);
		}
		// userData outlives the handle, as the family's socket keeps it: a
		// caller that reads it after the close is not thrown at, and the send
		// above is where the closed socket refuses.
		expect(() => facade.getUserData()).not.toThrow();
		// close/end stay safe no-ops - nothing reaps through them.
		expect(() => facade.close()).not.toThrow();
		expect(() => facade.end(1000)).not.toThrow();
		unregisterSocket(raw);
	});

	it('keeps userData identity for the connection life while open', () => {
		const raw = fakeRawWs();
		const facade = facadeFor(raw);
		expect(facade.getUserData()).toBe(facade.getUserData());
		unregisterSocket(raw);
	});
});

describe('address encoding', () => {
	it('returns raw IPv4 bytes', () => {
		const raw = fakeRawWs();
		const facade = facadeFor(raw);
		expect([...new Uint8Array(facade.getRemoteAddress())]).toEqual([203, 0, 113, 9]);
		unregisterSocket(raw);
	});

	it('returns 16 bytes for IPv6 and text form verbatim', () => {
		const raw = fakeRawWs();
		raw._socket.remoteAddress = '2001:db8::1';
		const facade = facadeFor(raw);
		expect(new Uint8Array(facade.getRemoteAddress()).byteLength).toBe(16);
		expect(new TextDecoder().decode(facade.getRemoteAddressAsText())).toBe('2001:db8::1');
		unregisterSocket(raw);
	});
});

describe('immediate publication writes', () => {
	function recipient(options) {
		const raw = fakeRawWs();
		raw.extensions = '';
		raw._socket.writable = true;
		raw._sender = {
			_state: 0,
			_firstFragment: true,
			sendFrame(parts, done) { raw.sent.push(parts); raw._cb = done; }
		};
		const facade = facadeFor(raw, options);
		unregisterSocket(raw);
		return { raw, facade };
	}

	it.each([0, 1, 125, 126, 65535, 65536])('writes one shared server frame for %i bytes', (size) => {
		const message = Buffer.alloc(size, 0x7f);
		const expected = Buffer.concat(Sender.frame(message, { fin: true, opcode: 2, mask: false }));
		const publication = { frame: null };
		for (let i = 0; i < 2; i++) {
			const { raw, facade } = recipient();
			expect(publishShared(facade, message, true, false, publication)).toBe(1);
			expect(raw.sent).toHaveLength(1);
			expect(raw.sent[0]).toHaveLength(1);
			expect(raw.sent[0][0]).toBe(publication.frame);
			expect(publication.frame.equals(expected)).toBe(true);
		}
	});

	it('counts UTF-8 bytes at the extended-length boundary', () => {
		const { raw, facade } = recipient();
		const message = '\u00e9'.repeat(63);
		expect(publishShared(facade, message, false, false, {})).toBe(1);
		expect(raw.sent[0][0]).toEqual(Buffer.concat(Sender.frame(message, { fin: true, opcode: 1, mask: false })));
	});

	it('preserves decorated sends and leaves busy or extended senders to ws', () => {
		const publication = { frame: null };
		for (const change of [
			(raw) => { raw._sender._state = 1; },
			(raw) => { raw._sender._firstFragment = false; },
			(raw) => { raw._sender = undefined; },
			(raw) => { raw._sender.sendFrame = undefined; },
			(raw) => { raw._socket.writable = false; },
			(raw) => { raw.extensions = 'permessage-deflate'; }
		]) {
			const { raw, facade } = recipient();
			change(raw);
			expect(publishShared(facade, 'same', false, false, publication)).toBe(1);
			expect(raw.sent).toEqual(['same']);
		}
		const compressed = recipient({ compressionEnabled: true });
		compressed.raw.extensions = 'another-extension';
		expect(publishShared(compressed.facade, 'same', false, true, publication)).toBe(1);
		expect(compressed.raw.sent).toEqual(['same']);
		const decorated = recipient();
		const original = decorated.facade.send;
		decorated.facade.send = vi.fn(() => 2);
		expect(publishShared(decorated.facade, 'same', false, false, publication)).toBe(2);
		expect(decorated.facade.send).toHaveBeenCalledExactlyOnceWith('same', false, false);
		expect(publication.frame).toBeNull();
		decorated.facade.send = original;
		expect(publishShared(decorated.facade, 'same', false, false, publication)).toBe(1);
		expect(publication.frame).toBe(decorated.raw.sent[0][0]);
	});

	it('charges only flushed bytes and respects a separate socket cork', async () => {
		const raw = fakeRawWs();
		raw.extensions = '';
		Object.assign(raw._socket, {
			writable: true,
			writableHighWaterMark: 1024,
			writableCorked: 0,
			cork() { this.writableCorked++; },
			uncork() { this.writableCorked--; }
		});
		raw._sender = {
			_state: 0, _firstFragment: true,
			sendFrame([frame], done) {
				raw.sent.push(frame);
				raw.bufferedAmount += frame.length;
				raw._cb = done;
			}
		};
		const onDrain = vi.fn();
		const facade = facadeFor(raw, { onDrain, maxBackpressure: 16 });
		unregisterSocket(raw);
		const payload = Buffer.alloc(6);
		expect(facade.send(payload, true)).toBe(1);
		expect(facade.getBufferedAmount()).toBe(0);
		expect(raw._socket.writableCorked).toBe(1);
		// At the ceiling the adapter flushes synchronously. Here the
		// transport retains all bytes, so the very next send must shed.
		expect(facade.send(payload, true)).toBe(0);
		expect(raw._socket.writableCorked).toBe(0);
		expect(facade.getBufferedAmount()).toBe(16);
		expect(facade.send(payload, true)).toBe(2);
		raw.bufferedAmount = 0;
		raw._cb();
		expect(onDrain).toHaveBeenCalledOnce();
		expect(facade.send(payload, true)).toBe(1);
		await Promise.resolve();
		// Do not read the buffered amount before drain. The microtask
		// must observe pressure even if the application never polls.
		expect(raw.bufferedAmount).toBe(8);
		raw.bufferedAmount = 0;
		raw._cb();
		expect(onDrain).toHaveBeenCalledTimes(2);

		raw._socket.cork();
		expect(facade.send(payload, true)).toBe(0);
		await Promise.resolve();
		expect(raw._socket.writableCorked).toBe(1);
		expect(facade.getBufferedAmount()).toBe(8);
		raw._socket.uncork();
		raw.bufferedAmount = 0;
		raw._cb();
		expect(onDrain).toHaveBeenCalledTimes(3);

		raw._socket.uncork = function () { this.writableCorked--; raw.bufferedAmount = 0; };
		raw.ping = vi.fn();
		expect(facade.send(payload, true)).toBe(1);
		expect(raw._socket.writableCorked).toBe(1);
		expect(facade.ping('p')).toBe(1);
		expect(raw._socket.writableCorked).toBe(0);
		expect(raw.ping).toHaveBeenCalledOnce();

		// A single text publication needs no cork or deferred write.
		raw._sender.sendFrame = () => {
			if (raw._socket.writableCorked) raw.bufferedAmount += 5;
		};
		for (let turn = 0; turn < 2; turn++) {
			expect(publishShared(facade, 'one', false, false, {})).toBe(1);
			expect(raw._socket.writableCorked).toBe(0);
			expect(publishShared(facade, 'two', false, false, {})).toBe(1);
			expect(raw._socket.writableCorked).toBe(1);
			await Promise.resolve();
			expect(raw._socket.writableCorked).toBe(0);
		}
	});

	it('reports actual transport pressure and applies the ceiling per recipient', () => {
		const onDrain = vi.fn(), onDrop = vi.fn();
		const publication = { frame: null };
		const { raw, facade } = recipient({ onDrain, onDrop });
		raw._sender.sendFrame = (parts, done) => {
			raw.bufferedAmount = 1024;
			raw._cb = done;
		};
		expect(publishShared(facade, 'same', false, false, publication)).toBe(0);
		expect(facade.getBufferedAmount()).toBe(1024);
		expect(publishShared(facade, 'same', false, false, publication)).toBe(2);
		expect(onDrop).toHaveBeenCalledExactlyOnceWith(4);
		expect(onDrain).not.toHaveBeenCalled();
		raw.bufferedAmount = 0;
		raw._cb();
		raw._cb();
		expect(onDrain).toHaveBeenCalledOnce();
		expect(publishShared(recipient().facade, 'same', false, false, publication)).toBe(1);
		const slow = recipient({ closeOnBackpressureLimit: true });
		slow.raw.bufferedAmount = 1024;
		expect(publishShared(slow.facade, 'same', false, false, publication)).toBe(2);
		expect(slow.raw.terminated).toBe(true);
	});

	it('retains a callback per peer and corks encrypted TLS sockets', async () => {
		const rawA = fakeRawWs();
		rawA.extensions = '';
		Object.assign(rawA._socket, {
			encrypted: true,
			writable: true,
			writableHighWaterMark: 1024,
			writableCorked: 0,
			cork() { this.writableCorked++; },
			uncork() { this.writableCorked--; }
		});
		rawA._sender = {
			_state: 0, _firstFragment: true, _queue: [],
			sendFrame([frame], done) {
				rawA.sent.push(frame);
				rawA.bufferedAmount += frame.length;
				rawA._cb = done;
			}
		};
		const rawB = fakeRawWs();
		rawB.extensions = '';
		Object.assign(rawB._socket, {
			encrypted: true,
			writable: true,
			writableHighWaterMark: 1024,
			writableCorked: 0,
			cork() { this.writableCorked++; },
			uncork() { this.writableCorked--; }
		});
		rawB._sender = {
			_state: 0, _firstFragment: true, _queue: [],
			sendFrame([frame], done) {
				rawB.sent.push(frame);
				rawB.bufferedAmount += frame.length;
				rawB._cb = done;
			}
		};
		const facadeA = facadeFor(rawA, { maxBackpressure: 256 });
		const facadeB = facadeFor(rawB, { maxBackpressure: 256 });
		unregisterSocket(rawA);
		unregisterSocket(rawB);

		expect(Object.getPrototypeOf(facadeA)).toBe(Object.getPrototypeOf(facadeB));
		expect(Object.hasOwn(facadeA, 'send')).toBe(false);
		expect(Object.hasOwn(facadeA, 'close')).toBe(false);
		expect(Object.hasOwn(facadeA, 'publish')).toBe(false);
		const send = facadeA.send;
		expect(facadeA.send).toBe(send);
		expect(send).not.toBe(facadeB.send);

		const payload = Buffer.alloc(12, 0x2a);
		expect(send(payload, true)).toBe(1);
		expect(facadeB.send(payload, true)).toBe(1);
		expect(rawA._socket.writableCorked).toBe(1);
		expect(rawB._socket.writableCorked).toBe(1);
		await Promise.resolve();
		expect(rawA._socket.writableCorked).toBe(0);
		expect(rawB._socket.writableCorked).toBe(0);
	});

	it('deflates once per windowBits on shared compressed fan-out and respects threshold and takeover', async () => {
		const { inflateRawSync, constants } = await import('node:zlib');
		function compressedRecipient(bits = 15, { threshold = 1024, noTakeover = true, customOpts = false } = {}) {
			const { raw, facade } = recipient({ compressionEnabled: true, maxBackpressure: 65536 });
			raw.extensions = 'permessage-deflate';
			raw._sender._queue = [];
			raw._extensions = {
				'permessage-deflate': {
					_isServer: true,
					_threshold: threshold,
					_deflate: null,
					_options: customOpts ? { zlibDeflateOptions: { level: 1 } } : {},
					params: {
						server_no_context_takeover: noTakeover,
						server_max_window_bits: bits
					}
				}
			};
			return { raw, facade };
		}

		// >= threshold: deflates once per windowBits, sets RSV1 (0x40), shares exact Buffer across peers
		const text = JSON.stringify({ topic: 'room', event: 'tick', data: 'abcdefghij'.repeat(160) });
		const pub = { frame: null };
		const p1 = compressedRecipient(15);
		const p2 = compressedRecipient(15);
		const p3 = compressedRecipient(12);
		expect(publishShared(p1.facade, text, false, true, pub)).toBe(1);
		expect(publishShared(p2.facade, text, false, true, pub)).toBe(1);
		expect(publishShared(p3.facade, text, false, true, pub)).toBe(1);

		const f1 = p1.raw.sent[0][0];
		const f2 = p2.raw.sent[0][0];
		const f3 = p3.raw.sent[0][0];
		expect(f1).toBe(f2); // exact shared compressed Buffer for same windowBits
		expect(f1[0]).toBe(0xc1); // FIN | RSV1 | text opcode
		expect(f3[0]).toBe(0xc1);

		function decodeRsv1Text(frame) {
			const lenByte = frame[1] & 0x7f;
			const offset = lenByte < 126 ? 2 : lenByte === 126 ? 4 : 10;
			const body = frame.subarray(offset);
			return inflateRawSync(Buffer.concat([body, Buffer.from([0x00, 0x00, 0xff, 0xff])]), {
				finishFlush: constants.Z_SYNC_FLUSH
			}).toString('utf8');
		}
		expect(decodeRsv1Text(f1)).toBe(text);
		expect(decodeRsv1Text(f3)).toBe(text);

		// < threshold: shared uncompressed frame (RSV1 = 0)
		const smallPub = { frame: null };
		const s1 = compressedRecipient(15, { threshold: 1024 });
		const s2 = compressedRecipient(15, { threshold: 1024 });
		expect(publishShared(s1.facade, 'tiny', false, true, smallPub)).toBe(1);
		expect(publishShared(s2.facade, 'tiny', false, true, smallPub)).toBe(1);
		expect(s1.raw.sent[0][0]).toBe(s2.raw.sent[0][0]);
		expect(s1.raw.sent[0][0][0]).toBe(0x81); // FIN | text (no RSV1)

		// context takeover enabled, custom zlibDeflateOptions, or > 16 KiB: falls back to rawWs.send
		const takeoverPeer = compressedRecipient(15, { noTakeover: false });
		expect(publishShared(takeoverPeer.facade, text, false, true, { frame: null })).toBe(1);
		expect(takeoverPeer.raw.sent).toEqual([text]);

		const customPeer = compressedRecipient(15, { customOpts: true });
		expect(publishShared(customPeer.facade, text, false, true, { frame: null })).toBe(1);
		expect(customPeer.raw.sent).toEqual([text]);

		const huge = 'x'.repeat(20_000);
		const hugePeer = compressedRecipient(15);
		expect(publishShared(hugePeer.facade, huge, false, true, { frame: null })).toBe(1);
		expect(hugePeer.raw.sent).toEqual([huge]);
	});
});
