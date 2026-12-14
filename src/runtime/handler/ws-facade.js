// The uWS-shaped socket facade over a `ws` WebSocket.
//
// The `ws` library never throws on a closed socket and its send() returns
// nothing, so the two halves of the family socket contract are synthesized
// here: the TRI-STATE send result (0 = enqueued behind backpressure, 1 = sent
// clean, 2 = dropped past maxBackpressure) from `bufferedAmount` and the
// backpressure ceiling, and the THROW-ON-CLOSED behavior for the accessors -
// sibling packages reap dead sockets by catching exactly that throw, so a
// facade that answered 0 instead would silently break their liveness sweeps.
// Platform methods that must be closed-socket safe catch the throw themselves
// and bump `closedWsAborts`.

import { beginFragments, sendFragment, sendLastFragment, pingPayload, socketPayload, socketTopic } from './socket-payload.js';
import { subscribeSocket, unsubscribeSocket, socketHolds, socketTopicList, subscribersOf } from './topic-registry.js';
import { applicationCloseReason } from '../utils/close-frame.js';
import { observeWsDrain } from './ws-drain-observer.js';
import { isUint8Array } from 'node:util/types';
import { microtask } from '../runtime.js';

const OPEN = 1;
// Keep the internal write path off the public socket. If an app wrapped
// send(), it still receives each publication with its original arguments.
const SHARED_WRITER = Symbol('shared writer');

// Pay for one turn boundary across all subscribers. A lone text frame
// goes straight to the socket, while a second one can start a burst.
let textTurn = 1;
let turnScheduled = false;
function advanceTextTurn() {
	textTurn++;
	turnScheduled = false;
}

/**
 * Frame one final, unmasked server message. The header and payload go to
 * Node in one write and can share a vector write with adjacent frames.
 * @param {string | Uint8Array} payload
 * @param {boolean} binary
 */
function encodeFrame(payload, binary) {
	const size = typeof payload === 'string' ? Buffer.byteLength(payload) : payload.byteLength;
	const prefix = size < 126 ? 2 : size <= 65535 ? 4 : 10;
	const frame = Buffer.allocUnsafe(prefix + size);
	frame[0] = binary ? 0x82 : 0x81;
	if (prefix === 2) frame[1] = size;
	else if (prefix === 4) {
		frame[1] = 126;
		frame.writeUInt16BE(size, 2);
	} else {
		frame[1] = 127;
		frame[2] = frame[3] = 0;
		frame.writeUIntBE(size, 4, 6);
	}
	if (typeof payload === 'string') frame.write(payload, prefix);
	else frame.set(payload, prefix);
	return frame;
}

/**
 * A publication is private to one synchronous fan-out of identical bytes.
 * @param {any} facade
 * @param {string | Uint8Array} message
 * @param {boolean} binary
 * @param {boolean} compress
 * @param {{ frame: Buffer | null } | null} publication
 */
export function publishShared(facade, message, binary, compress, publication) {
	const writer = publication !== null ? facade[SHARED_WRITER] : undefined;
	if (writer !== undefined && facade.send === writer.original) return writer.write(message, binary, compress, publication);
	return facade.send(message, binary, compress);
}

const CLOSED_MESSAGE = 'Invalid access of closed WebSocket';

const SEND_TEXT = Object.freeze({ binary: false });
const SEND_BINARY = Object.freeze({ binary: true });
const SEND_TEXT_COMPRESS = Object.freeze({ binary: false, compress: true });
const SEND_TEXT_NO_COMPRESS = Object.freeze({ binary: false, compress: false });
const SEND_BINARY_COMPRESS = Object.freeze({ binary: true, compress: true });
const SEND_BINARY_NO_COMPRESS = Object.freeze({ binary: true, compress: false });

/** @returns {never} */
function throwClosed() {
	throw new Error(CLOSED_MESSAGE);
}

/**
 * @typedef {{
 *   maxBackpressure: number,
 *   closeOnBackpressureLimit: boolean,
 *   compressionEnabled: boolean,
 *   onDrop?: (byteLength: number) => void,
 *   onDrain?: (facade: object) => void,
 *   onEnd?: (code: number | undefined, reason: string | Uint8Array | undefined) => void,
 *   onEnded?: () => void
 * }} FacadeOptions
 */

/**
 * Wrap a ws WebSocket in the uWS-shaped surface the family contract names.
 * One wrapper per connection for its whole life; `getUserData()` returns the
 * same object identity throughout.
 *
 * @param {import('ws').WebSocket} rawWs
 * @param {object} userData
 * @param {FacadeOptions} opts
 */
export function wrapWebSocket(rawWs, userData, opts) {
	const drain = observeWsDrain(rawWs, () => opts.onDrain?.(facade));
	const onFlushed = drain.check;
	rawWs.once?.('close', drain.cancel);

	// Only start a cork on an empty transport. Never discount bytes queued
	// by another writer, and submit pending frames before a control frame,
	// a close or a send through a different path.
	const socket = /** @type {any} */ (rawWs)._socket;
	const limit = !opts.compressionEnabled && socket && !socket.encrypted &&
		typeof socket.cork === 'function' && typeof socket.uncork === 'function'
		? Math.min(16384, socket.writableHighWaterMark, opts.maxBackpressure) : 0;
	let lastTextTurn = 0;
	let held = 0;
	let scheduled = false;
	function flush() {
		if (!held) return;
		held = 0;
		socket.uncork();
		if (rawWs.readyState === OPEN && rawWs.bufferedAmount > 0) drain.noteWritePressure();
	}
	function flushTurn() {
		scheduled = false;
		flush();
	}

	function submit(sender, frame, batch) {
		if (!batch || frame.length >= limit || (!held && socket.writableCorked !== 0)) {
			if (held) flush();
			sender.sendFrame([frame], onFlushed);
			return false;
		}
		if (!held) socket.cork();
		held += frame.length;
		try {
			sender.sendFrame([frame], onFlushed);
			if (held < limit && rawWs.bufferedAmount === held) {
				if (!scheduled) {
					scheduled = true;
					microtask(flushTurn);
				}
				return true;
			}
		} catch (error) {
			scheduled = false;
			flush();
			throw error;
		}
		flush();
		return false;
	}

	function write(message, isBinary, compress, publication) {
		if (rawWs.readyState !== OPEN) throwClosed();
		const sender = /** @type {any} */ (rawWs)._sender;
		const plain = !opts.compressionEnabled && rawWs.extensions === '' &&
			sender?._state === 0 && sender._firstFragment && socket?.writable &&
			typeof sender.sendFrame === 'function';
		// A direct text send and the first text publication of a turn have
		// nothing to wait for, and most turns carry only one. Keep their path
		// free of the batching bookkeeping.
		if (plain && !isBinary && held === 0 && (publication === null || lastTextTurn !== textTurn)) {
			const buffered = rawWs.bufferedAmount;
			if (buffered < opts.maxBackpressure) {
				if (publication !== null && buffered === 0 && limit !== 0) {
					lastTextTurn = textTurn;
					if (!turnScheduled) {
						turnScheduled = true;
						microtask(advanceTextTurn);
					}
				}
				let frame = publication === null ? null : publication.frame;
				if (!frame) {
					frame = encodeFrame(typeof message === 'string' ? message : socketPayload(message), false);
					if (publication !== null) publication.frame = frame;
				}
				sender.sendFrame([frame], onFlushed);
				if (rawWs.bufferedAmount === 0) return 1;
				drain.noteWritePressure();
				return 0;
			}
		}
		const batch = plain && limit && (publication ||
			(isBinary && isUint8Array(message) && message.byteLength < limit));
		if (held && (!batch || socket.writableCorked !== 1 || rawWs.bufferedAmount !== held)) flush();
		const bufferedBefore = held ? 0 : rawWs.bufferedAmount;
		if (bufferedBefore >= opts.maxBackpressure) {
			// Past the ceiling: the frame is shed, exactly as the native
			// tier sheds it. `closeOnBackpressureLimit` trades the shed for
			// a bounded-recovery close of the chronically slow consumer.
			const size = typeof message === 'string' ? Buffer.byteLength(message) : message.byteLength;
			opts.onDrop?.(size);
			if (opts.closeOnBackpressureLimit) {
				// Abrupt close, matching the native tier's forcible close of
				// a consumer pinned over the limit.
				rawWs.terminate();
			}
			return 2;
		}
		// ws 8 immediately submits a single complete frame. Leave fragment
		// state, compression and busy senders with ws.
		if (plain && (publication || (batch && bufferedBefore === 0))) {
			let frame = publication?.frame;
			if (!frame) {
				const bytes = typeof message === 'string' || isUint8Array(message) ? message : socketPayload(message);
				frame = encodeFrame(bytes, isBinary);
				if (publication) publication.frame = frame;
			}
			if (submit(sender, frame, batch && bufferedBefore === 0)) return 1;
		} else {
			const payload = typeof message === 'string' ? message : socketPayload(message);
			if (opts.compressionEnabled) {
				rawWs.send(payload, isBinary
					? (compress === true ? SEND_BINARY_COMPRESS : SEND_BINARY_NO_COMPRESS)
					: (compress === true ? SEND_TEXT_COMPRESS : SEND_TEXT_NO_COMPRESS), onFlushed);
			} else {
				rawWs.send(payload, isBinary ? SEND_BINARY : SEND_TEXT, onFlushed);
			}
		}
		if (rawWs.bufferedAmount > 0) {
			drain.noteWritePressure();
			return 0;
		}
		return 1;
	}

	const facade = {
		/**
		 * @param {string | ArrayBuffer | Uint8Array | Buffer} message
		 * @param {boolean} [isBinary]
		 * @param {boolean} [compress]
		 * @returns {number} 0 | 1 | 2
		 */
		send(message, isBinary = false, compress = false) {
			return write(message, isBinary, compress, null);
		},

		close() {
			flush();
			try { rawWs.terminate(); } catch { /* already gone */ }
		},

		/**
		 * The family's close rule, which the native tier installs on its own
		 * sockets: a code the wire cannot carry, a reason with no code and a
		 * reason that is not UTF-8 text are the caller's TypeError, thrown before
		 * anything is sent, and a reason past 123 bytes is cut at a character.
		 * The `ws` library refuses those shapes by throwing too, which the catch
		 * below would read as a closed socket and leave the connection open.
		 * @param {number} [code]
		 * @param {string | ArrayBuffer | ArrayBufferView} [reason]
		 */
		end(code, reason) {
			const sent = applicationCloseReason(code, reason);
			const wasOpen = rawWs.readyState === OPEN;
			if (wasOpen) opts.onEnd?.(code, sent);
			flush();
			try {
				if (code === undefined) rawWs.close();
				else if (sent === undefined) rawWs.close(code);
				else rawWs.close(code, typeof sent === 'string' ? sent : Buffer.from(sent.buffer, sent.byteOffset, sent.byteLength));
			} catch { /* already gone */ }
			if (wasOpen) opts.onEnded?.();
		},

		/** @param {string} topic */
		subscribe(topic) {
			if (rawWs.readyState !== OPEN) throwClosed();
			subscribeSocket(rawWs, topic);
			return true;
		},

		/** @param {string | ArrayBuffer | SharedArrayBuffer | ArrayBufferView} topic */
		unsubscribe(topic) {
			if (rawWs.readyState !== OPEN) throwClosed();
			return unsubscribeSocket(rawWs, socketTopic(topic));
		},

		/**
		 * Fan a frame out to the topic's subscribers, excluding this socket -
		 * the uWS socket-level publish contract. True when another live socket
		 * holds the topic, whether or not its send was shed behind backpressure.
		 * @param {string} topic
		 * @param {string | ArrayBuffer | Uint8Array} message
		 * @param {boolean} [isBinary]
		 * @param {boolean} [compress]
		 */
		publish(topic, message, isBinary = false, compress = false) {
			if (rawWs.readyState !== OPEN) throwClosed();
			const subscribers = subscribersOf(topic);
			if (!subscribers) return false;
			let reached = false;
			for (const peer of subscribers) {
				if (peer === rawWs || peer.readyState !== OPEN) continue;
				// Through the peer FACADE, never the raw socket: the ceiling,
				// the shed accounting and closeOnBackpressureLimit must apply
				// to socket-level publishes exactly as to platform sends.
				const peerFacade = opts.peerFacadeOf?.(peer);
				try {
					if (peerFacade) peerFacade.send(message, isBinary, compress);
					else {
						const payload = typeof message === 'string' ? message : socketPayload(message);
						peer.send(payload, isBinary ? SEND_BINARY : SEND_TEXT);
					}
					reached = true;
				} catch { /* peer closed mid-walk */ }
			}
			return reached;
		},

		/** @param {string | ArrayBuffer | SharedArrayBuffer | ArrayBufferView} topic */
		isSubscribed(topic) {
			return socketHolds(rawWs, socketTopic(topic));
		},

		getTopics() {
			return socketTopicList(rawWs);
		},

		getUserData() {
			// Survives the close, as the family's socket does: the userData
			// object outlives the transport handle, so a caller that reads it
			// after a close is not thrown at; the send is where a closed
			// socket refuses.
			return userData;
		},

		getBufferedAmount() {
			if (rawWs.readyState !== OPEN) throwClosed();
			if (held && rawWs.bufferedAmount === held && socket.writableCorked === 1) return 0;
			flush();
			return drain.amount();
		},

		getRemoteAddress() {
			// Raw address bytes: 4 for IPv4, 16 for IPv6, as the native tier
			// returns them.
			const ip = /** @type {any} */ (rawWs)._socket?.remoteAddress || '127.0.0.1';
			const v4 = ip.replace(/^::ffff:/, '');
			const parts = v4.split('.');
			if (parts.length === 4) return new Uint8Array(parts.map(Number)).buffer;
			const halves = v4.split('::');
			const left = halves[0] ? halves[0].split(':') : [];
			const right = halves.length > 1 && halves[1] ? halves[1].split(':') : [];
			const pad = Array(8 - left.length - right.length).fill('0');
			const groups = [...left, ...pad, ...right].map((g) => parseInt(g, 16));
			const buf = new Uint8Array(16);
			for (let i = 0; i < 8; i++) {
				buf[i * 2] = (groups[i] >> 8) & 0xff;
				buf[i * 2 + 1] = groups[i] & 0xff;
			}
			return buf.buffer;
		},

		getRemoteAddressAsText() {
			return new TextEncoder().encode(/** @type {any} */ (rawWs)._socket?.remoteAddress || '127.0.0.1').buffer;
		},

		getRemotePort() { return rawWs._socket?.remotePort ?? 0; },
		ping(message) {
			if (rawWs.readyState !== 1) throw new Error(CLOSED_MESSAGE);
			const payload = pingPayload(message);
			flush();
			if (rawWs.bufferedAmount >= opts.maxBackpressure) {
				opts.onDrop?.(Buffer.byteLength(payload));
				if (opts.closeOnBackpressureLimit) rawWs.terminate();
				return 2;
			}
			rawWs.ping(payload, false, onFlushed);
			if (rawWs.bufferedAmount === 0) return 1;
			drain.noteWritePressure();
			return 0;
		},
		sendFirstFragment(message, binary = false, compress = false) {
			return beginFragments(this, message, binary, compress, opts.maxBackpressure);
		},
		sendFragment,
		sendLastFragment,
		/**
		 * uWS batches syscalls under cork; node's socket layer batches on its
		 * own, so a synchronous passthrough is the conforming implementation.
		 * @param {() => void} fn
		 */
		cork(fn) { fn(); return this; },

		/** Drain-edge backstop for callback-less writes (ping/pong/close). */
		_checkDrain: onFlushed,

		/** The raw ws socket, for runtime-internal delivery walks. */
		_raw: rawWs
	};

	Object.defineProperty(facade, SHARED_WRITER, { value: { original: facade.send, write } });
	return facade;
}

export { CLOSED_MESSAGE };
