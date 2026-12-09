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

import { Sender } from 'ws';
import { microtask } from '../runtime.js';
import { subscribeSocket, unsubscribeSocket, socketHolds, socketTopicList, subscribersOf } from './topic-registry.js';
import { closeFrameReason } from '../utils/close-frame.js';
import { observeWsDrain } from './ws-drain-observer.js';

const OPEN = 1;

const CLOSED_MESSAGE = 'Invalid access of closed WebSocket';

const SEND_TEXT = Object.freeze({ binary: false });
const SEND_BINARY = Object.freeze({ binary: true });
const SEND_TEXT_COMPRESS = Object.freeze({ binary: false, compress: true });
const SEND_TEXT_NO_COMPRESS = Object.freeze({ binary: false, compress: false });
const SEND_BINARY_COMPRESS = Object.freeze({ binary: true, compress: true });
const SEND_BINARY_NO_COMPRESS = Object.freeze({ binary: true, compress: false });

// One complete, unmasked frame for a synchronous fan-out. The bytes are owned
// by this publication; a later publish can reuse or mutate its input buffer.
export class SharedPublication {
	/** @param {string | Uint8Array} message @param {boolean} binary */
	constructor(message, binary) {
		this.message = message;
		this.binary = binary;
		/** @type {Buffer | null} */
		this.bytes = null;
	}
	frame() {
		if (this.bytes === null) {
			const message = this.message;
			const payload = typeof message === 'string' ? message : Buffer.from(message.buffer, message.byteOffset, message.byteLength);
			this.bytes = Buffer.concat(Sender.frame(payload, { fin: true, mask: false, opcode: this.binary ? 2 : 1 }));
		}
		return this.bytes;
	}
}

// Applications can decorate facade.send. Keep its three public arguments
// intact and route decorated sends through their usual implementation.
const nativeFacadeSends = new WeakSet();
export function sendPublished(facade, message, binary, compress, publication) {
	const send = facade.send;
	return publication && nativeFacadeSends.has(send)
		? send.call(facade, message, binary, compress, publication)
		: send.call(facade, message, binary, compress);
}

/** @type {Set<import('node:net').Socket>} */
const corked = new Set();
let flushScheduled = false;

function flushSocket(socket) {
	if (corked.delete(socket)) socket.uncork();
}

function flushPublications() {
	flushScheduled = false;
	for (const socket of corked) flushSocket(socket);
}

function writePublication(socket, frame, ceiling, callback) {
	if (!corked.has(socket) && socket.writableLength === 0 && !socket.writableCorked && frame.length < Math.min(ceiling, socket.writableHighWaterMark)) {
		socket.cork();
		corked.add(socket);
		if (!flushScheduled) {
			flushScheduled = true;
			microtask(flushPublications);
		}
	}
	socket.write(frame, callback);
	if (socket.writableLength >= Math.min(ceiling, socket.writableHighWaterMark)) flushSocket(socket);
}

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

	const facade = {
		/**
		 * @param {string | ArrayBuffer | Uint8Array | Buffer} message
		 * @param {boolean} [isBinary]
		 * @param {boolean} [compress]
		 * @param {SharedPublication | null} [publication]
		 * @returns {number} 0 | 1 | 2
		 */
		send(message, isBinary = false, compress = false, publication = null) {
			if (rawWs.readyState !== OPEN) throwClosed();
			const rawSocket = rawWs._socket;
			let buffered = rawWs.bufferedAmount;
			if (buffered >= opts.maxBackpressure && corked.has(rawSocket)) {
				flushSocket(rawSocket);
				buffered = rawWs.bufferedAmount;
			}
			if (buffered >= opts.maxBackpressure) {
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
			// A negotiated extension, fragmented message or queued sender operation
			// must run through ws in its own order. Unknown sender shapes use ws too.
			if (publication instanceof SharedPublication && publication.message === message && publication.binary === isBinary &&
				!opts.compressionEnabled && rawWs._isServer && !rawWs.extensions && rawWs._sender?._firstFragment === true &&
				rawWs._sender._state === 0 && rawSocket?.writable) {
				writePublication(rawSocket, publication.frame(), opts.maxBackpressure, onFlushed);
			} else {
				const payload = typeof message === 'string' ? message : Buffer.from(/** @type {ArrayBuffer} */ (message));
				if (opts.compressionEnabled) {
					rawWs.send(payload, isBinary
						? (compress === true ? SEND_BINARY_COMPRESS : SEND_BINARY_NO_COMPRESS)
						: (compress === true ? SEND_TEXT_COMPRESS : SEND_TEXT_NO_COMPRESS), onFlushed);
				} else {
					rawWs.send(payload, isBinary ? SEND_BINARY : SEND_TEXT, onFlushed);
				}
				// A direct sender observes the ordinary backpressure result after
				// its write has reached the stream with any earlier publishes.
				if (corked.has(rawSocket)) flushSocket(rawSocket);
			}
			if (rawWs.bufferedAmount > 0) {
				drain.noteWritePressure();
				return 0;
			}
			return 1;
		},

		close() {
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
			const sent = closeFrameReason(code, reason);
			const wasOpen = rawWs.readyState === OPEN;
			if (wasOpen) opts.onEnd?.(code, sent);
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

		/** @param {string} topic */
		unsubscribe(topic) {
			if (rawWs.readyState !== OPEN) throwClosed();
			unsubscribeSocket(rawWs, topic);
			return true;
		},

		/**
		 * Fan a frame out to the topic's subscribers, excluding this socket -
		 * the uWS socket-level publish contract.
		 * @param {string} topic
		 * @param {string | ArrayBuffer | Uint8Array} message
		 * @param {boolean} [isBinary]
		 * @param {boolean} [compress]
		 */
		publish(topic, message, isBinary = false, compress = false) {
			if (rawWs.readyState !== OPEN) throwClosed();
			const subscribers = subscribersOf(topic);
			if (!subscribers) return false;
			let sent = false;
			for (const peer of subscribers) {
				if (peer === rawWs || peer.readyState !== OPEN) continue;
				// Through the peer FACADE, never the raw socket: the ceiling,
				// the shed accounting and closeOnBackpressureLimit must apply
				// to socket-level publishes exactly as to platform sends.
				const peerFacade = opts.peerFacadeOf?.(peer);
				try {
					if (peerFacade) {
						if (peerFacade.send(message, isBinary, compress) !== 2) sent = true;
					} else {
						const payload = typeof message === 'string' ? message : Buffer.from(/** @type {ArrayBuffer} */ (message));
						peer.send(payload, isBinary ? SEND_BINARY : SEND_TEXT);
						sent = true;
					}
				} catch { /* peer closed mid-walk */ }
			}
			return sent;
		},

		/** @param {string} topic */
		isSubscribed(topic) {
			return socketHolds(rawWs, topic);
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

		/** @param {() => void} fn */
		cork(fn) {
			const socket = rawWs._socket;
			if (!socket?.writable || typeof socket.cork !== 'function') { fn(); return; }
			socket.cork();
			try { fn(); } finally { socket.uncork(); }
		},

		/** Drain-edge backstop for callback-less writes (ping/pong/close). */
		_checkDrain: onFlushed,

		/** The raw ws socket, for runtime-internal delivery walks. */
		_raw: rawWs
	};

	nativeFacadeSends.add(facade.send);
	return facade;
}

export { CLOSED_MESSAGE };
