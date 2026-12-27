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
import { subscribeSocket, unsubscribeSocket, markSocketClosing, hasSubscribed, socketHolds, socketTopicList, subscribersOf } from './topic-registry.js';
import { applicationCloseReason } from '../utils/close-frame.js';
import { observeWsDrain } from './ws-drain-observer.js';
import { endBehindCloseFrame } from './ws-close.js';
import { deflateInline, INLINE_DEFLATE_INPUT, sharedDeflateInput } from './ws-deflate.js';
import { isUint8Array } from 'node:util/types';
import { shouldCompressFrame } from '../utils/ws-compress.js';
import { microtask } from '../runtime.js';
import { topicsAfterClose } from '../utils/socket-receiver.js';
import { leftDirectly } from '../utils/ws-symbols.js';

const OPEN = 1;
const NOOP = () => {};

// Pay for one turn boundary across all subscribers. A lone text frame
// goes straight to the socket, while a second one can start a burst.
let textTurn = 1;
let turnScheduled = false;
function advanceTextTurn() {
	if (bursts > 0) return;
	textTurn++;
	turnScheduled = false;
}

// Reads whose frames are handled one after the other, each behind the microtasks of
// the one before it. What they send is one turn, as when they are handled at once.
// All of it runs before the event loop goes on, so nothing waits longer for it.
let bursts = 0;
export function beginBurst() { bursts++; }
export function endBurst() {
	if (--bursts > 0) return;
	if (turnScheduled) advanceTextTurn();
	if (flushScheduled) drainFlushQueue();
}

// One shared microtask flush queue across all corked sockets avoids allocating
// a per-socket flush closure on every connection.
/** @type {WsFacade[]} */
let flushQueue = [];
let flushScheduled = false;
function drainFlushQueue() {
	if (bursts > 0) return;
	flushScheduled = false;
	const batch = flushQueue;
	flushQueue = [];
	let firstError = null;
	for (let i = 0; i < batch.length; i++) {
		const facade = batch[i];
		facade._queued = false;
		try {
			facade._flush();
		} catch (error) {
			if (firstError === null) firstError = error;
		}
	}
	if (firstError !== null) throw firstError;
}

/**
 * Frame one final, unmasked server message. The header and payload go to
 * Node in one write and can share a vector write with adjacent frames.
 * @param {string | Uint8Array} payload
 * @param {boolean} binary
 * @param {boolean} [rsv1]
 */
function encodeFrame(payload, binary, rsv1 = false) {
	const size = typeof payload === 'string' ? Buffer.byteLength(payload) : payload.byteLength;
	const prefix = size < 126 ? 2 : size <= 65535 ? 4 : 10;
	const frame = Buffer.allocUnsafe(prefix + size);
	frame[0] = (binary ? 0x82 : 0x81) | (rsv1 ? 0x40 : 0);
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
 * Build or retrieve a shared pre-framed RFC 7692 message for one fan-out
 * publication under `server_no_context_takeover`. Below `ext._threshold`
 * returns the shared uncompressed frame (matching ws's own threshold rule);
 * between threshold and `INLINE_DEFLATE_INPUT` deflates once per negotiated
 * `server_max_window_bits` and caches the framed RSV1 buffer on `publication`.
 * Returns null when the caller should fall back to `rawWs.send`.
 * @param {any} publication
 * @param {string | ArrayBuffer | Uint8Array | Buffer} message
 * @param {boolean} isBinary
 * @param {any} ext
 * @returns {Buffer | null}
 */
function sharedDeflateFrame(publication, message, isBinary, ext) {
	const threshold = ext._threshold ?? 1024;
	let size = publication.size;
	if (size === undefined) {
		size = typeof message === 'string'
			? Buffer.byteLength(message)
			: isUint8Array(message)
				? message.byteLength
				: socketPayload(message).byteLength;
		publication.size = size;
	}
	if (size < threshold) {
		let frame = publication.frame;
		if (!frame) {
			const bytes = typeof message === 'string' || isUint8Array(message) ? message : socketPayload(message);
			frame = encodeFrame(bytes, isBinary, false);
			publication.frame = frame;
		}
		return frame;
	}
	if (size > INLINE_DEFLATE_INPUT) return null;
	const bits = ext.params.server_max_window_bits ?? 15;
	if (publication.cBits === bits) return publication.cFrame;
	if (publication.cMap !== undefined) {
		const cached = publication.cMap.get(bits);
		if (cached !== undefined) return cached;
	}
	let buf = publication.buf;
	if (buf === undefined) {
		if (typeof message === 'string') {
			buf = Buffer.from(message);
		} else {
			const raw = isUint8Array(message) ? message : socketPayload(message);
			buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength);
		}
		publication.buf = buf;
	}
	const deflated = deflateInline(bits, buf);
	if (deflated === null) return null;
	const cFrame = encodeFrame(deflated, isBinary, true);
	if (publication.cBits === undefined) {
		publication.cBits = bits;
		publication.cFrame = cFrame;
	} else {
		let map = publication.cMap;
		if (map === undefined) {
			map = new Map();
			map.set(publication.cBits, publication.cFrame);
			publication.cMap = map;
		}
		map.set(bits, cFrame);
	}
	return cFrame;
}

const CLOSED_MESSAGE = 'Invalid access of closed WebSocket';

const SEND_TEXT = Object.freeze({ binary: false });
const SEND_BINARY = Object.freeze({ binary: true });
const SEND_TEXT_COMPRESS = Object.freeze({ binary: false, compress: true });
const SEND_TEXT_NO_COMPRESS = Object.freeze({ binary: false, compress: false });
const SEND_BINARY_COMPRESS = Object.freeze({ binary: true, compress: true });
const SEND_BINARY_NO_COMPRESS = Object.freeze({ binary: true, compress: false });

function sendOptions(binary, compressionEnabled, compress) {
	if (!compressionEnabled) return binary ? SEND_BINARY : SEND_TEXT;
	if (binary) return compress === true ? SEND_BINARY_COMPRESS : SEND_BINARY_NO_COMPRESS;
	return compress === true ? SEND_TEXT_COMPRESS : SEND_TEXT_NO_COMPRESS;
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
 *   onEnded?: (code?: number) => void,
 *   peerFacadeOf?: (peer: any) => any
 * }} FacadeOptions
 */

class WsFacade {
	/**
	 * @param {import('ws').WebSocket} rawWs
	 * @param {object} userData
	 * @param {FacadeOptions} opts
	 */
	constructor(rawWs, userData, opts) {
		const drain = observeWsDrain(rawWs, opts.onDrain ?? NOOP, this);
		rawWs.once?.('close', drain.cancel);
		const socket = /** @type {any} */ (rawWs)._socket ?? null;
		// Only start a cork on an empty transport. Never discount bytes queued
		// by another writer, and submit pending frames before a control frame,
		// a close or a send through a different path. TLSSocket implements
		// Writable cork/uncork natively so encrypted connections coalesce too.
		const limit = socket !== null &&
			typeof socket.cork === 'function' && typeof socket.uncork === 'function'
			? (Math.min(16384, socket.writableHighWaterMark, opts.maxBackpressure) || 0)
			: 0;

		this._raw = rawWs;
		this._userData = userData;
		this._opts = opts;
		this._socket = socket;
		this._drain = drain;
		this._checkDrain = drain.check;
		this._limit = limit;
		this._lastTextTurn = 0;
		this._held = 0;
		this._queued = false;
		/** Set when the close hook has returned: the native tier's handle is gone then. */
		this._left = false;
	}

	_flush() {
		if (!this._held) return;
		this._held = 0;
		this._socket.uncork();
		if (this._raw.readyState === OPEN && this._raw.bufferedAmount > 0) this._drain.noteWritePressure();
	}

	_submit(sender, frame, batch) {
		const socket = this._socket;
		if (!batch || frame.length >= this._limit || (!this._held && socket.writableCorked !== 0)) {
			if (this._held) this._flush();
			sender.sendFrame([frame], this._checkDrain);
			return false;
		}
		if (!this._held) socket.cork();
		this._held += frame.length;
		try {
			sender.sendFrame([frame], this._checkDrain);
			if (this._held < this._limit && this._raw.bufferedAmount === this._held) {
				if (!this._queued) {
					this._queued = true;
					flushQueue.push(this);
					if (!flushScheduled) {
						flushScheduled = true;
						microtask(drainFlushQueue);
					}
				}
				return true;
			}
		} catch (error) {
			this._flush();
			throw error;
		}
		this._flush();
		return false;
	}

	_write(message, isBinary, compress, publication) {
		const rawWs = this._raw;
		if (rawWs.readyState !== OPEN) throwClosed();
		const opts = this._opts;
		const socket = this._socket;
		const sender = /** @type {any} */ (rawWs)._sender;
		const senderReady = sender?._state === 0 && sender._firstFragment &&
			(!sender._queue || sender._queue.length === 0) &&
			socket?.writable && typeof sender.sendFrame === 'function';
		if (opts.compressionEnabled && compress === true) {
			compress = publication === null ? shouldCompressFrame(true, message, isBinary)
				: (publication.compressible ??= shouldCompressFrame(true, message, isBinary));
		}
		// Plain messages can bypass an idle deflater. A queued send or an
		// unfinished fragment must stay with ws to preserve frame ordering.
		const plain = senderReady && (opts.compressionEnabled
			? rawWs.extensions === '' || (!compress && rawWs.extensions === 'permessage-deflate')
			: rawWs.extensions === '');
		// Write the first text frame immediately. A second starts a burst.
		if (plain && !isBinary && this._held === 0 && this._lastTextTurn !== textTurn) {
			const buffered = rawWs.bufferedAmount;
			if (buffered < opts.maxBackpressure) {
				if (buffered === 0 && this._limit !== 0) {
					this._lastTextTurn = textTurn;
					if (!turnScheduled) {
						turnScheduled = true;
						microtask(advanceTextTurn);
					}
				}
				let frame = publication === null ? null : publication.frame;
				if (!frame) {
					frame = encodeFrame(typeof message === 'string' ? message : socketPayload(message), false, false);
					if (publication !== null) publication.frame = frame;
				}
				sender.sendFrame([frame], this._checkDrain);
				if (rawWs.bufferedAmount === 0) return 1;
				this._drain.noteWritePressure();
				return 0;
			}
		}
		const ext = !plain && opts.compressionEnabled && publication !== null && compress === true
			? /** @type {any} */ (rawWs)._extensions?.['permessage-deflate']
			: null;
		const sharedDeflate = ext != null && ext._isServer === true &&
			ext.params?.server_no_context_takeover === true &&
			!ext._deflate && !ext._options?.zlibDeflateOptions;
		const batch = this._limit !== 0 && (
			(plain && (publication !== null || !isBinary || (isUint8Array(message) && message.byteLength < this._limit))) ||
			(sharedDeflate && senderReady)
		);
		if (this._held && (!batch || socket.writableCorked !== 1 || rawWs.bufferedAmount !== this._held)) this._flush();
		const bufferedBefore = this._held ? 0 : rawWs.bufferedAmount;
		if (bufferedBefore >= opts.maxBackpressure) {
			// Past the ceiling: the frame is shed, exactly as the native
			// tier sheds it. `closeOnBackpressureLimit` trades the shed for
			// a bounded-recovery close of the chronically slow consumer.
			const size = typeof message === 'string' ? Buffer.byteLength(message) : message.byteLength;
			opts.onDrop?.(size);
			if (opts.closeOnBackpressureLimit) {
				// Abrupt close, matching the native tier's forcible close of
				// a consumer pinned over the limit.
				markSocketClosing(rawWs);
				rawWs.terminate();
			} else if (opts.onDrain) {
				// Automatic pongs can fill the queue without a write callback.
				this._drain.amount();
			}
			return 2;
		}
		// ws 8 immediately submits a single complete frame. Leave fragment
		// state, per-socket context takeover and busy senders with ws.
		if (plain && (publication !== null || (batch && bufferedBefore === 0))) {
			let frame = publication?.frame;
			if (!frame) {
				const bytes = typeof message === 'string' || isUint8Array(message) ? message : socketPayload(message);
				frame = encodeFrame(bytes, isBinary, false);
				if (publication !== null) publication.frame = frame;
			}
			if (this._submit(sender, frame, batch && bufferedBefore === 0)) return 1;
		} else {
			const frame = sharedDeflate && sender?._firstFragment
				? sharedDeflateFrame(publication, message, isBinary, ext)
				: null;
			if (frame !== null && senderReady) {
				if (this._submit(sender, frame, batch && bufferedBefore === 0)) return 1;
			} else {
				if (this._held) this._flush();
				const payload = sharedDeflate && sender?._firstFragment && typeof ext._compress === 'function' &&
					!isBinary && typeof message === 'string' &&
					(frame === null || (frame[0] & 0x40) !== 0)
					? sharedDeflateInput(publication, message, ext.params.server_max_window_bits ?? 15, frame)
					: typeof message === 'string' ? message : socketPayload(message);
				rawWs.send(payload, sendOptions(isBinary, opts.compressionEnabled, compress), this._checkDrain);
			}
		}
		if (rawWs.bufferedAmount > 0) {
			this._drain.noteWritePressure();
			return 0;
		}
		return 1;
	}

	/**
	 * @param {string | ArrayBuffer | Uint8Array | Buffer} message
	 * @param {boolean} [isBinary]
	 * @param {boolean} [compress]
	 * @returns {number} 0 | 1 | 2
	 */
	send(message, isBinary = false, compress = false) {
		return this._write(message, isBinary, compress, null);
	}

	close() {
		const wasOpen = this._raw.readyState === OPEN;
		this._flush();
		markSocketClosing(this._raw);
		try { this._raw.terminate(); } catch { /* already gone */ }
		// The close hook runs before this returns, as after end().
		if (wasOpen) this._opts.onEnded?.(1006);
	}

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
		const rawWs = this._raw;
		const opts = this._opts;
		const sent = applicationCloseReason(code, reason);
		const wasOpen = rawWs.readyState === OPEN;
		if (wasOpen) {
			opts.onEnd?.(code, sent);
			markSocketClosing(rawWs);
		}
		this._flush();
		try {
			if (code === undefined) rawWs.close();
			else if (sent === undefined) rawWs.close(code);
			else rawWs.close(code, typeof sent === 'string' ? sent : Buffer.from(sent.buffer, sent.byteOffset, sent.byteLength));
			endBehindCloseFrame(rawWs);
		} catch { /* already gone */ }
		if (wasOpen) opts.onEnded?.();
	}

	/** @param {string} topic */
	subscribe(topic) {
		if (this._raw.readyState !== OPEN) throwClosed();
		subscribeSocket(this._raw, topic);
		return true;
	}

	/** @param {string | ArrayBuffer | SharedArrayBuffer | ArrayBufferView} topic */
	unsubscribe(topic) {
		if (this._raw.readyState !== OPEN) throwClosed();
		const name = socketTopic(topic);
		const left = unsubscribeSocket(this._raw, name);
		// Withdraw what the adapter still holds for the topic, however the socket had joined it.
		if (left) leftDirectly(this, this._userData, name);
		return left;
	}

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
		const rawWs = this._raw;
		if (rawWs.readyState !== OPEN) throwClosed();
		// As on the native tier, where a socket becomes a publisher with its
		// first subscription.
		if (!hasSubscribed(rawWs)) return false;
		const subscribers = subscribersOf(topic);
		if (!subscribers) return false;
		const peerFacadeOf = this._opts.peerFacadeOf;
		let reached = false;
		for (const peer of subscribers) {
			if (peer === rawWs || peer.readyState !== OPEN) continue;
			// Through the peer FACADE, never the raw socket: the ceiling,
			// the shed accounting and closeOnBackpressureLimit must apply
			// to socket-level publishes exactly as to platform sends.
			const peerFacade = peerFacadeOf?.(peer);
			try {
				if (peerFacade) peerFacade.send(message, isBinary, compress);
				else {
					const payload = typeof message === 'string' ? message : socketPayload(message);
					const enabled = this._opts.compressionEnabled;
					peer.send(payload, sendOptions(isBinary, enabled, shouldCompressFrame(enabled && compress === true, payload, isBinary)));
				}
				reached = true;
			} catch { /* peer closed mid-walk */ }
		}
		return reached;
	}

	/** @param {string | ArrayBuffer | SharedArrayBuffer | ArrayBufferView} topic */
	isSubscribed(topic) {
		if (this._raw.readyState !== OPEN) throw topicsAfterClose('isSubscribed');
		return socketHolds(this._raw, socketTopic(topic));
	}

	getTopics() {
		if (this._raw.readyState !== OPEN) throw topicsAfterClose('getTopics');
		return socketTopicList(this._raw);
	}

	getUserData() {
		// Survives the close, as the family's socket does: the userData
		// object outlives the transport handle, so a caller that reads it
		// after a close is not thrown at; the send is where a closed
		// socket refuses.
		return this._userData;
	}

	getBufferedAmount() {
		const rawWs = this._raw;
		if (rawWs.readyState !== OPEN) throwClosed();
		if (this._held && rawWs.bufferedAmount === this._held && this._socket.writableCorked === 1) return 0;
		this._flush();
		return this._drain.amount();
	}

	getRemoteAddress() {
		if (this._left) throwClosed();
		// Raw address bytes: 4 for IPv4, 16 for IPv6, as the native tier
		// returns them.
		const ip = this._socket?.remoteAddress || '127.0.0.1';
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
	}

	getRemoteAddressAsText() {
		if (this._left) throwClosed();
		return new TextEncoder().encode(this._socket?.remoteAddress || '127.0.0.1').buffer;
	}

	getRemotePort() { return this._socket?.remotePort ?? 0; }

	ping(message) {
		const rawWs = this._raw;
		if (rawWs.readyState !== 1) throw new Error(CLOSED_MESSAGE);
		const payload = pingPayload(message);
		this._flush();
		const opts = this._opts;
		if (rawWs.bufferedAmount >= opts.maxBackpressure) {
			opts.onDrop?.(Buffer.byteLength(payload));
			if (opts.closeOnBackpressureLimit) {
				markSocketClosing(rawWs);
				rawWs.terminate();
			}
			return 2;
		}
		rawWs.ping(payload, false, this._checkDrain);
		if (rawWs.bufferedAmount === 0) return 1;
		this._drain.noteWritePressure();
		return 0;
	}

	sendFirstFragment(message, binary = false, compress = false) {
		this._flush();
		return beginFragments(this, message, binary, compress, this._opts.maxBackpressure);
	}

	/**
	 * uWS batches syscalls under cork; node's socket layer batches on its
	 * own, so a synchronous passthrough is the conforming implementation.
	 * @param {() => void} fn
	 */
	cork(fn) {
		if (this._left) throwClosed();
		fn();
		return this;
	}
}

WsFacade.prototype.sendFragment = sendFragment;
WsFacade.prototype.sendLastFragment = sendLastFragment;

/**
 * A publication is private to one synchronous fan-out of identical bytes.
 * @param {any} facade
 * @param {string | Uint8Array} message
 * @param {boolean} binary
 * @param {boolean} compress
 * @param {{ frame: Buffer | null } | null} publication
 */
export function publishShared(facade, message, binary, compress, publication) {
	if (publication !== null && facade instanceof WsFacade && facade.send === WsFacade.prototype.send) {
		return facade._write(message, binary, compress, publication);
	}
	return facade.send(message, binary, compress);
}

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
	return new WsFacade(rawWs, userData, opts);
}

export { CLOSED_MESSAGE, WsFacade };
