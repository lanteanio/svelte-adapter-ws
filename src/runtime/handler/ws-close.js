import { clearTimeout, setTimeout } from 'node:timers';
import { markSocketClosing } from './topic-registry.js';

export const DEFAULT_CLOSE_DRAIN_TIMEOUT_MS = 5000;

const PEER_CLOSE = Symbol('peer-close');
const MESSAGE_RUNS = Symbol('message-runs');

/**
 * Report a peer's close frame in the turn it arrives, as the native tier does.
 * The `close` event of `ws` waits for the TCP connection to end, and by then
 * the peer has already seen its own socket close.
 * @param {import('ws').WebSocket} socket A socket from closeDrainOptions.
 * @param {(code: number, reason: Buffer) => void} listener
 */
export function onPeerClose(socket, listener) {
	/** @type {any} */ (socket)[PEER_CLOSE] = listener;
}

/**
 * A message goes on in its microtasks. A close frame read together with it
 * waits until releasePeerClose, so what the message starts still finds the
 * connection open.
 * @param {import('ws').WebSocket} socket
 */
export function holdPeerClose(socket) {
	/** @type {any} */ (socket)[MESSAGE_RUNS] ??= true;
}

/**
 * Give up a hold that no close frame has met. False when one waits.
 * @param {import('ws').WebSocket} socket
 */
export function dropPeerCloseHold(socket) {
	const held = /** @type {any} */ (socket);
	if (typeof held[MESSAGE_RUNS] === 'function') return false;
	held[MESSAGE_RUNS] = undefined;
	return true;
}

/** @param {import('ws').WebSocket} socket */
export function releasePeerClose(socket) {
	const held = /** @type {any} */ (socket);
	const close = held[MESSAGE_RUNS];
	held[MESSAGE_RUNS] = undefined;
	if (typeof close === 'function') close();
}

/**
 * End the TCP connection right behind the close frame, as the native tier
 * does. `ws` alone waits for the peer's answer, which a client that has gone
 * silent never sends. A frame still being compressed goes out first, so then
 * the wait stays.
 * @param {import('ws').WebSocket} socket
 */
export function endBehindCloseFrame(socket) {
	const { _sender: sender, _socket: tcp } = /** @type {any} */ (socket);
	if (socket.readyState === 2 && tcp && sender?._state === 0 && !sender._queue?.length) tcp.end();
}

/**
 * Match the svelte-adapter-uws parser's close-hook metadata for peer codes it rejects.
 * The transport has already handled the wire handshake.
 * @param {number} code
 * @param {Buffer} reason
 */
export function normalizePeerClose(code, reason) {
	if (code >= 1012 && code <= 3999) return { code: 1006, reason: Buffer.from('Received invalid close payload') };
	return { code, reason };
}

/**
 * Allow queued writes and the close handshake to finish within one deadline.
 * The ws versions that support closeTimeout already own the timer. On the
 * supported older versions, replace the legacy 30 s timer in the same slot
 * ws clears when its transport closes.
 * @param {typeof import('ws').WebSocket} WebSocket
 * @param {number} timeoutMs
 */
export function closeDrainOptions(WebSocket, timeoutMs) {
	return {
		closeTimeout: timeoutMs,
		WebSocket: class extends WebSocket {
			close(code, reason) {
				const wasOpen = this.readyState === WebSocket.OPEN;
				if (wasOpen && /** @type {any} */ (this)[MESSAGE_RUNS] && /** @type {any} */ (this)._closeFrameReceived) {
					const closeLater = () => this.close(code, reason);
					/** @type {any} */ (this)[MESSAGE_RUNS] = closeLater;
					return;
				}
				super.close(code, reason);
				const socket = /** @type {any} */ (this);
				if (!wasOpen) return;
				markSocketClosing(this);
				if (socket._closeTimeout === undefined && socket._closeTimer) {
					clearTimeout(socket._closeTimer); // determinism-allow: actual TCP transport
					// ws clears this handle with the native timer API on TCP close.
					socket._closeTimer = setTimeout(() => this.terminate(), timeoutMs); // determinism-allow: actual TCP transport
					socket._closeTimer.unref();
				}
				// ws answers a peer's close frame through this method.
				if (socket._closeFrameReceived) socket[PEER_CLOSE]?.(socket._closeCode, socket._closeMessage);
			}

			terminate() {
				markSocketClosing(this);
				super.terminate();
			}
		}
	};
}
