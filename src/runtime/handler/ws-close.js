import { clearTimeout, setTimeout } from 'node:timers';

export const DEFAULT_CLOSE_DRAIN_TIMEOUT_MS = 5000;

/**
 * Match the lead parser's close-hook metadata for peer codes it rejects.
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
				super.close(code, reason);
				const socket = /** @type {any} */ (this);
				if (!wasOpen || socket._closeTimeout !== undefined || !socket._closeTimer) return;
				clearTimeout(socket._closeTimer); // determinism-allow: actual TCP transport
				// ws clears this handle with the native timer API on TCP close.
				socket._closeTimer = setTimeout(() => this.terminate(), timeoutMs); // determinism-allow: actual TCP transport
				socket._closeTimer.unref();
			}
		}
	};
}
