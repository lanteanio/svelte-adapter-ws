import zlib from 'node:zlib';
import { AsyncResource } from 'node:async_hooks';

// ws rejects an entire upgrade when one extension parameter is unsupported.
// Negotiate the first permessage-deflate offer. Unknown parameters and invalid
// windows do not affect the shared compressor. Preserve a legal server bound
// even when a client sends an unrelated parameter alongside it.
/** @param {import('node:http').IncomingHttpHeaders} headers */
export function normalizeDeflateOffer(headers) {
	const key = 'sec-websocket-extensions';
	const value = headers[key];
	if (typeof value !== 'string') return;
	for (const extension of value.split(',')) {
		const [name, ...params] = extension.split(';');
		if (name.trim() !== 'permessage-deflate') continue;
		let server = '';
		let client = '';
		for (const param of params) {
			const match = /^(server|client)_max_window_bits\s*=\s*(?:"(8|9|1[0-5])"|(8|9|1[0-5]))$/.exec(param.trim());
			if (!match) continue;
			const bits = match[2] ?? match[3];
			if (match[1] === 'server' && !server) server = '; server_max_window_bits=' + bits;
			if (match[1] === 'client' && !client) client = '; client_max_window_bits=' + bits;
		}
		headers[key] = 'permessage-deflate' + server + client;
		return;
	}
	delete headers[key];
}

// Retain at most one concurrency window of reset streams per direction.
// Match the negotiated window and, for inflaters, the payload limit.
const MAX_IDLE = 10;
const idle = [];
const context = new AsyncResource('WebSocketDeflatePool', { requireManualDestroy: true });

/**
 * @param {number} bits
 */
function createDeflater(bits) {
	// Complete messages need only one trip through the zlib worker pool.
	// Keep the fragment path in ws, which manages its own stream until FIN.
	const stream = zlib.createDeflateRaw({ windowBits: bits, flush: zlib.constants.Z_SYNC_FLUSH });
	const slot = { stream, bits, chunks: [], finish: null };
	stream.on('data', (chunk) => slot.chunks.push(chunk));
	stream.on('error', (error) => slot.finish?.(error));
	return slot;
}

/**
 * @param {number} bits
 */
function borrowDeflater(bits) {
	for (let i = idle.length - 1; i >= 0; i--) {
		const slot = idle[i];
		if (slot.bits !== bits) continue;
		idle[i] = idle[idle.length - 1];
		idle.pop();
		return slot;
	}
	return context.runInAsyncScope(createDeflater, undefined, bits);
}

/**
 * @param {any} extension
 * @param {import('ws').WebSocket} socket
 */
function shareDeflaters(extension, socket) {
	const { compress, _compress } = extension;
	const bits = extension.params.server_max_window_bits ?? 15;

	// zlib runs callbacks in its creation context. Create shared streams
	// outside the request and deliver each result in the caller's context.
	extension.compress = (data, fin, done) => {
		const call = new AsyncResource('WebSocketDeflate', { requireManualDestroy: true });
		compress.call(extension, data, fin, (error, bytes) => {
			try { call.runInAsyncScope(done, undefined, error, bytes); }
			finally { call.emitDestroy(); }
		});
	};

	// Borrow inside the ws 8 concurrency limiter so a waiting send never
	// holds a compressor. Return it before the limiter admits the next send.
	extension._compress = (data, fin, done) => {
		if (!fin || extension._deflate) {
			return _compress.call(extension, data, fin, fin ? releaseStream(extension, '_deflate', done) : done);
		}
		const slot = borrowDeflater(bits);
		const { stream, chunks } = slot;
		slot.finish = (error) => {
			if (!slot.finish) return;
			slot.finish = null;
			if (error) {
				stream.close();
				socket.terminate();
				done(error);
				return;
			}
			const body = chunks.length === 1 ? chunks[0] : Buffer.concat(chunks);
			chunks.length = 0;
			stream.reset();
			if (idle.length === MAX_IDLE) idle.shift().stream.close();
			idle.push(slot);
			// RFC 7692 omits the four trailing sync flush bytes.
			done(null, body.subarray(0, body.length - 4));
		};
		stream.write(data, slot.finish);
	};
}

// ws keeps the inflater's owner and callback on the zlib stream. Give each
// pooled stream its own owner so neither can retain a previous connection.
const idleInflaters = [];

/** @param {number} bits @param {number} maxPayload */
function createInflater(bits, maxPayload) {
	const owner = {
		_isServer: true,
		_options: {},
		_maxPayload: maxPayload,
		params: { client_max_window_bits: bits, client_no_context_takeover: true },
		_inflate: null,
		done: null,
		complete(error, bytes) {
			const done = owner.done;
			owner.done = null;
			// ws resets a successful stream at FIN and discards a failed
			// or ended stream. Never put a failed stream back in circulation.
			if (!error && owner._inflate) {
				if (idleInflaters.length === MAX_IDLE) idleInflaters.shift()._inflate.close();
				idleInflaters.push(owner);
			}
			done(error, bytes);
		}
	};
	return owner;
}

/** @param {number} bits @param {number} maxPayload */
function borrowInflater(bits, maxPayload) {
	for (let i = idleInflaters.length - 1; i >= 0; i--) {
		const owner = idleInflaters[i];
		if (owner.params.client_max_window_bits !== bits || owner._maxPayload !== maxPayload) continue;
		idleInflaters[i] = idleInflaters[idleInflaters.length - 1];
		idleInflaters.pop();
		return owner;
	}
	return createInflater(bits, maxPayload);
}

/** @param {any} extension */
function shareInflaters(extension) {
	const { decompress, _decompress } = extension;
	const bits = extension.params.client_max_window_bits ?? 15;
	extension.decompress = (data, fin, done) => {
		const call = new AsyncResource('WebSocketInflate', { requireManualDestroy: true });
		decompress.call(extension, data, fin, (error, bytes) => {
			try { call.runInAsyncScope(done, undefined, error, bytes); }
			finally { call.emitDestroy(); }
		});
	};

	// Borrow inside the ws limiter. Fragmented messages stay on the
	// connection so ws cleanup can close an unfinished stream at disconnect.
	extension._decompress = (data, fin, done) => {
		if (!fin || extension._inflate) {
			return _decompress.call(extension, data, fin, fin ? releaseStream(extension, '_inflate', done) : done);
		}
		const owner = borrowInflater(bits, extension._maxPayload);
		owner.done = done;
		context.runInAsyncScope(_decompress, owner, data, true, owner.complete);
	};
}

/**
 * Leave intermediate fragments, failure and shutdown cleanup with ws.
 * @param {import('ws').WebSocket} socket
 */
export function releaseIdleCompression(socket) {
	const extension = /** @type {any} */ (socket)._extensions?.['permessage-deflate'];
	if (!extension) return;
	const { compress, decompress } = extension;
	if (extension.params.server_no_context_takeover) {
		if (typeof extension._compress === 'function' && extension._isServer && !extension._options?.zlibDeflateOptions) {
			shareDeflaters(extension, socket);
		} else {
			extension.compress = (data, fin, done) => compress.call(extension, data, fin,
				fin ? releaseStream(extension, '_deflate', done) : done);
		}
	}
	if (extension.params.client_no_context_takeover) {
		if (typeof extension._decompress === 'function' && extension._isServer && !extension._options?.zlibInflateOptions) {
			shareInflaters(extension);
		} else {
			extension.decompress = (data, fin, done) => decompress.call(extension, data, fin,
				fin ? releaseStream(extension, '_inflate', done) : done);
		}
	}
}

/**
 * @param {any} extension
 * @param {'_deflate'|'_inflate'} key
 * @param {(error: Error | null, data?: Buffer) => void} done
 */
function releaseStream(extension, key, done) {
	/** @param {Error | null} error @param {Buffer} [data] */
	return (error, data) => {
		const stream = extension[key];
		if (!error && stream) {
			extension[key] = null;
			stream.close();
		}
		done(error, data);
	};
}
