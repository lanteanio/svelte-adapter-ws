import zlib from 'node:zlib';
import { AsyncLocalStorage, AsyncResource } from 'node:async_hooks';
import { microtask, setImmediateTimer } from '../runtime.js';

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
// A deflater matches the negotiated window; an inflater reads every window.
const MAX_IDLE = 10;
const idle = [];
const context = new AsyncResource('WebSocketDeflatePool', { requireManualDestroy: true });

// ws uses the first extension's concurrency limit for every consumer in the
// process. Keep the adapter's own bound even when another client chose a larger one.
let active = 0;
const pending = [];

function startLimited(run) {
	active++;
	let released = false;
	const release = () => {
		if (released) return;
		released = true;
		active--;
		const next = pending.shift();
		if (next) startLimited(next);
	};
	try { run(release); } catch (error) { release(); throw error; }
}

function runLimited(run) {
	if (active === MAX_IDLE) pending.push(run);
	else startLimited(run);
}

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

// A trip through the zlib thread pool costs many times what deflating or
// inflating a short message does. Keep one reset deflater per window and one
// reset inflater per worker for the event loop; larger messages still run on
// the thread pool.
export const INLINE_DEFLATE_INPUT = 16 * 1024;
/** @type {Map<number, { stream: any, handle: any, close: () => void }>} */
const inlineDeflaters = new Map();

/** @param {number} bits */
function createInlineDeflater(bits) {
	const stream = /** @type {any} */ (zlib.createDeflateRaw({
		windowBits: bits,
		chunkSize: INLINE_DEFLATE_INPUT + 1024
	}));
	const handle = stream._handle;
	const close = handle.close;
	handle.close = ignore;
	return { stream, handle, close: () => close.call(handle) };
}

/**
 * Deflate a complete short message on the event loop, stripping RFC 7692's
 * four trailing sync-flush bytes. Returns null on any unexpected condition so
 * the caller falls back to ws's pooled async deflater.
 * @param {number} bits
 * @param {Buffer} input
 */
export function deflateInline(bits, input) {
	let entry = inlineDeflaters.get(bits);
	let output = null;
	try {
		if (!entry) {
			entry = context.runInAsyncScope(createInlineDeflater, undefined, bits);
			inlineDeflaters.set(bits, entry);
		}
		const raw = entry.stream._processChunk(input, zlib.constants.Z_SYNC_FLUSH);
		if (
			!entry.stream.destroyed &&
			!entry.stream.errored &&
			raw.length >= 4 &&
			raw[raw.length - 4] === 0 &&
			raw[raw.length - 3] === 0 &&
			raw[raw.length - 2] === 0xff &&
			raw[raw.length - 1] === 0xff
		) {
			output = Buffer.from(raw.subarray(0, raw.length - 4));
		}
	} catch { /* fall back to async path */ }
	if (entry) {
		const { stream, handle, close } = entry;
		stream._handle = handle;
		stream.removeAllListeners('error');
		if (stream.destroyed || stream.errored) {
			// A failed sync call already queued a nextTick 'error' emission.
			stream.on('error', ignore);
			close();
			inlineDeflaters.delete(bits);
		} else {
			stream.reset();
		}
	}
	return output;
}

// An immutable input buffer is private to one publication. A queued sender
// may reach it after another socket has already finished compressing it.
// Let ws own each socket's queue, ordering and backpressure throughout.
const sharedInputs = new WeakMap();

/**
 * @param {any} publication
 * @param {string} message
 * @param {number} bits
 * @param {Buffer | null} frame - the completed inline frame, if available
 */
export function sharedDeflateInput(publication, message, bits, frame) {
	let input = publication.input;
	if (!input) {
		publication.input = input = publication.buf ?? Buffer.from(message);
		sharedInputs.set(input, new Map());
	}
	if (frame) {
		const windows = sharedInputs.get(input);
		if (!windows.has(bits)) {
			// The sender needs the compressed body without the unmasked header.
			const offset = frame[1] < 126 ? 2 : frame[1] === 126 ? 4 : 10;
			windows.set(bits, Promise.resolve(frame.subarray(offset)));
		}
	}
	return input;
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
	const compressShared = (data, fin, done) => {
		if (fin && !extension._deflate) {
			const windows = Buffer.isBuffer(data) && sharedInputs.get(data);
			if (windows) {
				let result = windows.get(bits);
				if (!result) {
					result = new Promise((resolve, reject) => {
						runLimited((release) => {
							compress.call(extension, data, true, (error, bytes) => {
								release();
								if (error) reject(error);
								else resolve(bytes);
							});
						});
					});
					windows.set(bits, result);
				}
				result.then(bytes => done(null, bytes), error => {
					socket.terminate();
					done(error);
				});
				return;
			}
			const buf = Buffer.isBuffer(data)
				? data
				: typeof data === 'string'
					? Buffer.from(data)
					: ArrayBuffer.isView(data)
						? Buffer.from(data.buffer, data.byteOffset, data.byteLength)
						: null;
			if (buf !== null && buf.length <= INLINE_DEFLATE_INPUT) {
				const out = deflateInline(bits, buf);
				if (out !== null) {
					deliverInline(done, out);
					return;
				}
			}
		}
		const deliver = AsyncLocalStorage.snapshot();
		runLimited((release) => {
			compress.call(extension, data, fin, (error, bytes) => {
				release();
				deliver(done, error, bytes);
			});
		});
	};
	extension.compress = compressShared;

	// Borrow inside the ws 8 concurrency limiter so a waiting send never
	// holds a compressor. Return it before the limiter admits the next send.
	const compressBorrowed = (data, fin, done) => {
		if (!fin || extension._deflate) {
			return _compress.call(extension, data, fin, fin ? releaseStream(extension, '_deflate', done) : done);
		}
		const slot = borrowDeflater(bits);
		const { stream, chunks } = slot;
		const finish = (error) => {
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
		slot.finish = finish;
		stream.write(data, slot.finish);
	};
	extension._compress = compressBorrowed;
}

// A trip through the zlib thread pool costs many times what inflating a short
// message does, so each worker keeps one reset inflater for the event loop.
// A message whose output passes this limit is inflated on the thread pool.
const INLINE_OUTPUT = 64 * 1024;
// A few received bytes can inflate to a thousand times as many. After this much
// output the next message waits for the event loop to serve other sockets.
const YIELD_OUTPUT = 1024 * 1024;
const TRAILER = Buffer.from([0x00, 0x00, 0xff, 0xff]);
const INLINE_INPUT = Buffer.allocUnsafe(INLINE_OUTPUT + 4);
const EMPTY = Buffer.alloc(0);
const ignore = () => {};

/** @type {{ stream: any, handle: any, close: () => void } | null} */
let inline = null;
let inlineOutput = 0;

function createInlineInflater() {
	const stream = /** @type {any} */ (zlib.createInflateRaw({ chunkSize: INLINE_OUTPUT, maxOutputLength: INLINE_OUTPUT }));
	const handle = stream._handle;
	const close = handle.close;
	// Node closes the handle at the end of every synchronous call.
	handle.close = ignore;
	return { stream, handle, close: () => close.call(handle) };
}

/**
 * Inflate a complete message on the event loop. Returns null for one that is
 * too long or not a plain sync-flushed stream; the caller then uses ws's own
 * path, which also produces the error and close code of an invalid message.
 * @param {Buffer} input
 */
function inflateInline(input) {
	let output = null;
	try {
		inline ??= context.runInAsyncScope(createInlineInflater);
		// _processChunk is the synchronous call npm's own zlib wrapper uses.
		const bytes = inline.stream._processChunk(input, zlib.constants.Z_SYNC_FLUSH);
		// The stream reuses its output buffer for the next message.
		if (!inline.stream.destroyed && !inline.stream.errored && inline.stream.bytesWritten === input.length) {
			output = Buffer.from(bytes);
		}
	} catch { /* reported by the caller's other path */ }
	if (inline !== null) {
		const { stream, handle, close } = inline;
		stream._handle = handle;
		stream.removeAllListeners('error');
		if (stream.destroyed || stream.errored) {
			// A failed sync call already queued a nextTick 'error' emission.
			stream.on('error', ignore);
			close();
			inline = null;
		} else {
			stream.reset();
		}
	}
	return output;
}

/**
 * Deliver after the current call returns, as an asynchronous inflater does:
 * ws's receiver must leave its parsing loop before the next frame.
 * @param {(error: Error | null, data: Buffer) => void} done
 * @param {Buffer} bytes
 */
function deliverInline(done, bytes) {
	inlineOutput += bytes.length;
	if (inlineOutput < YIELD_OUTPUT) {
		microtask(() => done(null, bytes));
		return;
	}
	inlineOutput = 0;
	setImmediateTimer(done, null, bytes);
}

// ws keeps the inflater's owner and callback on the zlib stream. Give each
// pooled stream its own owner so neither can retain a previous connection.
/** @type {any[]} */
const idleInflaters = [];

function createInflater() {
	const owner = {
		_isServer: true,
		_options: {},
		_maxPayload: 0,
		params: { client_no_context_takeover: true },
		/** @type {any} */
		_inflate: null,
		/** @type {any} */
		done: null,
		/** @param {Error | null} error @param {Buffer} [bytes] */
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

/** @param {any} extension */
function shareInflaters(extension) {
	const { decompress, _decompress, cleanup } = extension;
	// Only compressed bytes wait for the rest of a fragmented message. ws counts
	// them against the payload limit, and a stalled sender holds no inflater.
	/** @type {Buffer[]} */
	let fragments = [];
	let length = 0;
	// Compressed length from which this sender's messages inflate too far to be
	// worth an inline attempt.
	let inlineInput = INLINE_OUTPUT;

	if (typeof cleanup === 'function') {
		const forget = () => {
			fragments = [];
			length = 0;
			return cleanup.call(extension);
		};
		extension.cleanup = forget;
	}

	const decompressShared = (data, fin, done) => {
		if (fragments.length === 0 && fin) {
			const size = data.length;
			if (size < inlineInput && size <= INLINE_OUTPUT) {
				if (size > 0) data.copy(INLINE_INPUT, 0);
				TRAILER.copy(INLINE_INPUT, size);
				const bytes = inflateInline(INLINE_INPUT.subarray(0, size + 4));
				if (bytes !== null && (extension._maxPayload < 1 || bytes.length <= extension._maxPayload)) {
					deliverInline(done, bytes);
					return;
				}
				inlineInput = size;
			}
			const deliver = AsyncLocalStorage.snapshot();
			runLimited((release) => {
				decompress.call(extension, data, true, (error, bytes) => {
					if (!error && bytes.length <= INLINE_OUTPUT) inlineInput = Math.max(inlineInput, size + 1);
					release();
					deliver(done, error, bytes);
				});
			});
			return;
		}
		if (data.length > 0) {
			fragments.push(data);
			length += data.length;
		}
		if (!fin) {
			microtask(() => done(null, EMPTY));
			return;
		}
		const parts = fragments;
		const size = length;
		fragments = [];
		length = 0;
		if (size < inlineInput && size <= INLINE_OUTPUT) {
			let off = 0;
			for (const p of parts) { p.copy(INLINE_INPUT, off); off += p.length; }
			TRAILER.copy(INLINE_INPUT, off);
			const bytes = inflateInline(INLINE_INPUT.subarray(0, off + 4));
			if (bytes !== null && (extension._maxPayload < 1 || bytes.length <= extension._maxPayload)) {
				deliverInline(done, bytes);
				return;
			}
			inlineInput = size;
		}
		const deliver = AsyncLocalStorage.snapshot();
		runLimited((release) => {
			decompress.call(extension, parts.length === 1 ? parts[0] : Buffer.concat(parts), true, (error, bytes) => {
				if (!error && bytes.length <= INLINE_OUTPUT) inlineInput = Math.max(inlineInput, size + 1);
				release();
				deliver(done, error, bytes);
			});
		});
	};
	extension.decompress = decompressShared;

	// Borrow inside the ws limiter so a waiting message holds no inflater.
	const decompressBorrowed = (data, fin, done) => {
		const owner = idleInflaters.pop() ?? createInflater();
		owner._maxPayload = extension._maxPayload;
		owner.done = done;
		context.runInAsyncScope(_decompress, owner, data, fin, owner.complete);
	};
	extension._decompress = decompressBorrowed;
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
			const compressOnce = (data, fin, done) => compress.call(extension, data, fin,
				fin ? releaseStream(extension, '_deflate', done) : done);
			extension.compress = compressOnce;
		}
	}
	if (extension.params.client_no_context_takeover) {
		if (typeof extension._decompress === 'function' && extension._isServer && !extension._options?.zlibInflateOptions) {
			shareInflaters(extension);
		} else {
			const decompressOnce = (data, fin, done) => decompress.call(extension, data, fin,
				fin ? releaseStream(extension, '_inflate', done) : done);
			extension.decompress = decompressOnce;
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
