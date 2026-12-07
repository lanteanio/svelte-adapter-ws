// Consume connection metadata at HTTP request boundaries. HTTP framing stays
// with node's parser, including chunked bodies and WebSocket upgrade tails.
import { Server as HttpServer } from 'node:http';
import { clearTimer, setTimer } from '../runtime.js';
import { createRequestHeadExecutor, plainHeadCount } from './request-head.js';
import { HEADER_TOO_LARGE } from './http-helpers.js';
import { beginHttpRead, endHttpRead, endParserRefusal, clearHttpRead, holdNativeReads } from './read-turn.js';

const SIGNATURE = Buffer.from([13, 10, 13, 10, 0, 13, 10, 81, 85, 73, 84, 10]);
const PREFIX = SIGNATURE.subarray(0, 4);
const MAX_PAYLOAD = 36;
const MAX_HEADER_BYTES = 4096;
const PREAMBLE_TIMEOUT_MS = 10_000;
/** @type {WeakMap<import('node:net').Socket, string>} */
const addresses = new WeakMap();

/** @param {import('node:net').Socket} socket */
export function proxiedAddress(socket) {
	return addresses.get(socket) || '';
}

/** @param {Buffer} frame */
function sourceAddress(frame) {
	const family = frame[13];
	if (family === 0) return '';
	// The address storage is zero-filled when the declared payload is shorter.
	const bytes = Buffer.alloc(16);
	frame.copy(bytes, 0, 16, Math.min(frame.length, 32));
	if ((family >> 4) === 1) return `${bytes[0]}.${bytes[1]}.${bytes[2]}.${bytes[3]}`;
	const hex = bytes.toString('hex');
	return hex.match(/.{4}/g).join(':');
}

/**
 * Install after the server's HTTP connection listeners. TLS metadata is read
 * from the decrypted stream, before the first HTTP byte, just like plain TCP.
 * @param {import('node:http').Server | import('node:https').Server} server
 */
export function installProxyProtocol(server) {
	server.on(server instanceof HttpServer ? 'connection' : 'secureConnection', installProxyProtocolSocket);
	server.on(Symbol.for('svelte-adapter-ws.httpParserReady'), installProxyProtocolSocket);
}

/** @param {import('node:net').Socket} socket */
export function installProxyProtocolSocket(socket) {
	const parser = socket.parser;
	if (!parser) return;
	const heads = createRequestHeadExecutor(parser, socket);
	if (!heads) { holdNativeReads(socket); return; }
	let boundary = true;
	/** @type {Buffer | null} */
	let pending = null;
	let filled = 0;
	let target = 16;
	let timer = null;
	let refusedBytes = 0;

	const originalExecute = Object.getOwnPropertyDescriptor(parser, 'execute');
	const clearPending = () => {
		if (timer !== null) clearTimer(timer);
		timer = null;
		pending = null;
		filled = 0;
		target = 16;
	};
	const restore = () => {
		if (socket.destroyed) clearHttpRead(socket);
		socket[DATA_HANDLER] = null;
		heads.restore();
		clearPending();
		socket.removeListener('close', restore);
		if (parser.socket && parser.socket !== socket) return;

		if (originalExecute) Object.defineProperty(parser, 'execute', originalExecute);
		else delete parser.execute;
	};
	parser.execute = function (data) {
		const atBoundary = pending === null && boundary && refusedBytes === 0;
		const plainReady = atBoundary && heads.plainReady;
		if (plainReady) {
			const plain = plainHeadCount(data);
			if (plain === 1) {
				const fast = heads.runPlain(data);
				if (this.incoming?.upgrade) restore();
				return fast;
			}
			if (plain > 1) {
				beginHttpRead(socket);
				let parserFailed = false;
				try {
					const fast = heads.runPlain(data);
					parserFailed = typeof fast !== 'number' && fast?.code !== 'HPE_CLOSED_CONNECTION';
					if (this.incoming?.upgrade) restore();
					return fast;
				} finally {
					if (!parserFailed) endHttpRead(socket);
				}
			}
		}
		heads.beginRead();
		const headBoundary = heads.boundary;
		const plain = atBoundary && headBoundary && !plainReady ? plainHeadCount(data) : 0;
		let held = !headBoundary || plain > 1;
		if (!held && plain === 0) {
			const firstHead = data.indexOf(PREFIX);
			held = firstHead >= 0 && firstHead + 4 < data.length;
		}
		if (held) beginHttpRead(socket);
		let parserFailed = false;
		try {
			// A complete bodyless ASCII batch cannot carry connection metadata.
			// Let the head reader consume it together instead of splitting every
			// HTTP terminator while searching for a PROXY prefix.
			if (atBoundary) {
				const fast = heads.tryFast(data, plain);
				if (fast !== null) {
					parserFailed = typeof fast !== 'number' && fast?.code !== 'HPE_CLOSED_CONNECTION';
					boundary = heads.boundary;
					if (this.incoming?.upgrade) restore();
					return fast;
				}
			}
			let offset = 0;
			const refuse = (bytes) => {
				refusedBytes += bytes;
				if (refusedBytes >= MAX_HEADER_BYTES) {
					clearPending();
					endParserRefusal(socket, HEADER_TOO_LARGE);
				}
				return data.length;
			};
			if (refusedBytes > 0) return refuse(data.length);
			while (offset < data.length) {
				if (pending !== null) {
					const take = Math.min(target - filled, data.length - offset);
					data.copy(pending, filled, offset, offset + take);
					filled += take;
					offset += take;
					if (!pending.subarray(0, Math.min(filled, 12)).equals(SIGNATURE.subarray(0, Math.min(filled, 12)))) {
						return refuse(filled + data.length - offset);
					}
					if (filled < target) continue;
					if (target === 16) {
						const length = pending.readUInt16BE(14);
						if ((pending[12] >> 4) !== 2 || length > MAX_PAYLOAD) {
							return refuse(filled + data.length - offset);
						}
						target += length;
						if (filled < target) continue;
					}
					if (!addresses.has(socket)) addresses.set(socket, sourceAddress(pending.subarray(0, target)));
					clearPending();
					// Only one frame may precede each request. Later requests may
					// carry another frame, but cannot replace the first claim.
					boundary = false;
					continue;
				}

				// The head reader owns this entire suffix until the fixed body or
				// chunk ends. Only a read crossing that boundary needs a search.
				let next = heads.ownsBodyBytes(data.length - offset) ? data.length : data.indexOf(PREFIX, offset);
				if (next < 0) {
					// A signature may straddle reads. Split off a matching tail,
					// then ask the HTTP parser whether it starts a new request.
					next = data.length;
					for (let n = Math.min(3, data.length - offset); n > 0; n--) {
						if (data[data.length - 1] === PREFIX[n - 1] && data.subarray(data.length - n).equals(PREFIX.subarray(0, n))) {
							next -= n;
							break;
						}
					}
				}
				if (next === offset && boundary) {
					pending = Buffer.alloc(16 + MAX_PAYLOAD);
					timer = setTimer(() => { clearPending(); socket.destroy(); }, PREAMBLE_TIMEOUT_MS);
					timer?.unref?.();
					continue;
				}
				// A signature in a body belongs to HTTP, not to the connection.
				const end = next === offset || boundary
					? Math.min(data.length, next + PREFIX.length)
					: next;
				const length = end - offset;
				boundary = false;
				const result = heads.execute(offset === 0 && end === data.length ? data : data.subarray(offset, end), data.length - end);
				boundary = heads.boundary;
				if (typeof result !== 'number') {
					parserFailed = result?.code !== 'HPE_CLOSED_CONNECTION';
					if (typeof result?.bytesParsed === 'number') result.bytesParsed += offset;
					return result;
				}
				offset += result;
				if (this.incoming?.upgrade) { restore(); return offset; }
				if (result < length) return offset;
			}
			return offset;
		} finally {
			if (held && !parserFailed) endHttpRead(socket);
			heads.endRead(parserFailed);
		}
	};
	readThroughExecute(socket);
	socket.once('close', restore);
}

// On POSIX, libuv calls the read allocator synchronously right before read(2)
// and delivers the callback on the same stack turn, so one shared buffer never
// overlaps across sockets. Each read is copied out before dispatch so no later
// read can overwrite bytes still in use. Windows reuses one buffer per socket.
// The next native read starts only after the current callback returns its next
// buffer, and the callback copies the bytes before dispatch. Later reads cannot
// mutate retained chunks, and separate sockets never share native storage.
const WINDOWS = process.platform === 'win32';
const READ_BUFFER = WINDOWS ? null : allocateReadBuffer();
const DATA_HANDLER = Symbol('svelte-adapter-ws.dataHandler');
/** @type {WeakMap<import('node:net').Socket, () => Buffer>} */
const readGenerators = new WeakMap();
/** @type {[symbol, symbol, symbol | undefined] | undefined} */
let readSlots;

function allocateReadBuffer() {
	return Buffer.allocUnsafeSlow(64 * 1024);
}

/**
 * @this {any}
 * @param {number} length
 * @param {Buffer} buffer
 */
function readIntoHandler(length, buffer) {
	const chunk = Buffer.allocUnsafe(length);
	if (length <= 128) {
		for (let i = 0; i < length; i++) chunk[i] = buffer[i];
	} else {
		buffer.copy(chunk, 0, 0, length);
	}
	const onData = this[DATA_HANDLER];
	const state = this._readableState;
	if (
		onData !== null &&
		onData !== undefined &&
		this._events?.data === onData &&
		state !== undefined &&
		state.length === 0 &&
		state.flowing === true &&
		state.constructed === true &&
		!state.ended &&
		!state.destroyed &&
		!state.errored &&
		!state.decoder &&
		!state.encoding &&
		!state.objectMode &&
		!state.sync &&
		!state.readableListening &&
		state.pipes?.length === 0
	) {
		state.reading = false;
		state.dataEmitted = true;
		onData(chunk);
		return !state.ended && (state.length < state.highWaterMark || state.length === 0);
	}
	return this.push(chunk);
}

/**
 * Node's Socket.prototype.pause stops the native handle immediately when
 * kBuffer is set, without clearing _readableState.reading, and even when a
 * 'readable' consumer is active. Clear reading before super.pause() so any
 * 'pause' listener attaching 'readable' restarts reads, and kick read(0) back
 * on when a 'readable' consumer was already listening below highWaterMark.
 * @this {any}
 */
function pauseWithBuffer() {
	const state = this._readableState;
	if (state && !this.connecting && this._handle?.reading) state.reading = false;
	const result = Object.getPrototypeOf(this).pause.call(this);
	if (state && this._handle && !this._handle.reading) {
		state.reading = false;
		if (
			state.readableListening &&
			!this.destroyed &&
			!state.ended &&
			(state.length < state.highWaterMark || state.length === 0)
		) {
			this.read(0);
		}
	}
	return result;
}

/**
 * Adding a reader switches node from its native consumed path to the JS
 * execute path, so no read can bypass the preamble filter. Where the socket
 * supports node's user-buffer reads, each read goes straight to node's HTTP
 * data handler while that handler is the sole reader and the readable
 * stream is in its ordinary flowing state, updating reading and dataEmitted so
 * a later pause() followed by on('readable') restarts reads cleanly. Any other
 * state - paused, upgraded (restore clears DATA_HANDLER), unshifted bytes,
 * decoder, or another listener - takes the ordinary readable path.
 * @param {any} socket
 */
function readThroughExecute(socket) {
	const noop = () => {};
	socket.on('data', noop);
	socket.removeListener('data', noop);
	const onData = socket._events?.data;
	if (typeof onData !== 'function') return;
	if (readSlots === undefined) {
		const own = Object.getOwnPropertySymbols(socket);
		const buffer = own.filter(symbol => symbol.description === 'kBuffer');
		const callback = own.filter(symbol => symbol.description === 'kBufferCb');
		const generator = own.filter(symbol => symbol.description === 'kBufferGen');
		// A node without exactly these slots keeps the ordinary readable path.
		if (buffer.length !== 1 || callback.length !== 1 || (WINDOWS && generator.length !== 1)) return;
		readSlots = [buffer[0], callback[0], generator[0]];
	}
	const [bufferSlot, callbackSlot, generatorSlot] = readSlots;
	const installed = socket[callbackSlot] === readIntoHandler && (WINDOWS
		? socket[generatorSlot] === readGenerators.get(socket)
		: socket[bufferSlot] === READ_BUFFER);
	if (installed) {
		socket[DATA_HANDLER] = onData;
		return;
	}
	const handle = socket._handle;
	if (
		socket[bufferSlot] !== null ||
		socket[callbackSlot] !== null ||
		(WINDOWS && socket[generatorSlot] !== null) ||
		Object.hasOwn(socket, 'pause') ||
		typeof handle?.useUserBuffer !== 'function'
	) return;
	const initial = WINDOWS ? allocateReadBuffer() : READ_BUFFER;
	const generator = WINDOWS ? () => initial : null;
	const previousHandler = socket[DATA_HANDLER];
	socket[DATA_HANDLER] = onData;
	socket[bufferSlot] = initial;
	socket[callbackSlot] = readIntoHandler;
	if (WINDOWS) {
		socket[generatorSlot] = generator;
		readGenerators.set(socket, generator);
	}
	socket.pause = pauseWithBuffer;
	try {
		handle.useUserBuffer(initial);
	} catch {
		socket[DATA_HANDLER] = previousHandler;
		socket[bufferSlot] = null;
		socket[callbackSlot] = null;
		if (WINDOWS) {
			socket[generatorSlot] = null;
			readGenerators.delete(socket);
		}
		delete socket.pause;
	}
}
