// Connection metadata, when enabled, precedes the first HTTP byte on TCP
// and on decrypted TLS streams. A resumed HTTP parser only sees HTTP.
import { Server as HttpServer } from 'node:http';
import { clearTimer, setTimer } from '../runtime.js';
import { createRequestHeadExecutor, plainHeadCount } from './request-head.js';
import { beginHttpRead, endHttpRead, clearHttpRead, holdNativeReads } from './read-turn.js';

const SIGNATURE = Buffer.from([13, 10, 13, 10, 0, 13, 10, 81, 85, 73, 84, 10]);
const HEAD_END = Buffer.from('\r\n\r\n');
const MAX_PAYLOAD = 2048;
const PREAMBLE_TIMEOUT_MS = 10_000;
/** @type {WeakMap<import('node:net').Socket, string>} */
const addresses = new WeakMap();

/** @param {import('node:net').Socket} socket */
export function proxiedAddress(socket) {
	return addresses.get(socket) || '';
}

// Supported TCP address blocks include both endpoints and their ports.
// For valid non-TCP transports, consume the declared block and keep the peer.
const ADDRESS_LENGTH = new Map([[0x00, 0], [0x11, 12], [0x12, 12], [0x21, 36], [0x22, 36], [0x31, 216], [0x32, 216]]);

/** @param {Buffer} header */
export function validProxyAddressBlock(header) {
	const length = header.readUInt16BE(14);
	if (length > MAX_PAYLOAD) return false;
	if (header[12] === 0x20) return true; // LOCAL ignores the family and address.
	const min = ADDRESS_LENGTH.get(header[13]);
	return header[12] === 0x21 && min !== undefined && length >= min;
}

/**
 * @param {import('node:http').Server | import('node:https').Server} server
 * @param {boolean} [proxyProtocol]
 * @param {boolean} [websocket]
 */
export function installHttpReads(server, proxyProtocol = false, websocket = false) {
	const event = server instanceof HttpServer ? 'connection' : 'secureConnection';
	server.on(event, function installHttpSocket(socket) {
		if (!socket.destroyed) prepareHttpSocket(socket, proxyProtocol, websocket && !WINDOWS);
	});
	server.on(Symbol.for('svelte-adapter-ws.httpParserReady'), prepareHttpSocket);
}

/** @param {import('node:net').Socket} socket @param {boolean} [proxyProtocol] @param {boolean} [deferBuffer] */
function prepareHttpSocket(socket, proxyProtocol = false, deferBuffer = false) {
	const parser = socket.parser;
	const heads = parser && createRequestHeadExecutor(parser, socket);
	if (!heads) {
		if (proxyProtocol) socket.destroy();
		else holdNativeReads(socket);
		return;
	}
	const originalExecute = Object.getOwnPropertyDescriptor(parser, 'execute');
	let timer = null;
	const stopTimer = () => {
		if (timer !== null) clearTimer(timer);
		timer = null;
	};
	const restore = () => {
		if (socket.destroyed) clearHttpRead(socket);
		socket[DATA_HANDLER] = null;
		socket[HEAD_READER] = null;
		heads.restore();
		stopTimer();
		socket.removeListener('close', restore);
		if (parser.socket && parser.socket !== socket) return;
		if (originalExecute) Object.defineProperty(parser, 'execute', originalExecute);
		else delete parser.execute;
	};
	const runHttp = (data) => {
		if (heads.consumePlain(data)) return heads.runPlain(data);
		return parseHttpRead(data);
	};
	const parseHttpRead = data => {
		// Nothing can follow body bytes in their own read, so no later refusal
		// has answers to replace and these reads need no hold.
		if (heads.ownsBodyBytes(data.length)) {
			const result = heads.inPlainBody() ? heads.runBody(data) : heads.execute(data);
			if (parser.incoming?.upgrade) restore();
			return result;
		}
		const started = heads.runBodyStart(data);
		if (started !== undefined) return started;
		const plain = heads.boundary ? plainHeadCount(data) : 0;
		if (plain === 1 && heads.plainReady) return heads.runPlain(data);
		let held = !heads.boundary || plain > 1;
		if (!held && plain === 0) {
			const end = data.indexOf(HEAD_END);
			held = end >= 0 && end + HEAD_END.length < data.length;
		}
		if (held) beginHttpRead(socket);
		let parserFailed = false;
		try {
			const result = plain && heads.plainReady ? heads.runPlain(data) : heads.execute(data);
			parserFailed = typeof result !== 'number' && result?.code !== 'HPE_CLOSED_CONNECTION';
			if (parser.incoming?.upgrade) restore();
			return result;
		} finally {
			if (held && !parserFailed) endHttpRead(socket);
		}
	};
	// Node cannot remove a native user buffer once installed. On POSIX a
	// WebSocket handshake can use Node's ordinary reads for its entire life
	// if the first request upgrades. Wait through partial heads and metadata,
	// then switch ordinary HTTP keep-alive connections to direct reads once.
	const executeHttp = !deferBuffer ? runHttp : (data) => {
		const result = runHttp(data);
		if (parser.execute === executeHttp && socket.parser === parser && parser.incoming &&
			!parser.incoming.upgrade && !socket.destroyed) {
			parser.execute = runHttp;
			installReadBuffer(socket);
		}
		return result;
	};
	const readHttp = () => {
		parser.execute = executeHttp;
		socket[HEAD_READER] = heads;
	};
	if (!proxyProtocol) readHttp();
	else {
		let frame = Buffer.allocUnsafe(16);
		let filled = 0;
		// Arm the preamble deadline as soon as the socket opens so a silent
		// 0-byte connection cannot hold the parser open indefinitely.
		timer = setTimer(() => socket.destroy(), PREAMBLE_TIMEOUT_MS);
		timer?.unref?.();
		const readPreamble = (data) => {
			let offset = 0;
			while (filled < SIGNATURE.length && offset < data.length) {
				if (data[offset] !== SIGNATURE[filled]) {
					// Before the NUL these bytes can be ordinary HTTP blank lines.
					if (filled > 4) { socket.destroy(); return data.length; }
					readHttp();
					stopTimer();
					const before = filled - offset;
					const result = executeHttp(before ? Buffer.concat([SIGNATURE.subarray(0, before), data]) : data);
					return typeof result === 'number' ? Math.max(0, result - before) : result;
				}
				frame[filled++] = data[offset++];
			}
			while (offset < data.length) {
				const take = Math.min(frame.length - filled, data.length - offset);
				data.copy(frame, filled, offset, offset + take);
				filled += take;
				offset += take;
				if (filled < frame.length) break;
				if (frame.length === 16) {
					if (!validProxyAddressBlock(frame)) { socket.destroy(); return data.length; }
					const length = frame.readUInt16BE(14);
					if (length) {
						const full = Buffer.allocUnsafe(16 + length);
						frame.copy(full);
						frame = full;
						continue;
					}
				}
				if (frame[12] === 0x21) {
					if (frame[13] === 0x11) addresses.set(socket, frame.subarray(16, 20).join('.'));
					else if (frame[13] === 0x21) addresses.set(socket, frame.toString('hex', 16, 32).match(/.{4}/g).join(':'));
				}
				readHttp();
				stopTimer();
				if (offset === data.length) return offset;
				const result = executeHttp(data.subarray(offset));
				if (typeof result === 'number') return offset + result;
				if (typeof result?.bytesParsed === 'number') result.bytesParsed += offset;
				return result;
			}
			return data.length;
		};
		parser.execute = readPreamble;
	}
	readThroughExecute(socket, deferBuffer);
	socket.once('close', restore);
}

// On POSIX, libuv calls the read allocator synchronously right before read(2)
// and delivers the callback on the same stack turn, so one shared buffer never
// overlaps across sockets. Windows reuses one buffer per socket: the next
// native read starts only after the current callback returns its next buffer.
// What node or a handler may keep of a read is copied out before dispatch, so
// later reads cannot mutate it; see takeRead for the body bytes parsed in place.
//
// TLS decrypts into its buffer, at most one record at a time, and an empty
// write on any TLS socket can do so while a handler runs. Those sockets share a
// buffer of their own, from which a handler never runs ahead of bytes still to
// be parsed.
const WINDOWS = process.platform === 'win32';
// POSIX shares one process-wide buffer across sockets, so 256 KiB cuts
// multi-chunk upload transitions without multiplying per-connection memory.
// Windows allocates per socket and stays at 68 KiB (head plus a 64 KiB body).
const READ_BYTES = WINDOWS ? 68 * 1024 : 256 * 1024;
const READ_BUFFER = WINDOWS ? null : Buffer.allocUnsafeSlow(READ_BYTES);
const TLS_READ_BUFFER = WINDOWS ? null : Buffer.allocUnsafeSlow(16 * 1024);
const DATA_HANDLER = Symbol('svelte-adapter-ws.dataHandler');
const HEAD_READER = Symbol('svelte-adapter-ws.headReader');
/** @type {WeakMap<import('node:net').Socket, () => Buffer>} */
const readGenerators = new WeakMap();
/** @type {[symbol, symbol, symbol | undefined] | undefined} */
let readSlots;

/**
 * @this {any}
 * @param {number} length
 * @param {Buffer} buffer
 */
function readIntoHandler(length, buffer) {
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
		const reader = this[HEAD_READER];
		const exclusive = this.encrypted !== true;
		const chunk = reader?.takeRead(buffer, length, exclusive, !WINDOWS && exclusive) ?? ownedRead(length, buffer);
		if (reader?.hasTail) {
			try { onData(chunk); } finally { reader.clearTail(); }
		} else {
			onData(chunk);
		}
		return !state.ended && (state.length === 0 || state.length < state.highWaterMark);
	}
	return this.push(ownedRead(length, buffer));
}

/**
 * @param {number} length
 * @param {Buffer} buffer
 */
function ownedRead(length, buffer) {
	const chunk = Buffer.allocUnsafe(length);
	if (length <= 128) {
		for (let i = 0; i < length; i++) chunk[i] = buffer[i];
	} else {
		buffer.copy(chunk, 0, 0, length);
	}
	return chunk;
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
 * @param {boolean} deferBuffer
 */
function readThroughExecute(socket, deferBuffer) {
	const noop = () => {};
	socket.on('data', noop);
	socket.removeListener('data', noop);
	if (!deferBuffer) installReadBuffer(socket);
}

/** @param {any} socket */
function installReadBuffer(socket) {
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
	const shared = socket.encrypted ? TLS_READ_BUFFER : READ_BUFFER;
	const installed = socket[callbackSlot] === readIntoHandler && (WINDOWS
		? socket[generatorSlot] === readGenerators.get(socket)
		: socket[bufferSlot] === shared);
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
	const initial = shared ?? Buffer.allocUnsafeSlow(READ_BYTES);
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
