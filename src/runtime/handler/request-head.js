import { METHODS, maxHeaderSize as DEFAULT_MAX_HEADER_SIZE } from 'node:http';
import { isAscii } from 'node:buffer';
import { endParserRefusal } from './read-turn.js';
import { decodeRequestHeaders } from './header-values.js';
import { executeAfterDeclines, executePlainHttp, HEADER_TOO_LARGE, PARSER_400_RAW } from './http-helpers.js';
import { setTimer, clearTimer } from '../runtime.js';

const METHODS_SET = new Set(METHODS.filter(method => method !== 'CONNECT'));
const VERSION = Buffer.from(' HTTP/1.1\r\n');
/** The longest read whose heads are checked for the short path to node. */
const PLAIN_LIMIT = 4096;
const NO_BYTES = Buffer.alloc(0);
const WAIT = 0;
const TOKEN = new Uint8Array(256);
// Plain field values allow horizontal tab, space and visible ASCII.
const FIELD_VALUE = new Uint8Array(256);
FIELD_VALUE.fill(1, 32, 127);
FIELD_VALUE[9] = 1;
for (const byte of Buffer.from("!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz", 'latin1')) TOKEN[byte] = 1;
const PLAIN_METHODS = ['HEAD', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS', 'TRACE'].map(name => Buffer.from(name + ' /'));
const KEEP_ALIVE = Buffer.from('keep-alive');
const CONTENT_LENGTH = Buffer.from('content-length');
const TRANSFER_ENCODING = Buffer.from('transfer-encoding');
const UPGRADE = Buffer.from('upgrade');
const CONNECTION = Buffer.from('connection');
const PROXY_CONNECTION = Buffer.from('proxy-connection');

/**
 * @param {Buffer} data
 * @param {number} at
 * @param {number} length
 * @param {Buffer} expected
 */
function startsWith(data, at, length, expected) {
	if (at + expected.length > length) return false;
	for (let i = 0; i < expected.length; i++) if (data[at + i] !== expected[i]) return false;
	return true;
}

/**
 * Field names and the keep-alive token compare without case. A token byte
 * that folds onto a lower-case letter is a letter, and `-` folds onto itself.
 * @param {Buffer} data
 * @param {number} at
 * @param {number} end
 * @param {Buffer} lower
 */
function namedAs(data, at, end, lower) {
	if (end - at !== lower.length) return false;
	for (let i = 0; i < lower.length; i++) if ((data[at + i] | 32) !== lower[i]) return false;
	return true;
}

/** Content-Length of the head scanHead accepted last, -1 without the field. */
let declared = -1;

/**
 * Where the request head at `start` ends, if node may parse it exactly as
 * received: a common method, a visible-ASCII target, HTTP/1.1, token field
 * names and visible-ASCII values, no transfer coding or upgrade field, and no
 * Connection value other than keep-alive. A Content-Length is taken only with
 * `body`, once and in plain digits. Any other head, and one that does not end
 * before `length`, answers 0.
 * @param {Buffer} data
 * @param {number} start
 * @param {number} length
 * @param {boolean} body
 * @returns {number}
 */
function scanHead(data, start, length, body) {
	let at = start;
	declared = -1;
	if (at + 5 <= length && data[at] === 71 && data[at + 1] === 69 && data[at + 2] === 84 && data[at + 3] === 32 && data[at + 4] === 47) {
		at += 5;
	} else {
		let method = null;
		for (let i = 0; i < PLAIN_METHODS.length; i++) {
			const candidate = PLAIN_METHODS[i];
			if (data[at] === candidate[0] && startsWith(data, at, length, candidate)) { method = candidate; break; }
		}
		if (method === null) return 0;
		at += method.length;
	}
	while (at < length && data[at] > 32 && data[at] < 127) at++;
	if (
		at + 11 > length ||
		data[at] !== 32 || data[at + 1] !== 72 || data[at + 2] !== 84 || data[at + 3] !== 84 ||
		data[at + 4] !== 80 || data[at + 5] !== 47 || data[at + 6] !== 49 || data[at + 7] !== 46 ||
		data[at + 8] !== 49 || data[at + 9] !== 13 || data[at + 10] !== 10
	) return 0;
	at += 11;
	for (;;) {
		if (at >= length) return 0;
		if (data[at] === 13) return at + 1 < length && data[at + 1] === 10 ? at + 2 : 0;
		const name = at;
		while (at < length && TOKEN[data[at]] === 1) at++;
		if (at === name || at === length || data[at] !== 58) return 0;
		const nameEnd = at++;
		const value = at;
		while (at < length && FIELD_VALUE[data[at]] === 1) at++;
		if (at + 1 >= length || data[at] !== 13 || data[at + 1] !== 10) return 0;
		const nameLength = nameEnd - name;
		if (nameLength === 14 && namedAs(data, name, nameEnd, CONTENT_LENGTH)) {
			if (!body || declared !== -1) return 0;
			declared = plainDigits(data, value, at);
			if (declared === -1) return 0;
		}
		if (nameLength === 17 && namedAs(data, name, nameEnd, TRANSFER_ENCODING)) return 0;
		if (nameLength === 7 && namedAs(data, name, nameEnd, UPGRADE)) return 0;
		if (
			(nameLength === 10 && namedAs(data, name, nameEnd, CONNECTION)) ||
			(nameLength === 16 && namedAs(data, name, nameEnd, PROXY_CONNECTION))
		) {
			let left = value, right = at;
			while (left < right && (data[left] === 32 || data[left] === 9)) left++;
			while (right > left && (data[right - 1] === 32 || data[right - 1] === 9)) right--;
			if (!namedAs(data, left, right, KEEP_ALIVE)) return 0;
		}
		at += 2;
	}
}

/**
 * The number between `at` and `end`, at most one leading space and then one to
 * fifteen digits, or -1.
 * @param {Buffer} data
 * @param {number} at
 * @param {number} end
 */
function plainDigits(data, at, end) {
	if (at < end && data[at] === 32) at++;
	if (at === end || end - at > 15) return -1;
	let value = 0;
	for (; at < end; at++) {
		const digit = data[at] - 48;
		if (digit < 0 || digit > 9) return -1;
		value = value * 10 + digit;
	}
	return value;
}

/**
 * Count the request heads in a read that node may parse exactly as received:
 * nothing but complete bodyless heads, see scanHead. Anything else answers 0
 * and goes through the head reader.
 * @param {Buffer} data
 * @param {number} [length]
 * @returns {number}
 */
export function plainHeadCount(data, length = data.length) {
	if (length === 0 || length > PLAIN_LIMIT) return 0;
	let at = 0;
	let count = 0;
	while (at < length) {
		at = scanHead(data, at, length, false);
		if (at === 0) return 0;
		count++;
	}
	return count;
}

/**
 * Where the head of a POST, PUT or PATCH ends in a read that carries it and
 * nothing but bytes of its declared body behind it, or 0.
 * @param {Buffer} data
 * @param {number} length
 * @returns {number}
 */
export function plainBodyHead(data, length) {
	if (data[0] !== 80) return 0;
	const end = scanHead(data, 0, length < PLAIN_LIMIT ? length : PLAIN_LIMIT, true);
	return end !== 0 && declared > 0 && length - end <= declared ? end : 0;
}
const REFUSE = 1;

// Inspect bytes before node normalizes separators or rejects an unknown method.
function requestLine(data, trailingBytes) {
	let at = 0;
	// Blank lines before the request count toward the same header size and deadline.
	while (data[at] === 13 && data[at + 1] === 10) at += 2;
	const start = at;
	while (at < data.length && data[at] > 32 && data[at] < 128) at++;
	if (at === data.length || data[at] === 13) return WAIT;
	if (data[at] !== 32) return REFUSE;
	const methodEnd = at++;
	if (at === data.length) return WAIT;
	if (data[at] !== 47) return REFUSE;
	const targetStart = at;
	while (at < data.length && data[at] > 32) at++;
	if (at === data.length) return WAIT;
	if (data[at] === 13) {
		// A short suffix is already an impossible version. With more bytes
		// behind the CR, the native parser keeps the line buffered.
		return data.length + trailingBytes - at <= VERSION.length ? REFUSE : WAIT;
	}
	for (let i = 0; i < VERSION.length; i++) {
		if (at + i === data.length) return WAIT;
		if (data[at + i] !== VERSION[i]) return REFUSE;
	}
	return { start, method: data.toString('latin1', start, methodEnd).toUpperCase(), target: data.toString('latin1', targetStart, at), end: at + VERSION.length };
}

/** Copy `length` bytes from `buffer` into an owned Buffer.
 * @param {Buffer} buffer
 * @param {number} length
 */
function ownedHead(buffer, length) {
	const chunk = Buffer.allocUnsafe(length);
	if (length <= 128) {
		for (let i = 0; i < length; i++) chunk[i] = buffer[i];
	} else {
		buffer.copy(chunk, 0, 0, length);
	}
	return chunk;
}

/** The size of a head node itself takes: 16 KiB, or --max-http-header-size. */
function headLimit(socket) {
	return socket.server?.maxHeaderSize > 0 ? socket.server.maxHeaderSize : DEFAULT_MAX_HEADER_SIZE;
}

/** Keep request heads intact across reads; node remains responsible for validation. */
export function createRequestHeadExecutor(parser, socket) {
	if (typeof executePlainHttp !== 'function') return null;
	let mode = 'head';
	let plainBody = false;
	let remaining = 0;
	let pending = null;
	let timer = null;
	let answer = null;
	let current = null;
	let currentAscii = true;
	let closing = false;
	let stopped = false;
	let failed = false;
	let chunkSize = 0;
	let chunkDigitsEnded = false;
	let trailerBytes = 0;
	const originalIncoming = parser.onIncoming;
	let incomingWrapped = true;
	/** The request node reported for the head handed to it last, see execute. */
	let reported = null;
	const onIncoming = function(req, keepAlive) {
		if (current) {
			reported = req;
			// llhttp has parsed Connection, including every token in repeated fields.
			closing = !keepAlive;
			if (!currentAscii) decodeRequestHeaders(req);
			req.method = current.method;
			req.url = current.target;
			plainBody = false;
			if (req.headers['transfer-encoding']) mode = 'chunk-line';
			else {
				const declared = req.headers['content-length'] || '0';
				remaining = Number(declared);
				if (remaining > Number.MAX_SAFE_INTEGER) remaining = BigInt(declared);
				mode = remaining ? 'body' : 'head';
			}
		}
		return originalIncoming.call(this, req, keepAlive);
	};
	parser.onIncoming = onIncoming;
	const armHoldTimeout = () => {
		answer = null;
		if (pending === null || socket.destroyed) return;
		const response = socket._httpMessage;
		if (response && !response.writableFinished) {
			// An incomplete next head must not cut off the answer ahead of it.
			answer = response;
			response.once('finish', armHoldTimeout);
			return;
		}
		timer = setTimer(() => socket.destroy(), 10_000);
		timer?.unref?.();
	};
	const clearPending = () => {
		pending = null;
		if (timer !== null) clearTimer(timer);
		timer = null;
		if (answer !== null) answer.removeListener('finish', armHoldTimeout);
		answer = null;
	};
	const hold = data => {
		pending = Buffer.from(data);
		if (timer === null && answer === null) armHoldTimeout();
	};
	const refuse = status => {
		clearPending(); stopped = true;
		if (status === 431) { endParserRefusal(socket, HEADER_TOO_LARGE); return; }
		endParserRefusal(socket, PARSER_400_RAW);
	};
	const runPlain = (data) => {
		current = null;
		if (incomingWrapped) {
			parser.onIncoming = originalIncoming;
			incomingWrapped = false;
		}
		const result = executePlainHttp.call(parser, data);
		if (typeof result !== 'number') {
			failed = true;
			mode = 'head';
			plainBody = false;
			remaining = 0;
		}
		return result;
	};
	/** Body bytes behind the head node is being handed, see takeRead. @type {Buffer | null} */
	let tail = null;
	/** In-place single bodyless head validated in takeRead. @type {Buffer | null} */
	let prevalidatedChunk = null;
	/** Content-Length of the head that starts a body. */
	let bodyLength = 0;
	const startsBody = (data, length) => {
		const end = plainBodyHead(data, length);
		bodyLength = declared;
		return end;
	};
	const runPlainBody = (head, body) => {
		mode = 'body';
		plainBody = true;
		remaining = bodyLength;
		const result = runPlain(head);
		if (typeof result !== 'number') return result;
		if (socket.destroyed || socket.writableEnded || socket.parser !== parser) {
			failed = true;
			mode = 'head';
			plainBody = false;
			remaining = 0;
			return result;
		}
		if (body.length === 0) return result;
		remaining -= body.length;
		if (remaining === 0) {
			mode = 'head';
			plainBody = false;
		}
		const bodyResult = executePlainHttp.call(parser, body);
		if (typeof bodyResult !== 'number') {
			failed = true;
			mode = 'head';
			plainBody = false;
			remaining = 0;
		}
		return bodyResult;
	};
	return {
		runPlain,
		/** @param {Buffer} data */
		consumePlain(data) {
			if (prevalidatedChunk !== data) return false;
			prevalidatedChunk = null;
			return true;
		},
		/** @param {Buffer} data */
		runBody(data) {
			const consumed = data.length;
			remaining -= typeof remaining === 'bigint' ? BigInt(consumed) : consumed;
			if (!remaining) {
				mode = 'head';
				plainBody = false;
			}
			const result = executePlainHttp.call(parser, data);
			if (typeof result !== 'number') {
				failed = true;
				mode = 'head';
				plainBody = false;
				remaining = 0;
			}
			return result;
		},
		inPlainBody() { return mode === 'body' && plainBody; },
		/**
		 * Run a read that starts with a plain head and holds nothing but its
		 * body behind it. Answers undefined, having run nothing, for any other.
		 * @param {Buffer} data
		 */
		runBodyStart(data) {
			if (failed || mode !== 'head' || pending !== null || closing || stopped) return undefined;
			let result;
			if (tail !== null) {
				const body = tail;
				tail = null;
				result = runPlainBody(data, body);
			} else {
				const end = startsBody(data, data.length);
				if (end === 0) return undefined;
				result = end === data.length ? runPlainBody(data, NO_BYTES) : runPlainBody(data.subarray(0, end), data.subarray(end));
			}
			return typeof result === 'number' ? data.length : result;
		},
		/**
		 * What to hand node for a read still in the socket's read buffer, or null
		 * when the read has to be copied out whole. Bytes inside one body are
		 * parsed in place: the parser copies content out and cannot refuse it. A
		 * single prevalidated bodyless head on POSIX plain TCP is also parsed in
		 * place without copying. A body-starting head is copied so node keeps an
		 * owned slice for errors while its body bytes wait for runBodyStart.
		 * @param {Buffer} buffer
		 * @param {number} length
		 * @param {boolean} exclusive nothing the handler does can refill the buffer
		 * @param {boolean} [allowPlainInPlace]
		 */
		takeRead(buffer, length, exclusive, allowPlainInPlace) {
			prevalidatedChunk = null;
			if (failed || stopped) return null;
			if (mode === 'body' ? remaining >= length : mode === 'chunk-data' && remaining >= length + 2) {
				return buffer.subarray(0, length);
			}
			if (!exclusive || mode !== 'head' || pending !== null || closing) return null;
			const headerCap = headLimit(socket);
			const maxPlain = headerCap <= PLAIN_LIMIT ? headerCap - 1 : PLAIN_LIMIT;
			if (buffer[0] === 80) {
				const end = scanHead(buffer, 0, length < PLAIN_LIMIT ? length : PLAIN_LIMIT, true);
				if (end !== 0) {
					if (declared > 0 && length - end <= declared) {
						bodyLength = declared;
						tail = end < length ? buffer.subarray(end, length) : NO_BYTES;
						return ownedHead(buffer, end);
					}
					if (declared === -1 && end === length && allowPlainInPlace && length <= maxPlain) {
						const view = buffer.subarray(0, length);
						prevalidatedChunk = view;
						return view;
					}
				}
				return null;
			}
			if (allowPlainInPlace && length <= maxPlain && length > 0 && scanHead(buffer, 0, length, false) === length) {
				const view = buffer.subarray(0, length);
				prevalidatedChunk = view;
				return view;
			}
			return null;
		},
		get hasTail() { return tail !== null; },
		get boundary() { return mode === 'head' && pending === null; },
		get plainReady() { return !failed && mode === 'head' && pending === null && !closing && !stopped; },
		/** @param {number} length */
		ownsBodyBytes(length) {
			return !failed && !stopped && (mode === 'body' || mode === 'chunk-data') && remaining >= length;
		},
		clearTail() {
			tail = null;
			prevalidatedChunk = null;
		},
		restore() {
			tail = null;
			prevalidatedChunk = null;
			plainBody = false;
			clearPending();
			if (incomingWrapped && parser.socket === socket) {
				parser.onIncoming = originalIncoming;
				incomingWrapped = false;
			}
		},
		execute(data, trailingBytes = 0) {
			if (stopped) return data.length;
			if (!incomingWrapped) {
				parser.onIncoming = onIncoming;
				incomingWrapped = true;
			}
			let at = 0;
			while (at < data.length) {
				let part, consumed;
				let head = false;
				if (mode === 'body' || mode === 'chunk-data') {
					consumed = typeof remaining === 'bigint'
						? Number(remaining < BigInt(data.length - at) ? remaining : BigInt(data.length - at))
						: Math.min(remaining, data.length - at);
					part = consumed === data.length ? data : data.subarray(at, at + consumed);
					remaining -= typeof remaining === 'bigint' ? BigInt(consumed) : consumed;
					if (!remaining) mode = mode === 'body' ? 'head' : 'chunk-line';
				} else if (mode === 'chunk-line' || mode === 'trailers') {
					const end = data.indexOf(10, at);
					consumed = end < 0 ? data.length - at : end - at + 1;
					part = data.subarray(at, at + consumed);
					if (mode === 'chunk-line') {
						if (!chunkDigitsEnded) {
							for (const byte of part) {
								if (byte === 59 || byte === 13 || byte === 10) { chunkDigitsEnded = true; break; }
								const digit = byte >= 48 && byte <= 57 ? byte - 48 : (byte | 32) >= 97 && (byte | 32) <= 102 ? (byte | 32) - 87 : -1;
								if (digit < 0) continue; // node rejects this byte below
								if (typeof chunkSize === 'bigint') {
									if (chunkSize <= 0xffffffffffffffffn) chunkSize = chunkSize * 16n + BigInt(digit);
								}
								else if (chunkSize > Math.floor((Number.MAX_SAFE_INTEGER - digit) / 16)) chunkSize = BigInt(chunkSize) * 16n + BigInt(digit);
								else chunkSize = chunkSize * 16 + digit;
							}
						}
						if (end >= 0) {
							const size = chunkSize;
							chunkSize = 0;
							chunkDigitsEnded = false;
							remaining = typeof size === 'bigint' ? size + 2n : size + 2;
							mode = size === 0 ? 'trailers' : 'chunk-data';
						}
					} else {
						trailerBytes += consumed;
						if (end >= 0) { if (trailerBytes === 2) mode = 'head'; trailerBytes = 0; }
					}
				} else {
					const prefix = pending?.length || 0;
					const available = pending === null ? data.subarray(at) : Buffer.concat([pending, data.subarray(at)]);
					if (mode === 'head') {
						if (closing) return data.length;
						const line = requestLine(available, trailingBytes);
						if (line === REFUSE) { refuse(400); return data.length; }
						// The bytes held from earlier reads have been looked through.
						const end = line === WAIT ? -1 : available.indexOf('\r\n\r\n', Math.max(line.end - 2, prefix - 3));
						if (end === -1) {
							if (line !== WAIT) {
								for (let i = available.indexOf(10, Math.max(line.end, prefix)); i !== -1; i = available.indexOf(10, i + 1)) {
									if (available[i - 1] !== 13) { refuse(400); return data.length; }
								}
							}
							if (available.length >= headLimit(socket)) refuse(431); else hold(available);
							return data.length;
						}
						const length = end + 4;
						if (length > headLimit(socket)) { refuse(431); return data.length; }
						current = line;
						head = true;
						reported = null;
						consumed = length - prefix;
						part = available.subarray(line.start, length);
						currentAscii = isAscii(part);
						const safeMethod = METHODS_SET.has(line.method) ? line.method : 'GET';
						const safeTarget = line.target.replace(/[^\x21-\x7e]/g, '_');
						if (safeMethod !== available.toString('latin1', line.start, available.indexOf(32, line.start)) || safeTarget !== line.target) {
							part = Buffer.concat([Buffer.from(safeMethod + ' ' + safeTarget + ' HTTP/1.1\r\n', 'latin1'), part.subarray(line.end - line.start)]);
						}
					}
					clearPending();
				}
				const result = executeAfterDeclines.call(parser, part);
				if (typeof result !== 'number') {
					failed = true;
					mode = 'head';
					plainBody = false;
					remaining = 0;
					if (result) { result.rawPacket = part; }
					return result;
				}
				at += consumed;
				if (parser.incoming?.upgrade) return at;
				if (socket.destroyed || stopped) return data.length;
				// node's parser has the last word on where this request ends. It
				// has ended a request without a body by now, and reports none for
				// bytes it took as content. The fields can say otherwise: node
				// before 22.23.2, 24.18.1 and 26.5.1 leaves those past the 1000th
				// out of req.headers, a Content-Length among them. Reading on
				// would take content for the next request line.
				if (head && (reported === null || reported.complete !== (mode === 'head'))) {
					refuse(400);
					return data.length;
				}
			}
			return at;
		}
	};
}
