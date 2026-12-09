import { METHODS } from 'node:http';
import { isAscii } from 'node:buffer';
import { endParserRefusal, httpCallbackCheckpoint } from './read-turn.js';
import { normalizeHeaderEdges, normalizeHeaderDel, normalizeConnectionClose, normalizeRepeatedContentLength, normalizeEmptyTransferEncoding, restoreConnectionClose } from './header-edges.js';
import { decodeRequestHeaders } from './header-values.js';
import { createRequestCloseController } from './request-close.js';
import { firstHeaderValue } from '../utils/request-headers.js';
import { executeAfterDeclines, executePlainHttp, HEADER_TOO_LARGE, PARSER_400_RAW, VERSION_505_RAW } from './http-helpers.js';
import { setTimer, clearTimer } from '../runtime.js';

const METHODS_SET = new Set(METHODS.filter(method => method !== 'CONNECT'));
const VERSION = Buffer.from(' HTTP/1.1\r\n');
const LIMIT = 4096;
const WAIT = 0;
const TOKEN = new Uint8Array(128);
for (const byte of Buffer.from("!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz", 'latin1')) TOKEN[byte] = 1;
const PLAIN_METHODS = ['HEAD', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS', 'TRACE'].map(name => Buffer.from(name + ' /'));
const KEEP_ALIVE = Buffer.from('keep-alive');
const CONTENT_LENGTH = Buffer.from('content-length');
const TRANSFER_ENCODING = Buffer.from('transfer-encoding');
const UPGRADE = Buffer.from('upgrade');
const CONNECTION = Buffer.from('connection');

/**
 * @param {Buffer} data
 * @param {number} at
 * @param {Buffer} expected
 */
function startsWith(data, at, expected) {
	if (at + expected.length > data.length) return false;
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

/**
 * Count the request heads in a read that node may parse exactly as received:
 * nothing but complete bodyless heads with a common method, a visible-ASCII
 * target, HTTP/1.1, token field names and visible-ASCII values, no framing or
 * upgrade field, and no Connection value other than keep-alive. Anything else
 * answers 0 and goes through the head reader.
 * @param {Buffer} data
 * @returns {number}
 */
export function plainHeadCount(data) {
	const length = data.length;
	if (length === 0 || length > LIMIT) return 0;
	let at = 0;
	let count = 0;
	while (at < length) {
		if (at + 5 <= length && data[at] === 71 && data[at + 1] === 69 && data[at + 2] === 84 && data[at + 3] === 32 && data[at + 4] === 47) {
			at += 5;
		} else {
			let method = null;
			for (let i = 0; i < PLAIN_METHODS.length; i++) {
				const candidate = PLAIN_METHODS[i];
				if (data[at] === candidate[0] && startsWith(data, at, candidate)) { method = candidate; break; }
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
			if (data[at] === 13) {
				if (at + 1 >= length || data[at + 1] !== 10) return 0;
				at += 2;
				break;
			}
			const name = at;
			while (at < length && data[at] < 128 && TOKEN[data[at]] === 1) at++;
			if (at === name || at === length || data[at] !== 58) return 0;
			const nameEnd = at++;
			const value = at;
			while (at < length && (data[at] === 9 || data[at] >= 32 && data[at] < 127)) at++;
			if (at + 1 >= length || data[at] !== 13 || data[at + 1] !== 10) return 0;
			const nameLength = nameEnd - name;
			if (nameLength === 14 && namedAs(data, name, nameEnd, CONTENT_LENGTH)) return 0;
			if (nameLength === 17 && namedAs(data, name, nameEnd, TRANSFER_ENCODING)) return 0;
			if (nameLength === 7 && namedAs(data, name, nameEnd, UPGRADE)) return 0;
			if (nameLength === 10 && namedAs(data, name, nameEnd, CONNECTION)) {
				let left = value, right = at;
				while (left < right && (data[left] === 32 || data[left] === 9)) left++;
				while (right > left && (data[right - 1] === 32 || data[right - 1] === 9)) right--;
				if (!namedAs(data, left, right, KEEP_ALIVE)) return 0;
			}
			at += 2;
		}
		count++;
	}
	return count;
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

/**
 * @param {Buffer} part - Chunk data and possibly the two bytes after it.
 * @param {number} at - Where those two bytes start in part, -1 when the first
 *   of them was in an earlier read.
 */
function chunkDataEnd(part, at) {
	const cr = at >= 0 && at < part.length && part[at] !== 13;
	const lf = at + 1 < part.length && part[at + 1] !== 10;
	if (!cr && !lf) return part;
	const result = Buffer.from(part);
	if (cr) result[at] = 13;
	if (lf) result[at + 1] = 10;
	return result;
}

/** Keep request heads intact across reads; node remains responsible for validation. */
export function createRequestHeadExecutor(parser, socket) {
	if (typeof executePlainHttp !== 'function') return null;
	let mode = 'head';
	let remaining = 0;
	let pending = null;
	let timer = null;
	let answer = null;
	let current = null;
	let currentAscii = true;
	let currentConnectionValues = null;
	let currentDelValues = null;
	let currentLengthNames = null;
	const closes = createRequestCloseController(socket);
	let stopped = false;
	let chunkSize = 0;
	let chunkDigitsEnded = false;
	let trailerBytes = 0;
	const originalIncoming = parser.onIncoming;
	let incomingWrapped = true;
	const onIncoming = function(req, keepAlive) {
		if (current) {
			if (currentDelValues) {
				for (const [index, value] of currentDelValues) {
					if (index < req.rawHeaders.length) req.rawHeaders[index] = value;
				}
				req.headers = null;
				req.headersDistinct = null;
			}
			if (currentLengthNames) {
				for (const [index, name] of currentLengthNames) {
					if (index < req.rawHeaders.length) req.rawHeaders[index] = name;
				}
				req.headers = null;
				req.headersDistinct = null;
			}
			if (currentConnectionValues !== null) restoreConnectionClose(req, currentConnectionValues);
			const connection = req.headers.connection;
			closes.select(req, connection?.includes(',') ? firstHeaderValue(req.rawHeaders, 'connection').length === 5 : connection?.length === 5);
			if (!currentAscii) decodeRequestHeaders(req);
			req.method = current.method;
			req.url = current.target;
			if (req.headers['transfer-encoding']) mode = 'chunk-line';
			else {
				const declared = req.headers['content-length'] || '0';
				remaining = Number(declared);
				if (remaining > Number.MAX_SAFE_INTEGER) remaining = BigInt(declared);
				mode = remaining ? 'body' : 'head';
			}
		}
		return originalIncoming.call(this, req, current ? true : keepAlive);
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
		clearPending(); closes.clear(); stopped = true;
		if (status === 431) { endParserRefusal(socket, HEADER_TOO_LARGE); return; }
		endParserRefusal(socket, status === 505 ? VERSION_505_RAW : PARSER_400_RAW);
	};
	/**
	 * @param {Buffer} data
	 * @param {number} [plain] - plainHeadCount(data), when the caller has it.
	 */
	const tryFast = (data, plain) => {
		if (closes.pending) httpCallbackCheckpoint();
		if (closes.closed) stopped = true;
		if (stopped) return data.length;
		if (mode !== 'head' || pending !== null) return null;
		if ((plain ?? plainHeadCount(data)) === 0) return null;
		current = null;
		if (closes.pending) closes.clear();
		if (incomingWrapped) {
			parser.onIncoming = originalIncoming;
			incomingWrapped = false;
		}
		return executePlainHttp.call(parser, data);
	};
	const runPlain = (data) => {
		current = null;
		if (incomingWrapped) {
			parser.onIncoming = originalIncoming;
			incomingWrapped = false;
		}
		return executePlainHttp.call(parser, data);
	};
	return {
		tryFast,
		runPlain,
		beginRead: closes.beginRead,
		endRead: closes.endRead,
		get boundary() { return mode === 'head' && pending === null; },
		get plainReady() { return mode === 'head' && pending === null && !closes.pending && !closes.closed && !stopped; },
		/** @param {number} length */
		ownsBodyBytes(length) {
			return (mode === 'body' || mode === 'chunk-data') && remaining >= length;
		},
		restore() {
			clearPending();
			closes.clear();
			if (incomingWrapped && parser.socket === socket) {
				parser.onIncoming = originalIncoming;
				incomingWrapped = false;
			}
		},
		execute(data, trailingBytes = 0) {
			if (stopped) return data.length;
			const fast = tryFast(data);
			if (fast !== null) return fast;
			if (!incomingWrapped) {
				parser.onIncoming = onIncoming;
				incomingWrapped = true;
			}
			let at = 0;
			while (at < data.length) {
				let part, consumed;
				if (mode === 'body' || mode === 'chunk-data') {
					consumed = typeof remaining === 'bigint'
						? Number(remaining < BigInt(data.length - at) ? remaining : BigInt(data.length - at))
						: Math.min(remaining, data.length - at);
					part = data.subarray(at, at + consumed);
					// The native parser skips the two bytes after chunk data
					// whatever they are; node's parser reads them as CRLF.
					if (mode === 'chunk-data' && remaining <= consumed + 2) part = chunkDataEnd(part, Number(remaining) - 2);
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
						if (closes.pending) httpCallbackCheckpoint();
						if (closes.closed) { stopped = true; return data.length; }
						const line = requestLine(available, trailingBytes);
						if (line === REFUSE) { refuse(505); return data.length; }
						const end = line === WAIT ? -1 : available.indexOf('\r\n\r\n', line.end - 2);
						if (end === -1) {
							if (line !== WAIT && /(?:^|[^\r])\n/.test(available.toString('latin1', line.end))) { refuse(400); return data.length; }
							if (available.length >= LIMIT) refuse(431); else hold(available);
							return data.length;
						}
						const length = end + 4;
						if (length > LIMIT) { refuse(431); return data.length; }
						current = line;
						consumed = length - prefix;
						part = available.subarray(line.start, length);
						currentAscii = isAscii(part);
						part = normalizeHeaderEdges(part, currentAscii);
						const text = part.toString('latin1');
						const connection = normalizeConnectionClose(part, text);
						currentConnectionValues = connection?.values || null;
						if (connection !== null) part = connection.head;
						const repeated = normalizeRepeatedContentLength(part, text);
						if (repeated) part = repeated.head;
						const emptyTe = normalizeEmptyTransferEncoding(part, text);
						if (emptyTe) part = emptyTe.head;
						currentLengthNames = repeated && emptyTe
							? [...repeated.names, ...emptyTe.names]
							: (repeated?.names || emptyTe?.names || null);
						const del = normalizeHeaderDel(part);
						currentDelValues = del?.values || null;
						if (del) part = del.head;
						const safeMethod = METHODS_SET.has(line.method) ? line.method : 'GET';
						const safeTarget = line.target.replace(/[^\x21-\x7e]/g, '_');
						if (safeMethod !== available.toString('latin1', line.start, available.indexOf(32, line.start)) || safeTarget !== line.target) {
							part = Buffer.concat([Buffer.from(safeMethod + ' ' + safeTarget + ' HTTP/1.1\r\n', 'latin1'), part.subarray(line.end - line.start)]);
						}
					}
					clearPending();
				}
				const result = executeAfterDeclines.call(parser, part);
				if (typeof result !== 'number') { if (result) { result.rawPacket = part; } return result; }
				at += consumed;
				if (parser.incoming?.upgrade) return at;
				if (socket.destroyed || stopped) return data.length;
			}
			return at;
		}
	};
}
