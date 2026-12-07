import { isAscii } from 'node:buffer';

/**
 * The native parser trims signed bytes below 33 at both ends of header values,
 * including bytes above 127. Replace those high edge bytes with spaces before
 * node parses framing and upgrade headers. Preserve byte offsets and leave
 * interior bytes, invalid controls and field names for the parser to validate.
 * Ordinary ASCII heads keep their original buffer without a header scan.
 *
 * @param {Buffer} head - One complete request head, including its request line.
 * @param {boolean} [ascii] - Whether the complete head contains only ASCII bytes.
 * @returns {Buffer}
 */
export function normalizeHeaderEdges(head, ascii = isAscii(head)) {
	if (ascii) return head;
	let result = head;
	let start = head.indexOf('\r\n') + 2;
	if (start < 2) return head;
	while (start < head.length) {
		const end = head.indexOf('\r\n', start);
		if (end <= start) break;
		const colon = head.indexOf(58, start);
		if (colon > start && colon < end) {
			let left = colon + 1;
			let right = end - 1;
			while (left <= right && edge(head[left])) {
				if (head[left] >= 128) {
					if (result === head) result = Buffer.from(head);
					result[left] = 32;
				}
				left++;
			}
			while (right >= left && edge(head[right])) {
				if (head[right] >= 128) {
					if (result === head) result = Buffer.from(head);
					result[right] = 32;
				}
				right--;
			}
		}
		start = end + 2;
	}
	return result;
}

/** @param {number} byte */
function edge(byte) {
	return byte === 32 || byte === 9 || byte >= 128;
}

/**
 * Preserve DEL bytes accepted in native header values while keeping node's
 * strict parser for field names, control bytes, framing and upgrade syntax.
 * The same-width stand-in leaves parser offsets and head limits unchanged.
 * @param {Buffer} head
 * @returns {{ head: Buffer, values: Array<[number, string]> } | null}
 */
export function normalizeHeaderDel(head) {
	if (!head.includes(127)) return null;
	let result = head;
	const values = [];
	let start = head.indexOf('\r\n') + 2;
	let index = 1;
	if (start < 2) return null;
	while (start < head.length) {
		const end = head.indexOf('\r\n', start);
		if (end <= start) break;
		// Folded fields remain a parser refusal, including on older nodes.
		if (head[start] === 32 || head[start] === 9) return null;
		const colon = head.indexOf(58, start);
		if (colon > start && colon < end) {
			let left = colon + 1, right = end - 1;
			while (left <= right && (head[left] === 32 || head[left] === 9)) left++;
			while (right >= left && (head[right] === 32 || head[right] === 9)) right--;
			const del = head.indexOf(127, left);
			if (del >= left && del <= right) {
				if (result === head) result = Buffer.from(head);
				values.push([index, head.toString('latin1', left, right + 1)]);
				for (let i = del; i <= right; i++) if (result[i] === 127) result[i] = 126;
			}
			index += 2;
		}
		start = end + 2;
	}
	return values.length ? { head: result, values } : null;
}

const CONTENT_LENGTH_LINE = /\r\ncontent-length:/gi;
const TRANSFER_ENCODING_LINE = /\r\ntransfer-encoding:/gi;

/**
 * The native parser frames a body by a request's Content-Length when every
 * Content-Length line carries the same value, and hands all of them on, so
 * the request edge answers the repeated framing header itself. node's parser
 * refuses any second line. Give each later line a same-width name node does
 * not read, so the body is framed by the one value all of them agree on, and
 * report the stand-ins so the request carries its original names again.
 * Lines that differ keep the parser's refusal, as does a non-empty
 * Transfer-Encoding beside them or a folded line, which node's parser refuses in any head.
 * @param {Buffer} head
 * @param {string} [text] - The same head decoded as latin1.
 * @returns {{ head: Buffer, names: Array<[number, string]> } | null}
 */
export function normalizeRepeatedContentLength(head, text = head.toString('latin1')) {
	CONTENT_LENGTH_LINE.lastIndex = 0;
	if (CONTENT_LENGTH_LINE.exec(text) === null || CONTENT_LENGTH_LINE.exec(text) === null) return null;
	let result = null;
	let value = null;
	const names = [];
	let start = text.indexOf('\r\n') + 2;
	let index = 0;
	while (start < text.length) {
		const end = text.indexOf('\r\n', start);
		if (end <= start) break;
		const colon = text.indexOf(':', start);
		if (colon - start === 14 && colon < end && text.slice(start, colon).toLowerCase() === 'content-length') {
			let left = colon + 1, right = end - 1;
			while (left <= right && (text.charCodeAt(left) === 32 || text.charCodeAt(left) === 9)) left++;
			while (right >= left && (text.charCodeAt(right) === 32 || text.charCodeAt(right) === 9)) right--;
			const own = text.slice(left, right + 1);
			if (value === null) value = own;
			else {
				if (own !== value) return null;
				if (result === null) result = Buffer.from(head);
				names.push([index, text.slice(start, colon)]);
				result[start] = 126;
			}
		}
		index += 2;
		start = end + 2;
	}
	return result === null ? null : { head: result, names };
}

/**
 * The native parser delivers a lone empty Transfer-Encoding line (alone or
 * beside Content-Length) rather than refusing it in the parser, so lanes that
 * collect headers refuse it with their own 400 (and count handshake framing
 * rejections) while the static fast path serves it. Patched Node parsers refuse
 * an empty Transfer-Encoding before any listener runs. Give a lone empty line a
 * same-width stand-in name so Node frames the head by any remaining
 * Content-Length (or as bodyless when none is present), and report the stand-in
 * so the request carries its original name again. Any second Transfer-Encoding
 * line or a folded line keeps the parser's refusal.
 * @param {Buffer} head
 * @param {string} [text] - The same head decoded as latin1.
 * @returns {{ head: Buffer, names: Array<[number, string]> } | null}
 */
export function normalizeEmptyTransferEncoding(head, text = head.toString('latin1')) {
	TRANSFER_ENCODING_LINE.lastIndex = 0;
	if (TRANSFER_ENCODING_LINE.exec(text) === null) return null;
	let cursor = TRANSFER_ENCODING_LINE.lastIndex;
	while (cursor < text.length && (text.charCodeAt(cursor) === 32 || text.charCodeAt(cursor) === 9)) cursor++;
	if (cursor + 1 >= text.length || text.charCodeAt(cursor) !== 13 || text.charCodeAt(cursor + 1) !== 10) return null;
	if (TRANSFER_ENCODING_LINE.exec(text) !== null) return null;
	let start = text.indexOf('\r\n') + 2;
	if (start < 2) return null;
	let index = 0;
	/** @type {{ start: number, index: number, name: string } | null} */
	let target = null;
	while (start < text.length) {
		const end = text.indexOf('\r\n', start);
		if (end <= start) break;
		// Folded header lines remain a parser refusal.
		if (text.charCodeAt(start) === 32 || text.charCodeAt(start) === 9) return null;
		const colon = text.indexOf(':', start);
		if (colon > start && colon < end) {
			if (colon - start === 17 && text.slice(start, colon).toLowerCase() === 'transfer-encoding') {
				let left = colon + 1;
				while (left < end && (text.charCodeAt(left) === 32 || text.charCodeAt(left) === 9)) left++;
				if (left !== end) return null;
				target = { start, index, name: text.slice(start, colon) };
			}
			index += 2;
		}
		start = end + 2;
	}
	if (target === null) return null;
	const result = Buffer.from(head);
	result[target.start] = 126;
	return { head: result, names: [[target.index, target.name]] };
}

/** Keep llhttp's close flag from ending a read before its later requests. */
export function normalizeConnectionClose(head, text = head.toString('latin1')) {
	if (!/\r\nconnection:[^\r\n]*(?:\r\n[\t ][^\r\n]*)*close/i.test(text)) return null;
	const pattern = /\r\nconnection:([^\r\n]*(?:\r\n[\t ][^\r\n]*)*)/gi;
	let result = head;
	const values = [];
	let ordinal = 0;
	for (const match of text.matchAll(pattern)) {
		const index = ordinal++;
		const value = match[1];
		if (!/close/i.test(value)) continue;
		const start = match.index + match[0].length - value.length;
		const tokens = [...value.matchAll(/cl[o0]se/gi)];
		values.push([index, tokens.map(token => token[0])]);
		if (result === head) result = Buffer.from(head);
		for (const token of tokens) if (/close/i.test(token[0])) result[start + token.index + 2] = 48;
	}
	return result === head ? null : { head: result, values };
}

/** Restore token spelling independently of llhttp's header whitespace folding. */
export function restoreConnectionClose(req, values) {
	let ordinal = 0;
	let next = 0;
	for (let i = 0; i < req.rawHeaders.length && next < values.length; i += 2) {
		if (req.rawHeaders[i].toLowerCase() !== 'connection') continue;
		if (ordinal++ !== values[next][0]) continue;
		const tokens = values[next++][1];
		let token = 0;
		req.rawHeaders[i + 1] = req.rawHeaders[i + 1].replace(/cl[o0]se/gi, value => tokens[token++] ?? value);
	}
	req.headers = null;
	req.headersDistinct = null;
}
