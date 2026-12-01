// plainHeadCount decides which reads node parses exactly as received. Every
// read it refuses goes through the head reader, so each refusal below is a
// head whose handling differs from node's own parse.
import { describe, expect, it } from 'vitest';
import { plainHeadCount } from '../src/runtime/handler/request-head.js';

const count = (text) => plainHeadCount(Buffer.from(text, 'latin1'));
const head = (lines = [], line = 'GET /a HTTP/1.1') => [line, 'Host: x', ...lines].join('\r\n') + '\r\n\r\n';

describe('plainHeadCount', () => {
	it('counts complete bodyless heads in one read', () => {
		expect(count(head())).toBe(1);
		expect(count(head() + head([], 'HEAD /b?c=d HTTP/1.1') + head(['X-A:', 'X-B: \t v ~'], 'OPTIONS /c HTTP/1.1'))).toBe(3);
		for (const method of ['GET', 'HEAD', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS', 'TRACE']) expect(count(head([], method + ' / HTTP/1.1'))).toBe(1);
	});

	it('keeps a keep-alive Connection value in any case and with surrounding whitespace', () => {
		expect(count(head(['Connection: keep-alive']))).toBe(1);
		expect(count(head(['connection:\t Keep-Alive \t']))).toBe(1);
	});

	it.each([
		['Connection: close'], ['Connection: cl0se'], ['Connection: Upgrade'], ['Connection: keep-alive, close'], ['Connection:'],
		['Content-Length: 0'], ['content-length: 5'], ['Transfer-Encoding: chunked'], ['TRANSFER-ENCODING: x'], ['Upgrade: websocket'], ['upgrade: x']
	])('refuses a head carrying %s', (line) => {
		expect(count(head([line]))).toBe(0);
		expect(count(head() + head([line]))).toBe(0);
	});

	it.each([
		['lower-case method', head([], 'get /a HTTP/1.1')],
		['unlisted method', head([], 'PROPFIND /a HTTP/1.1')],
		['CONNECT', head([], 'CONNECT a:1 HTTP/1.1')],
		['absolute target', head([], 'GET http://x/a HTTP/1.1')],
		['HTTP/1.0', head([], 'GET /a HTTP/1.0')],
		['double space', head([], 'GET  /a HTTP/1.1')],
		['DEL in a value', head(['X-A: a\x7f'])],
		['DEL in the target', head([], 'GET /a\x7f HTTP/1.1')],
		['non-ASCII value', head(['X-A: \xe9'])],
		['control byte in a value', head(['X-A: a\x01'])],
		['space before the colon', head(['X-A : a'])],
		['empty field name', head([': a'])],
		['folded value', head(['X-A: a', ' b'])],
		['bare LF line', 'GET /a HTTP/1.1\nHost: x\r\n\r\n'],
		['leading empty line', '\r\n' + head()],
		['PROXY signature', '\r\n\r\n\x00\r\nQUIT\n' + head()],
		['incomplete head', head().slice(0, -2)],
		['trailing bare CR at head end', head().slice(0, -1)],
		['trailing bare CR at header end', 'GET /a HTTP/1.1\r\nHost: x\r'],
		['trailing partial head', head() + 'GET /b HT'],
		['body bytes after a head', head() + 'x'],
		['empty read', '']
	])('refuses %s', (_, text) => {
		expect(count(text)).toBe(0);
	});

	it('refuses a read beyond the head limit', () => {
		const filler = (size) => head(['X-Fill: ' + 'f'.repeat(size)]);
		const fits = filler(4096 - filler(0).length);
		expect(fits.length).toBe(4096);
		expect(count(fits)).toBe(1);
		expect(count(filler(4097 - filler(0).length))).toBe(0);
	});
});
