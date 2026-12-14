// plainHeadCount decides which reads node parses exactly as received. Every
// read it refuses goes through the head reader, so each refusal below is a
// head whose handling differs from node's own parse.
import { describe, expect, it } from 'vitest';
import { plainBodyHead, plainHeadCount } from '../src/runtime/handler/request-head.js';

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
		['Proxy-Connection: close'], ['proxy-connection: cl0se'], ['Proxy-Connection:'],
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


	it('only takes the fast path for heads accepted by the previous classifier', () => {
		const plain = /^(?:(?:GET|HEAD|POST|PUT|DELETE|PATCH|OPTIONS|TRACE) \/[!-~]* HTTP\/1\.1\r\n(?:[!#$%&'*+.^_`|~0-9A-Za-z-]+:[\t -~]*\r\n)*\r\n)+$/;
		const framed = /\r\n(?:content-length|transfer-encoding|upgrade):/i;
		const closes = /\r\nconnection:[\t ]*(?:[^\r\n]*close|[^\r\n]{5}[\t ]*\r\n)/i;
		const seeds = [
			head(['X-Bytes: visible text']),
			head(['Connection: keep-alive']),
			head(['Content-Length: 0']),
			head() + head(['Connection: close'], 'HEAD /b HTTP/1.1')
		];
		let accepted = 0;
		for (const seed of seeds) {
			const data = Buffer.from(seed, 'latin1');
			for (let at = 0; at < data.length; at++) {
				const original = data[at];
				for (let byte = 0; byte < 256; byte++) {
					data[at] = byte;
					const heads = plainHeadCount(data);
					if (heads === 0) continue;
					accepted++;
					const candidate = data.toString('latin1');
					if (!plain.test(candidate) || framed.test(candidate) || closes.test(candidate)) {
						throw new Error('unexpected fast path at byte ' + at + ': ' + JSON.stringify(candidate));
					}
					expect(heads).toBe(candidate.split('\r\n\r\n').length - 1);
				}
				data[at] = original;
			}
		}
		expect(accepted).toBeGreaterThan(1000);
	});

	it('refuses a read beyond the head limit', () => {
		const filler = (size) => head(['X-Fill: ' + 'f'.repeat(size)]);
		const fits = filler(4096 - filler(0).length);
		expect(fits.length).toBe(4096);
		expect(count(fits)).toBe(1);
		expect(count(filler(4097 - filler(0).length))).toBe(0);
	});
});

describe('plainBodyHead', () => {
	const bodyHead = (text, length) => {
		const buf = Buffer.from(text, 'latin1');
		return plainBodyHead(buf, length ?? buf.length);
	};

	it('locates the head boundary for POST, PUT and PATCH with a positive Content-Length', () => {
		for (const method of ['POST', 'PUT', 'PATCH']) {
			const h = head(['Content-Length: 10'], method + ' /upload HTTP/1.1');
			expect(bodyHead(h)).toBe(h.length);
			expect(bodyHead(h + '12345')).toBe(h.length);
			expect(bodyHead(h + '1234567890')).toBe(h.length);
		}
	});

	it('respects the explicit length bound on a larger shared buffer', () => {
		const h = head(['Content-Length: 10'], 'POST /upload HTTP/1.1');
		const shared = Buffer.concat([Buffer.from(h + '1234567890', 'latin1'), Buffer.from('GET /next HTTP/1.1\r\nHost: x\r\n\r\n', 'latin1')]);
		expect(plainBodyHead(shared, h.length + 10)).toBe(h.length);
		expect(plainBodyHead(shared, shared.length)).toBe(0);
		expect(plainBodyHead(shared, 4)).toBe(0);
	});

	it.each([
		['non-P method', head(['Content-Length: 5'], 'DELETE /a HTTP/1.1') + '12345'],
		['GET with body', head(['Content-Length: 5'], 'GET /a HTTP/1.1') + '12345'],
		['zero Content-Length', head(['Content-Length: 0'], 'POST /a HTTP/1.1')],
		['missing Content-Length', head([], 'POST /a HTTP/1.1')],
		['duplicate Content-Length', head(['Content-Length: 5', 'Content-Length: 5'], 'POST /a HTTP/1.1') + '12345'],
		['Transfer-Encoding beside Content-Length', head(['Content-Length: 5', 'Transfer-Encoding: chunked'], 'POST /a HTTP/1.1') + '12345'],
		['Connection: close', head(['Content-Length: 5', 'Connection: close'], 'POST /a HTTP/1.1') + '12345'],
		['Proxy-Connection: close', head(['Content-Length: 5', 'Proxy-Connection: close'], 'POST /a HTTP/1.1') + '12345'],
		['Upgrade header', head(['Content-Length: 5', 'Upgrade: websocket'], 'POST /a HTTP/1.1') + '12345'],
		['trailing pipelined request', head(['Content-Length: 5'], 'POST /a HTTP/1.1') + '12345GET /b HTTP/1.1\r\nHost: x\r\n\r\n'],
		['non-digit Content-Length', head(['Content-Length: +5'], 'POST /a HTTP/1.1') + '12345'],
		['oversized head', head(['Content-Length: 5', 'X-Pad: ' + 'x'.repeat(4096)], 'POST /a HTTP/1.1') + '12345'],
		['empty read', '']
	])('refuses %s', (_, text) => {
		expect(bodyHead(text)).toBe(0);
	});
});
