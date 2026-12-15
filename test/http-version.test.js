// A request line the family's native tier does not read - any version but
// HTTP/1.1, a target not in origin form, a method or target ended by a
// control byte, a space in front of the method unless the target follows it
// at once - is answered 400 and its connection closed, before the method, the
// headers or the route are looked at, as the native tier answers it: on the
// BUILT runtime over TCP and TLS and on createTestServer, over raw sockets.
// node parses HTTP/1.0, a line with no version, `HTTP/2.0`, `OPTIONS *` and an
// absolute-form target into a request, and refuses the rest in its parser;
// both paths give the same answer. An HTTP/1.1 request is answered as before,
// and so is one node's parser refuses for anything else; a line with a CR
// before its version stays unanswered, since the native tier reads none
// from it. A CONNECT reads in its connection's line like any request.

import net from 'node:net';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import http from 'node:http';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { refuseUnparsedForbiddenMethods } from '../src/runtime/handler/http-helpers.js';

const WS_OPTS = {
	maxPayloadLength: 64 * 1024,
	idleTimeout: 120,
	maxBackpressure: 1024 * 1024,
	closeOnBackpressureLimit: false,
	sendPingsAutomatically: true,
	compression: false,
	allowedOrigins: '*',
	upgradeTimeout: 5,
	upgradeRateLimit: 0,
	upgradeRateLimitWindow: 10,
	authPathRateLimit: 0,
	authPathRateLimitWindow: 10,
	allowSystemTopicSubscribe: false,
	authorizeWireSubscribe: false,
	allowNonAsciiTopics: false,
	authPathRequireOrigin: true,
	compressCredentialedResponses: false,
	unsafeSameOriginWithoutHostPin: false,
	adminAuthAcknowledged: true
};

const HANDSHAKE = [
	'Upgrade: websocket',
	'Connection: Upgrade',
	'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
	'Sec-WebSocket-Version: 13'
];

/** Counts the application's upgrade hook, which must never run for a refused version. */
const WS_HANDLER = 'export function message() {}\n' +
	'export function upgrade() { globalThis.__httpVersionUpgrades = (globalThis.__httpVersionUpgrades ?? 0) + 1; return {}; }\n';

/** An HTTP/1.1 request that must go unanswered once the 400 has closed the connection. */
const AFTER = 'GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n';

/**
 * @typedef {{ statusLine: string, lines: string[], body: string }} Answer
 * @typedef {{ answers: Answer[], rest: string, closed: boolean }} Conversation
 */

/**
 * The whole responses at the front of `raw`, one per method given, and what
 * follows them.
 *
 * @param {string} raw latin1
 * @param {string[]} methods
 */
function parse(raw, methods) {
	/** @type {Answer[]} */
	const answers = [];
	let at = 0;
	while (answers.length < methods.length) {
		const end = raw.indexOf('\r\n\r\n', at);
		if (end < 0) break;
		const [statusLine, ...rest] = raw.slice(at, end).split('\r\n');
		const lines = rest.map((l) => l.toLowerCase());
		const declared = lines.find((l) => l.startsWith('content-length:'));
		const parserRefusal = !declared && lines.includes('connection: close');
		const length = declared ? Number(declared.slice(15).trim()) : parserRefusal ? raw.length - end - 4 : 0;
		const bodyless = !parserRefusal && (methods[answers.length] === 'HEAD' || statusLine.startsWith('HTTP/1.1 101'));
		const next = end + 4 + (bodyless ? 0 : length);
		if (raw.length < next) break;
		answers.push({ statusLine, lines, body: raw.slice(end + 4, next) });
		at = next;
	}
	return { answers, rest: raw.slice(at) };
}

/**
 * Writes in order, each after its delay, then everything the server sent
 * until it ended the connection or the wait ran out.
 *
 * @param {() => import('node:net').Socket} connect
 * @param {Array<[number, string]>} writes latin1
 * @param {string[]} methods one per answer expected
 * @param {Array<[number, string]>} [afterReply] writes delayed from the first response
 * @returns {Promise<Conversation>}
 */
function converse(connect, writes, methods, afterReply = []) {
	return new Promise((resolve, reject) => {
		const socket = connect();
		let raw = '';
		let done = false;
		/** @type {ReturnType<typeof setTimeout>[]} */
		const pending = [];
		const schedule = (/** @type {Array<[number, string]>} */ chunks) => {
			for (const [at, text] of chunks) {
				pending.push(setTimeout(() => {
					if (!socket.destroyed && socket.writable) socket.write(Buffer.from(text, 'latin1'));
				}, at));
			}
		};
		const finish = (/** @type {boolean} */ closed, /** @type {Error | undefined} */ error = undefined) => {
			if (done) return;
			done = true;
			clearTimeout(timer);
			for (const handle of pending) clearTimeout(handle);
			socket.destroy();
			if (error) reject(error);
			else resolve({ ...parse(raw, methods), closed });
		};
		const timer = setTimeout(() => finish(false), 2000);
		socket.once(socket instanceof tls.TLSSocket ? 'secureConnect' : 'connect', () => schedule(writes));
		// After a stalled loop a timer started on connect can write into a
		// closing socket before the client reads the refusal, resetting TCP.
		if (afterReply.length) socket.once('data', () => schedule(afterReply));
		socket.on('data', (chunk) => { raw += chunk.toString('latin1'); });
		socket.on('end', () => finish(true));
		socket.on('error', error => finish(false, error));
	});
}

/**
 * The 400, whichever door wrote it, as the only answer on a connection the
 * server ended: an HTTP/1.1 request sent after it is never answered.
 *
 * @param {Conversation} conversation
 * @param {string} label
 */
function expectRequestLine400(conversation, label) {
	const [answer] = conversation.answers;
	expect(answer?.statusLine, label).toBe('HTTP/1.1 400 Bad Request');
	expect(answer.lines, label).toEqual(['connection: close']);
	expect(answer.body, label).toBe('<h1>Bad Request</h1><hr><i>uWebSockets/20 Server</i>');
	expect(conversation.answers, label + ': nothing after it').toHaveLength(1);
	expect(conversation.rest, label + ': nothing after it').toBe('');
	expect(conversation.closed, label + ': the connection ended').toBe(true);
}

/**
 * Every request line node parses into a request in a version but 1.1, and
 * every one its parser refuses, each with what follows it on the wire.
 */
const REFUSED = /** @type {Array<[string, string]>} */ ([
	['HTTP/1.0', 'GET /api/tiny HTTP/1.0\r\n\r\n'],
	['HTTP/1.0 asking to keep the connection', 'GET /api/tiny HTTP/1.0\r\nConnection: keep-alive\r\n\r\n'],
	['HTTP/1.0 accepting chunked', 'GET /api/tiny HTTP/1.0\r\nTE: chunked\r\n\r\n'],
	['an HTTP/1.0 POST with a body', 'POST /api/tiny HTTP/1.0\r\nContent-Length: 5\r\n\r\nhello'],
	['the liveness probe in HTTP/1.0', 'GET /healthz HTTP/1.0\r\n\r\n'],
	['a built asset in HTTP/1.0', 'GET /asset.txt HTTP/1.0\r\n\r\n'],
	['the WebSocket path in HTTP/1.0', 'GET /ws HTTP/1.0\r\n\r\n'],
	['OPTIONS * in HTTP/1.0', 'OPTIONS * HTTP/1.0\r\n\r\n'],
	['a request line with no version', 'GET /\r\n\r\n'],
	['HTTP/2.0 sent as text', 'GET / HTTP/2.0\r\nHost: x\r\n\r\n'],
	['HTTP/1.2', 'GET / HTTP/1.2\r\nHost: x\r\n\r\n'],
	['a version in lower case', 'GET / http/1.1\r\nHost: x\r\n\r\n'],
	['a space after the version', 'GET / HTTP/1.1 \r\nHost: x\r\n\r\n'],
	['a request line ending in LF alone', 'GET / HTTP/1.1\nHost: x\r\n\r\n'],
	['OPTIONS * in HTTP/1.1', 'OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a target in absolute form', 'GET http://x/api/tiny HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a CONNECT target in authority form', 'CONNECT 127.0.0.1:9 HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a space inside the target', 'GET /a b HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a tab after the method', 'GET\t/ HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a tab inside the method', 'GE\tT / HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a NUL inside the method', 'G\x00T / HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a control byte inside the method', 'G\x01T / HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a byte outside ASCII inside the method', 'G\xC3\xA9T / HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a tab inside the target', 'GET /a\tb HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a control byte inside the target', 'GET /a\x01b HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a control byte ending the target', 'GET /a\x01 HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a vertical tab inside the target', 'GET /a\x0bb HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a form feed inside the target', 'GET /a\x0cb HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a target in absolute form, refused by the parser for a header', 'GET http://x/api/tiny HTTP/1.1\r\nHost: x\r\nBad Header: x\r\n\r\n'],
	['a bare LF in front of the line', '\nGET / HTTP/1.1\r\nHost: x\r\nBad Header: x\r\n\r\n'],
	['a bare LF in front of a TRACK line', '\nTRACK / HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a space in front of the method', ' GET /a HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a space in front of a HEAD', ' HEAD / HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a space in front of an HTTP/1.0 line', ' GET / HTTP/1.0\r\n\r\n'],
	['two spaces in front of the target', '  / HTTP/1.1\r\nHost: x\r\n\r\n'],
	['a space and then an asterisk', ' * HTTP/1.1\r\nHost: x\r\n\r\n'],
	['an empty method and two spaces before the version', ' /a  HTTP/1.1\r\nHost: x\r\n\r\n'],
	['OPTIONS * without a Host', 'OPTIONS * HTTP/1.1\r\n\r\n'],
	['a CONNECT in authority form without a Host', 'CONNECT x:1 HTTP/1.1\r\n\r\n'],
	['an empty method and a target ended where the head ends', ' /\r\n\r\n'],
	['an empty method and a longer target ended where the head ends', ' /abc\r\n\r\n'],
	['a target in absolute form without a Host', 'GET http://x/api/tiny HTTP/1.1\r\n\r\n']
]);

/** HTTP/1.0 requests that are wrong in some other way as well: the version is answered first. */
const REFUSED_FIRST = /** @type {Array<[string, string]>} */ ([
	['TRACE', 'TRACE / HTTP/1.0\r\n\r\n'],
	['TRACK', 'TRACK / HTTP/1.0\r\n\r\n'],
	['CONNECT', 'CONNECT 127.0.0.1:9 HTTP/1.0\r\n\r\n'],
	['PROPFIND', 'PROPFIND / HTTP/1.0\r\n\r\n'],
	['a target byte outside visible ASCII', 'GET /\x01 HTTP/1.0\r\n\r\n'],
	['a fragment in the target', 'GET /healthz#x HTTP/1.0\r\n\r\n'],
	['a header block past the limit', 'GET / HTTP/1.0\r\nX-Pad: ' + 'p'.repeat(20000) + '\r\n\r\n'],
	['a header name node refuses', 'GET / HTTP/1.0\r\nBad Header: x\r\n\r\n'],
	['a Transfer-Encoding other than chunked', 'POST /api/tiny HTTP/1.0\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n']
]);

/** @param {number} port */
const tcp = (port) => () => net.connect(port, '127.0.0.1');

/**
 * @param {() => import('node:net').Socket} connect
 * @param {string} request
 * @param {string} [method]
 */
const refusal = (connect, request, method = 'GET') => converse(connect, [[0, request]], [method, 'GET'], [[150, AFTER]]);

describe('the built runtime', () => {
	/** @type {any} */ let open;

	beforeAll(async () => {
		const payload = buildRuntime({
			replace: { WS_ENABLED: JSON.stringify(true), WS_OPTIONS: JSON.stringify(WS_OPTS) },
			wsHandlerSource: WS_HANDLER,
			files: { 'client/asset.txt': 'asset' }
		});
		open = { payload, rt: await bootRuntime(payload) };
	}, 60000);

	afterAll(async () => {
		await open?.rt.close();
		open?.payload.cleanup();
	});

	it('answers every request line the native tier does not read with 400 and ends the connection', async () => {
		for (const [label, request] of REFUSED) {
			expectRequestLine400(await refusal(tcp(open.rt.port), request), label);
		}
	});

	it('refuses a line as soon as its bytes cannot become an HTTP/1.1 one', async () => {
		expectRequestLine400(await converse(tcp(open.rt.port), [[0, 'TRACK / HTTP/1.0']], ['GET', 'GET'], [[150, '\r\n\r\n'], [300, AFTER]]), 'TRACK in HTTP/1.0, its line unended');
		// The same bytes in HTTP/1.1 can still become a line it reads: the
		// method's own answer, whichever case the method came in, and however
		// early the parser gave up on it.
		for (const writes of [
			[[0, 'TRACK / HTTP/1.1'], [150, '\r\nHost: x\r\n\r\n']],
			[[0, 'track / HTTP/1.1\r\nHost: x\r\n\r\n']],
			[[0, 'track '], [100, '/ HTTP/1.1\r\nHost: x\r\n\r\n']],
			[[0, 'track'], [100, ' / HTTP/1.1\r\nHost: x\r\n\r\n']]
		]) {
			const allowed = await converse(tcp(open.rt.port), /** @type {Array<[number, string]>} */ (writes), ['GET']);
			expect(allowed.answers[0]?.statusLine, JSON.stringify(writes)).toBe('HTTP/1.1 405 Method Not Allowed');
		}
	});

	it('applies normal request validation after leading empty lines', async () => {
		const bad = await converse(tcp(open.rt.port), [[0, '\r\nGET / HTTP/1.1\r\nHost: x\r\nBad Header: x\r\n\r\n']], ['GET']);
		expect(bad.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
		const track = await converse(tcp(open.rt.port), [[0, '\r\n\r\nTRACK / HTTP/1.1\r\nHost: x\r\n\r\n']], ['GET']);
		expect(track.answers[0]?.statusLine).toBe('HTTP/1.1 405 Method Not Allowed');
		const oldVersion = await converse(tcp(open.rt.port), [[0, '\r\n\r\nGET / HTTP/1.0\r\nBad Header: x\r\n\r\n']], ['GET']);
		expect(oldVersion.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
	});

	it('leaves an empty method followed by the target to the parser, which the native tier hands on', async () => {
		const conversation = await converse(tcp(open.rt.port), [[0, ' / HTTP/1.1\r\nHost: x\r\n\r\n']], ['GET']);
		expect(conversation.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
	});

	it('answers a forbidden method node\'s parser refuses once its head has ended: 400 without a Host, 405 with one', async () => {
		// The native tier reads the line, the Host, then the method; node gives
		// up at the method, so the rest of the head is read on here.
		for (const [writes, status] of /** @type {Array<[Array<[number, string]>, string]>} */ ([
			[[[0, 'TRACK / HTTP/1.1\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'track / HTTP/1.1\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'connect /x HTTP/1.1\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'trace / HTTP/1.1\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\n'], [100, '\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\n'], [100, 'Host: x\r\n\r\n']], 'HTTP/1.1 405 Method Not Allowed'],
			[[[0, 'TRACK / HTTP/1.1\r\nHost: x\r\n\r\n']], 'HTTP/1.1 405 Method Not Allowed'],
			[[[0, 'TRACK / HTTP/1.1\r\nHOST:x\r\n\r\n']], 'HTTP/1.1 405 Method Not Allowed'],
			[[[0, 'TRACK / HTTP/1.1\r\nHost:\r\n\r\n']], 'HTTP/1.1 405 Method Not Allowed'],
			// The head is read as the native tier reads it: a bare LF or a
			// header name that is not a token is refused at once, a Host named
			// inside another header's value is no Host.
			[[[0, 'TRACK / HTTP/1.1\r\nHost: x\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\nHost: x\n\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\nHost: x\nX-A: b\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\nHost: x\r\nBad Header: x\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\nHost: x\r\n'], [100, 'Bad Header: x\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\nX-Note: host: y\r\n\r\n']], 'HTTP/1.1 400 Bad Request'],
			[[[0, 'TRACK / HTTP/1.1\r\nHost: x\r\nX-Pad: ' + 'p'.repeat(20000) + '\r\n\r\n']], 'HTTP/1.1 431 Request Header Fields Too Large']
		])) {
			const conversation = await converse(tcp(open.rt.port), writes, ['GET']);
			expect(conversation.answers[0]?.statusLine, JSON.stringify(writes)).toBe(status);
			expect(conversation.closed, JSON.stringify(writes)).toBe(status !== 'HTTP/1.1 405 Method Not Allowed');
		}
		// A head that never ends is answered by the parser's limit.
		const overflow = await converse(tcp(open.rt.port), [[0, 'TRACK / HTTP/1.1\r\nX-Pad: ' + 'p'.repeat(20000)]], ['GET']);
		expect(overflow.answers[0]?.statusLine).toBe('HTTP/1.1 431 Request Header Fields Too Large');
	});

	it('reads a forbidden method node\'s parser refuses in its connection\'s line', async () => {
		// Behind an answer still waiting the connection closes with nothing
		// written, in one write or a later one; behind an answered request the
		// 405 follows that answer; a Host-less one gets its 400 at once.
		for (const writes of /** @type {Array<Array<[number, string]>>} */ ([
			[[0, 'GET /api/slow HTTP/1.1\r\nHost: x\r\n\r\n'], [100, 'TRACK / HTTP/1.1\r\nHost: x\r\n\r\n']],
			[[0, 'GET /api/slow HTTP/1.1\r\nHost: x\r\n\r\nTRACK / HTTP/1.1\r\nHost: x\r\n\r\n']]
		])) {
			const closed = await converse(tcp(open.rt.port), writes, ['GET']);
			expect(closed.answers, JSON.stringify(writes)).toEqual([]);
			expect(closed.rest, JSON.stringify(writes)).toBe('');
			expect(closed.closed, JSON.stringify(writes)).toBe(true);
		}
		const after = await converse(tcp(open.rt.port), [[0, 'GET /api/tiny HTTP/1.1\r\nHost: x\r\n\r\nTRACK / HTTP/1.1\r\nHost: x\r\n\r\n']], ['GET', 'GET']);
		expect(after.answers.map((a) => a.statusLine)).toEqual(['HTTP/1.1 200 OK', 'HTTP/1.1 405 Method Not Allowed']);
		expect(after.closed).toBe(false);
		const hostless = await converse(tcp(open.rt.port), [[0, 'GET /api/slow HTTP/1.1\r\nHost: x\r\n\r\n'], [100, 'TRACK / HTTP/1.1\r\n\r\n']], ['GET']);
		expect(hostless.answers.map((a) => a.statusLine)).toEqual(['HTTP/1.1 400 Bad Request']);
		expect(hostless.closed).toBe(true);
	});

	it('holds unreadable CR lines and routes DEL bytes through target and method checks', async () => {
		// A CR before the version leaves the request unread. DEL reaches
		// the normal method and target gates.
		for (const request of [
			'G\rT / HTTP/1.1\r\nHost: x\r\n\r\n',
			'GET /a\rb HTTP/1.1\r\nHost: x\r\n\r\n',
			'GET /abc\r\nBad Header: x\r\n\r\n',
			'GETXYZ\r\n\r\n',
			' /\r\n\r\nGET /b HTTP/1.1\r\nHost: x\r\n\r\n',
			'G\x7fT / HTTP/1.1\r\nHost: x\r\n\r\n',
			'GET /a\x7fb HTTP/1.1\r\nHost: x\r\n\r\n'
		]) {
			const conversation = await converse(tcp(open.rt.port), [[0, request]], ['GET']);
			if (request.includes('\x7f')) expect(conversation.answers[0]?.statusLine, JSON.stringify(request)).toBe('HTTP/1.1 400 Bad Request');
			else { expect(conversation.answers, JSON.stringify(request)).toEqual([]); expect(conversation.closed).toBe(false); }
		}
	}, 30000);

	it('keeps the parser\'s answer for a header block that overflows inside the target', async () => {
		// The line has not ended and its target has no space after it yet, so
		// it can still become one the native tier reads.
		const conversation = await converse(tcp(open.rt.port), [[0, 'GET /' + 'a'.repeat(20000)]], ['GET']);
		expect(conversation.answers[0]?.statusLine).toBe('HTTP/1.1 431 Request Header Fields Too Large');
	});

	it('answers a CONNECT in origin form with the method\'s 405, and one without a Host with the 400', async () => {
		const conversation = await converse(tcp(open.rt.port), [[0, 'CONNECT /x HTTP/1.1\r\nHost: x\r\n\r\n']], ['GET']);
		expect(conversation.answers[0]?.statusLine).toBe('HTTP/1.1 405 Method Not Allowed');
		const hostless = await converse(tcp(open.rt.port), [[0, 'CONNECT /x HTTP/1.1\r\n\r\n']], ['GET']);
		expect(hostless.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
		expect(hostless.closed).toBe(true);
	});

	it('reads a CONNECT in its connection\'s line', async () => {
		// Behind an answer that ends the connection it goes unanswered: the
		// 400 for OPTIONS *, and the one for an HTTP/1.0 line asking to keep the
		// connection.
		for (const [label, ahead] of [['OPTIONS *', 'OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n'], ['HTTP/1.0 keep-alive', 'GET /api/tiny HTTP/1.0\r\nConnection: keep-alive\r\n\r\n']]) {
			expectRequestLine400(await refusal(tcp(open.rt.port), ahead + 'CONNECT /x HTTP/1.1\r\nHost: x\r\n\r\n'), 'CONNECT behind ' + label);
		}
		// Behind a request still waiting for its answer the connection closes
		// and neither is answered.
		const waiting = await converse(tcp(open.rt.port), [
			[0, 'GET /api/slow HTTP/1.1\r\nHost: x\r\n\r\n'],
			[100, 'CONNECT /x HTTP/1.1\r\nHost: x\r\n\r\n']
		], ['GET']);
		expect(waiting.answers).toEqual([]);
		expect(waiting.rest).toBe('');
		expect(waiting.closed).toBe(true);
		// Behind an answer that has been given it gets its own.
		const after = await converse(tcp(open.rt.port), [
			[0, 'GET /api/tiny HTTP/1.1\r\nHost: x\r\n\r\n'],
			[150, 'CONNECT /x HTTP/1.1\r\nHost: x\r\n\r\n']
		], ['GET', 'GET']);
		expect(after.answers.map((a) => a.statusLine)).toEqual(['HTTP/1.1 200 OK', 'HTTP/1.1 405 Method Not Allowed']);
		expect(after.closed).toBe(false);
	});

	it('neither runs the application nor observes a request for a refused line', async () => {
		const { counters } = await import(pathToFileURL(path.join(open.payload.dir, 'handler', 'state.js')).href);
		/** @type {number[]} */
		const observed = [];
		const previous = counters.httpRequestHook;
		counters.httpRequestHook = (/** @type {string} */ _method, /** @type {number} */ status) => { observed.push(status); };
		try {
			const before = /** @type {any} */ (globalThis).__renders ?? 0;
			for (const request of [
				'GET /api/counted HTTP/1.0\r\n\r\n',
				'GET http://x/api/counted HTTP/1.1\r\nHost: x\r\n\r\n',
				'GET /api/counted HTTP/1.0\r\nConnection: keep-alive\r\n\r\nGET /api/counted HTTP/1.1\r\nHost: x\r\n\r\n'
			]) {
				expectRequestLine400(await refusal(tcp(open.rt.port), request), JSON.stringify(request.slice(0, 40)));
			}
			await new Promise((r) => setTimeout(r, 200));
			expect(/** @type {any} */ (globalThis).__renders ?? 0, 'the application never ran').toBe(before);
			expect(observed, 'no refused line is observed as a request').toEqual([]);
			await converse(tcp(open.rt.port), [[0, 'GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n']], ['GET']);
			expect(observed, 'an answered request is').toEqual([200]);
		} finally {
			counters.httpRequestHook = previous;
		}
	});

	it('answers an HTTP/1.0 HEAD with the head alone, its length included', async () => {
		expectRequestLine400(await refusal(tcp(open.rt.port), 'HEAD /api/tiny HTTP/1.0\r\n\r\n', 'HEAD'), 'HEAD');
		expectRequestLine400(await refusal(tcp(open.rt.port), 'HEAD /api/tiny HTTP/1.0\r\nBad Header: x\r\n\r\n', 'HEAD'), 'HEAD refused by the parser');
	});

	it('answers the version before the method, the target, the headers and the framing', async () => {
		for (const [label, request] of REFUSED_FIRST) {
			expectRequestLine400(await refusal(tcp(open.rt.port), request), label);
		}
	});

	it('refuses an HTTP/1.0 handshake without running the upgrade hook', async () => {
		const before = /** @type {any} */ (globalThis).__httpVersionUpgrades ?? 0;
		expectRequestLine400(await refusal(tcp(open.rt.port), ['GET /ws HTTP/1.0', 'Host: x', ...HANDSHAKE].join('\r\n') + '\r\n\r\n'), 'handshake');
		expect(/** @type {any} */ (globalThis).__httpVersionUpgrades ?? 0, 'the hook never ran').toBe(before);
		// The same handshake in HTTP/1.1 opens, and runs the hook once.
		const opened = await converse(tcp(open.rt.port), [[0, ['GET /ws HTTP/1.1', 'Host: x', ...HANDSHAKE].join('\r\n') + '\r\n\r\n']], ['GET']);
		expect(opened.answers[0]?.statusLine).toBe('HTTP/1.1 101 Switching Protocols');
		expect(/** @type {any} */ (globalThis).__httpVersionUpgrades).toBe(before + 1);
	});

	it('answers an HTTP/1.1 request ahead of it first once that one has its answer', async () => {
		const conversation = await converse(tcp(open.rt.port), [
			[0, 'GET /api/tiny HTTP/1.1\r\nHost: x\r\n\r\n']
		], ['GET', 'GET'], [[150, 'GET /healthz HTTP/1.0\r\n\r\n']]);
		expect(conversation.answers.map((a) => a.statusLine)).toEqual(['HTTP/1.1 200 OK', 'HTTP/1.1 400 Bad Request']);
		expect(conversation.answers[0].body).toBe('ok');
		expect(conversation.closed).toBe(true);
	});

	it('writes the 400 at once behind a request still waiting, which goes unanswered', async () => {
		// The native tier answers the line as it reads it, and the connection
		// that ends with it takes the waiting answer along: a version, a target
		// not in origin form, OPTIONS *.
		for (const behind of ['GET /healthz HTTP/1.0\r\n\r\n', 'OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n', 'GET http://x/healthz HTTP/1.1\r\nHost: x\r\n\r\n']) {
			expectRequestLine400(await refusal(tcp(open.rt.port), 'GET /api/slow HTTP/1.1\r\nHost: x\r\n\r\n' + behind), JSON.stringify(behind) + ' behind /api/slow');
		}
	});

	it('keeps the parser\'s own answer for an HTTP/1.1 request whose fault arrives in a later read', async () => {
		// The read that fails starts inside the request, so its first line is a
		// header; the request line, which named HTTP/1.1, came before it.
		const conversation = await converse(tcp(open.rt.port), [
			[0, 'GET / HTTP/1.1\r\nHost: x\r\n'],
			[150, 'Bad Header: x\r\n\r\n']
		], ['GET']);
		expect(conversation.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
		const whole = await converse(tcp(open.rt.port), [[0, 'GET / HTTP/1.1\r\nHost: x\r\nBad Header: x\r\n\r\n']], ['GET']);
		expect(whole.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
	});
});

describe('a forbidden method whose head never ends', () => {
	it('is destroyed at the server\'s headers timeout, with nothing written', async () => {
		const server = http.createServer({ requireHostHeader: false }, () => {});
		server.headersTimeout = 200;
		refuseUnparsedForbiddenMethods(server);
		await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(undefined)));
		const port = /** @type {import('node:net').AddressInfo} */ (server.address()).port;
		const started = Date.now();
		const conversation = await converse(tcp(port), [[0, 'TRACK / HTTP/1.1\r\nHost: x\r\n']], ['GET']);
		expect(conversation.answers).toEqual([]);
		expect(conversation.rest).toBe('');
		expect(conversation.closed).toBe(true);
		expect(Date.now() - started).toBeLessThan(1500);
		await new Promise((resolve) => server.close(() => resolve(undefined)));
	});
});

describe('the built runtime over TLS', () => {
	const prefix = 'SAW_HV_TLS_';
	const certs = path.join(path.dirname(fileURLToPath(import.meta.url)), 'fixtures', 'tls');
	/** @type {any} */ let secure;

	beforeAll(async () => {
		process.env[prefix + 'SSL_CERT'] = path.join(certs, 'localhost.crt');
		process.env[prefix + 'SSL_KEY'] = path.join(certs, 'localhost.key');
		process.env[prefix + 'SSL_WATCH'] = '0';
		const payload = buildRuntime({ replace: { ENV_PREFIX: JSON.stringify(prefix) } });
		secure = { payload, rt: await bootRuntime(payload) };
	}, 60000);

	afterAll(async () => {
		for (const name of ['SSL_CERT', 'SSL_KEY', 'SSL_WATCH']) delete process.env[prefix + name];
		await secure?.rt.close();
		secure?.payload.cleanup();
	});

	it('answers 400 from the request listener and from the parser alike', async () => {
		const connect = () => tls.connect({ host: '127.0.0.1', port: secure.rt.port, rejectUnauthorized: false });
		expectRequestLine400(await refusal(connect, 'GET /api/tiny HTTP/1.0\r\n\r\n'), 'HTTP/1.0');
		expectRequestLine400(await refusal(connect, 'TRACK / HTTP/1.0\r\n\r\n'), 'TRACK');
		const split = await converse(connect, [[0, 'GET / HTTP/1.1\r\nHost: x\r\n'], [150, 'Bad Header: x\r\n\r\n']], ['GET']);
		expect(split.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
	});

	it('refuses a request without a Host over TLS too', async () => {
		const connect = () => tls.connect({ host: '127.0.0.1', port: secure.rt.port, rejectUnauthorized: false });
		const hostless = await converse(connect, [[0, 'GET /api/tiny HTTP/1.1\r\n\r\n']], ['GET']);
		expect(hostless.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
		expect(hostless.closed).toBe(true);
		// The parser refusal replaces the small preceding answer still held
		// in this read's response buffer.
		const behind = await converse(connect, [[0, 'GET /api/tiny HTTP/1.1\r\nHost: x\r\n\r\nGET / HTTP/1.1\r\n\r\n']], ['GET', 'GET']);
		expect(behind.answers.map((a) => a.statusLine)).toEqual(['HTTP/1.1 400 Bad Request']);
		expect(behind.closed).toBe(true);
		// Behind a waiting answer the line writes the 400 at once and ends
		// the connection, taking the waiting answer along; node's own check
		// would queue the 400 behind it.
		const waiting = await converse(connect, [[0, 'GET /api/slow HTTP/1.1\r\nHost: x\r\n\r\nGET / HTTP/1.1\r\n\r\n']], ['GET', 'GET']);
		expect(waiting.answers.map((a) => a.statusLine)).toEqual(['HTTP/1.1 400 Bad Request']);
		expect(waiting.closed).toBe(true);
	});
});

describe('createTestServer', () => {
	/** @type {any} */ let mirror;
	let upgrades = 0;
	let adminRuns = 0;

	beforeAll(async () => {
		const { createTestServer } = await import('../src/testing.js');
		mirror = await createTestServer({
			handler: {
				upgrade: () => { upgrades++; return {}; },
				admin: () => { adminRuns++; return new Response('ok'); }
			}
		});
	});

	it('never runs the application for a refused line, nor for a request behind its 400', async () => {
		// Each refused line names the admin route with the Host it would need,
		// so only the 400 keeps the mirror from running it.
		for (const request of [
			'GET /__realtime/status HTTP/1.0\r\nHost: x\r\n\r\n',
			'GET http://x/__realtime/status HTTP/1.1\r\nHost: x\r\n\r\n',
			'GET /__realtime/status HTTP/1.0\r\nHost: x\r\nConnection: keep-alive\r\n\r\nGET /__realtime/status HTTP/1.1\r\nHost: x\r\n\r\n'
		]) {
			expectRequestLine400(await refusal(tcp(mirror.port), request), JSON.stringify(request.slice(0, 40)));
		}
		await new Promise((r) => setTimeout(r, 100));
		expect(adminRuns).toBe(0);
		// The route answers an HTTP/1.1 request, so the count sees a run.
		const served = await converse(tcp(mirror.port), [[0, 'GET /__realtime/status HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n']], ['GET']);
		expect(served.answers[0]?.statusLine).toBe('HTTP/1.1 200 OK');
		expect(adminRuns).toBe(1);
	});

	it('answers a forbidden method node\'s parser refuses once its head has ended, as production does', async () => {
		const hostless = await converse(tcp(mirror.port), [[0, 'TRACK / HTTP/1.1\r\n'], [100, '\r\n']], ['GET']);
		expect(hostless.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
		const allowed = await converse(tcp(mirror.port), [[0, 'TRACK / HTTP/1.1\r\nHost: x\r\n\r\n']], ['GET']);
		expect(allowed.answers[0]?.statusLine).toBe('HTTP/1.1 404 File Not Found');
		expect(allowed.answers[0]?.body).toBe('<html><body><h1>File Not Found</h1><hr><i>uWebSockets/20 Server</i></body></html>');
	});

	it('reads a CONNECT in its connection\'s line, as production does', async () => {
		expectRequestLine400(await refusal(tcp(mirror.port), 'OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\nCONNECT /x HTTP/1.1\r\nHost: x\r\n\r\n'), 'CONNECT behind OPTIONS *');
		const conversation = await converse(tcp(mirror.port), [[0, 'CONNECT /x HTTP/1.1\r\nHost: x\r\n\r\n']], ['GET']);
		expect(conversation.answers[0]?.statusLine).toBe('HTTP/1.1 404 File Not Found');
		expect(conversation.answers[0]?.body).toBe('<html><body><h1>File Not Found</h1><hr><i>uWebSockets/20 Server</i></body></html>');
		const hostless = await converse(tcp(mirror.port), [[0, 'CONNECT /x HTTP/1.1\r\n\r\n']], ['GET']);
		expect(hostless.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
	});

	afterAll(async () => {
		await mirror?.close();
	});

	it('answers the same 400 through every door', async () => {
		for (const [label, request] of [...REFUSED, ...REFUSED_FIRST]) {
			expectRequestLine400(await refusal(tcp(mirror.port), request), label);
		}
		expectRequestLine400(await refusal(tcp(mirror.port), 'HEAD / HTTP/1.0\r\n\r\n', 'HEAD'), 'HEAD');
	});

	it('refuses an HTTP/1.0 handshake without running the upgrade handler', async () => {
		expectRequestLine400(await refusal(tcp(mirror.port), ['GET /ws HTTP/1.0', 'Host: x', ...HANDSHAKE].join('\r\n') + '\r\n\r\n'), 'handshake');
		expect(upgrades).toBe(0);
		const opened = await converse(tcp(mirror.port), [[0, ['GET /ws HTTP/1.1', 'Host: x', ...HANDSHAKE].join('\r\n') + '\r\n\r\n']], ['GET']);
		expect(opened.answers[0]?.statusLine).toBe('HTTP/1.1 101 Switching Protocols');
		expect(upgrades).toBe(1);
	});

	it('keeps the parser\'s own answer for an HTTP/1.1 request whose fault arrives in a later read', async () => {
		const conversation = await converse(tcp(mirror.port), [[0, 'GET / HTTP/1.1\r\nHost: x\r\n'], [150, 'Bad Header: x\r\n\r\n']], ['GET']);
		expect(conversation.answers[0]?.statusLine).toBe('HTTP/1.1 400 Bad Request');
	});
});
