// A request body the app stops reading, on the BUILT runtime. The body stream
// is fed from node's request as the bytes arrive; when the app cancels it -
// `request.body.cancel()`, breaking out of `for await`, or cancelling its
// reader after a read - the bytes still on their way must be discarded, not
// pushed into a stream that is closed now. Pushing them throws inside the
// request's event listener, where nothing can catch it, and takes the process
// down. Both lanes that stream a body into the Request are driven: an SSR
// route and the authenticate hook.

import net from 'node:net';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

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
	unsafeSameOriginWithoutHostPin: false
};

// The three ways a consumer lets go of a body it has started on.
const LET_GO = `
async function letGo(mode, body) {
	if (mode === 'cancel') await body.cancel();
	else if (mode === 'break') { for await (const chunk of body) break; }
	else if (mode === 'read-cancel') { const reader = body.getReader(); await reader.read(); await reader.cancel(); }
	else if (mode === 'cancel-on-pause') { await globalThis[Symbol.for('test.body-cancel.paused')]; await body.cancel(); }
	else if (mode === 'late-cancel') { await new Promise((r) => setTimeout(r, 20)); await body.cancel(); }
}
`;

const SERVER = `
${LET_GO}
export class Server {
	constructor(manifest) { this.manifest = manifest; }
	async init() {}
	async respond(request) {
		const mode = new URL(request.url).searchParams.get('mode');
		if (mode) {
			await letGo(mode, request.body);
			return new Response('let go', { headers: { 'content-type': 'text/plain' } });
		}
		return new Response('alive', { headers: { 'content-type': 'text/plain' } });
	}
}
`;

const WS_HANDLER = `
${LET_GO}
export function message() {}
export async function authenticate({ request, headers }) {
	await letGo(headers['x-mode'], request.body);
	return {};
}
`;

/**
 * One request; resolves with the status line once a complete response has
 * arrived, or with what arrived when the server hangs up.
 *
 * @param {number} port
 * @param {string} head request line and headers, no terminator
 * @param {string} body
 * @param {number} [splitAfter] write the body in two parts, this many ms apart
 */
function exchange(port, head, body, splitAfter) {
	return new Promise((resolve, reject) => {
		const socket = net.connect(port, '127.0.0.1', () => {
			const wire = head + `\r\nHost: 127.0.0.1:${port}\r\nContent-Length: ${body.length}\r\nConnection: close\r\n\r\n`;
			if (splitAfter === undefined) {
				socket.write(wire + body);
			} else {
				socket.write(wire + body.slice(0, 1));
				setTimeout(() => socket.write(body.slice(1)), splitAfter);
			}
		});
		let raw = '';
		const timer = setTimeout(() => { socket.destroy(); reject(new Error('no answer within 5 s')); }, 5000);
		socket.on('data', (chunk) => { raw += chunk.toString('latin1'); });
		socket.on('close', () => { clearTimeout(timer); resolve(raw.split('\r\n')[0]); });
		socket.on('error', () => {});
	});
}

/** @type {any} */ let built;

// The throw this file is about lands in an event listener, which in a real
// process is an exit. vitest traps it instead, so each case also asserts that
// nothing escaped while it ran.
/** @type {unknown[]} */
const escaped = [];
/** @param {unknown} err */
const onEscaped = (err) => { escaped.push(err); };

beforeAll(async () => {
	process.on('uncaughtException', onEscaped);
	const payload = buildRuntime({
		replace: { WS_ENABLED: JSON.stringify(true), WS_OPTIONS: JSON.stringify(WS_OPTS) },
		serverSource: SERVER,
		wsHandlerSource: WS_HANDLER
	});
	built = { payload, rt: await bootRuntime(payload) };
}, 60000);

afterAll(async () => {
	process.off('uncaughtException', onEscaped);
	await built?.rt.close();
	built?.payload.cleanup();
});

describe('a body the app lets go of is discarded, and the server stays up', () => {
	for (const mode of ['cancel', 'break', 'read-cancel']) {
		for (const size of [10, 60000]) {
			for (const split of [undefined, 100]) {
				const shape = `${mode}, ${size} bytes${split === undefined ? '' : ', split'}`;

				it(`on an SSR route (${shape})`, async () => {
					const status = await exchange(built.rt.port, `POST /?mode=${mode} HTTP/1.1`, 'x'.repeat(size), split);
					expect(status).toContain('200');
					expect(await exchange(built.rt.port, 'POST /alive HTTP/1.1', '')).toContain('200');
					expect(escaped.splice(0), 'nothing escaped the request listener').toEqual([]);
				});

				it(`on the authenticate hook (${shape})`, async () => {
					const status = await exchange(
						built.rt.port,
						`POST /__ws/auth HTTP/1.1\r\nx-requested-with: XMLHttpRequest\r\nx-mode: ${mode}`,
						'x'.repeat(size),
						split
					);
					expect(status).toContain('204');
					expect(await exchange(built.rt.port, 'POST /alive HTTP/1.1', '')).toContain('200');
					expect(escaped.splice(0), 'nothing escaped the request listener').toEqual([]);
				});
			}
		}
	}
});

/**
 * The status of each response in `raw`, read one after another by its own
 * framing: a response has to start exactly where the one before it ends, so a
 * length that is off, or a body left on the wire, stops the walk short and the
 * follower's status is missing from the list.
 *
 * @param {string} raw latin1, one character per byte
 * @returns {string[]}
 */
function walkResponses(raw) {
	/** @type {string[]} */
	const statuses = [];
	let at = 0;
	while (at < raw.length) {
		const match = /^HTTP\/1\.1 (\d{3})/.exec(raw.slice(at, at + 12));
		if (!match) break;
		const end = raw.indexOf('\r\n\r\n', at);
		if (end < 0) break;
		const lines = raw.slice(at, end).toLowerCase().split('\r\n');
		statuses.push(match[1]);
		at = end + 4;
		// Chunked wins over a length, as a client reads it (RFC 9112 6.3).
		const length = lines.find((line) => line.startsWith('content-length:'));
		if (lines.includes('transfer-encoding: chunked')) {
			for (;;) {
				const eol = raw.indexOf('\r\n', at);
				if (eol < 0) return statuses;
				const sizeText = raw.slice(at, eol);
				// A size line that is not hex ends the walk rather than
				// restarting it from the top.
				if (!/^[0-9a-f]+$/i.test(sizeText)) return statuses;
				const size = parseInt(sizeText, 16);
				at = eol + 2 + (size === 0 ? 2 : size + 2);
				if (size === 0) break;
			}
		} else if (length) {
			at += Number(length.slice('content-length:'.length).trim());
		}
	}
	return statuses;
}

/**
 * A request with a body and a follower on ONE keep-alive connection; resolves
 * with the status of each response, read by its framing, once the server
 * closes. When bytesBeforeAnswer is supplied, the reply releases the rest of
 * the first body and the next request. Without it both requests are pipelined.
 *
 * @param {number} port
 * @param {string} head request line and headers, no terminator
 * @param {string} body
 * @param {{ chunked?: boolean, bytesBeforeAnswer?: number }} [opts] `chunked`
 *   sends the body undeclared, as one chunk
 * @returns {Promise<string[]>}
 */
function withFollower(port, head, body, { chunked = false, bytesBeforeAnswer } = {}) {
	return new Promise((resolve, reject) => {
		const socket = net.connect(port, '127.0.0.1', () => {
			const framing = chunked
				? 'Transfer-Encoding: chunked\r\n\r\n' + body.length.toString(16) + '\r\n'
				: `Content-Length: ${body.length}\r\n\r\n`;
			const tail = (chunked ? '\r\n0\r\n\r\n' : '') +
				`POST /alive HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n`;
			const start = head + `\r\nHost: 127.0.0.1:${port}\r\n` + framing;
			if (bytesBeforeAnswer === undefined) {
				socket.write(start + body + tail);
				return;
			}
			socket.write(start + body.slice(0, bytesBeforeAnswer));
			socket.once('data', () => socket.write(body.slice(bytesBeforeAnswer) + tail));
		});
		let raw = '';
		const timer = setTimeout(() => { socket.destroy(); reject(new Error('the server did not close within 5 s: ' + JSON.stringify(raw.slice(0, 120)))); }, 5000);
		socket.on('data', (chunk) => { raw += chunk.toString('latin1'); });
		socket.on('close', () => { clearTimeout(timer); resolve(walkResponses(raw)); });
		socket.on('error', () => {});
	});
}

const AUTH_LATE_CANCEL = 'POST /__ws/auth HTTP/1.1\r\nx-requested-with: XMLHttpRequest\r\nx-mode: late-cancel';

// The rest of a body let go of while it is still arriving is read off the
// socket and dropped, and the connection goes on to the request behind it.
describe('a body let go of after an await is drained, and the connection reaches its next request', () => {
	const big = 'y'.repeat(200000);

	it('on an SSR route', async () => {
		expect(await withFollower(built.rt.port, 'POST /?mode=late-cancel HTTP/1.1', big, { bytesBeforeAnswer: 1000 })).toEqual(['200', '200']);
		expect(escaped.splice(0), 'nothing escaped the request listener').toEqual([]);
	});

	it('refuses the remaining chunked auth body when it exceeds the budget', async () => {
		expect(await withFollower(built.rt.port, AUTH_LATE_CANCEL, big, { chunked: true })).toEqual(['413', '200']);
		expect(escaped.splice(0), 'nothing escaped the request listener').toEqual([]);
	});
});

it('resumes a paused SSR upload on cancellation and serves another request on the connection', async () => {
	const big = 'y'.repeat(200000);
	const slot = Symbol.for('test.body-cancel.paused');
	const paused = Promise.withResolvers();
	globalThis[slot] = paused.promise;
	const observePause = req => req.once('pause', paused.resolve);
	built.rt.handler.server.prependOnceListener('request', observePause);
	try {
		// Send the whole upload so the body queue fills. Issue the next request
		// only after the first answers; an earlier pipelined request has its
		// own connection-close policy when the handler is still running.
		const statuses = await withFollower(built.rt.port, 'POST /?mode=cancel-on-pause HTTP/1.1', big,
			{ bytesBeforeAnswer: big.length });
		expect(statuses).toEqual(['200', '200']);
		expect(escaped.splice(0), 'nothing escaped the request listener').toEqual([]);
	} finally {
		paused.resolve();
		delete globalThis[slot];
		built.rt.handler.server.off('request', observePause);
	}
});
