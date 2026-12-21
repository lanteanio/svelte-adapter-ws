import { gunzipSync } from 'node:zlib';
// How each HTTP lane frames what it writes, on the BUILT runtime over raw
// sockets. uWS derives a Content-Length from whatever `end()` is handed, while
// node frames a `writeHead()` that names no length as chunked; a fetch client
// reads either shape the same way, so only the wire shows which one went out.
//
// The oracle is pipelining, as in head-and-204-framing-real.test.js: a second
// request is written right behind the probe on the same connection, and its
// status line has to begin exactly where the probe's framing says the probe
// ends. A length that is off by a byte, or a chunked answer where a length was
// due, moves that boundary.

import net from 'node:net';
import tls from 'node:tls';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { setOperationalEventSink } from '../src/runtime/diagnostic.js';

const BASE_WS_OPTS = {
	maxPayloadLength: 64 * 1024,
	idleTimeout: 120,
	maxBackpressure: 1024 * 1024,
	closeOnBackpressureLimit: false,
	sendPingsAutomatically: true,
	compression: false,
	allowedOrigins: ['http://allowed.example'],
	upgradeTimeout: 5,
	upgradeRateLimit: 0,
	upgradeRateLimitWindow: 10,
	authPathRateLimit: 0,
	authPathRateLimitWindow: 60,
	allowSystemTopicSubscribe: false,
	authorizeWireSubscribe: false,
	allowNonAsciiTopics: false,
	authPathRequireOrigin: true,
	compressCredentialedResponses: false,
	unsafeSameOriginWithoutHostPin: false
};

// A download name past ASCII. node re-encodes a content-disposition stored
// after a content-length as latin1, so this header shows whether a writer
// stages it ahead of the length it sets.
const DISPOSITION_SRC = "const DISPOSITION = 'attachment; filename=\"' + String.fromCharCode(220) + 'bersicht.pdf\"';";

// Every route answers with a shape whose framing is the writer's decision,
// never the Response's own Content-Length. A route whose header node refuses
// also carries `x-app`, an ordinary header staged ahead of the refused one,
// which the 500 that answers it must not carry. Cookie headers are staged
// after the ordinary headers, independent of their Headers iteration order.
// `vary` keeps the request-dedup leader from buffering the streamed body into
// one chunk.
const SERVER = `
${DISPOSITION_SRC}
export class Server {
	constructor(manifest) { this.manifest = manifest; }
	async init() {}
	async respond(request) {
		const p = new URL(request.url).pathname;
		const text = { 'content-type': 'text/plain' };
		// The writer does not read ahead of an event stream, so its first chunks
		// go out before the next one is seen.
		const live = { 'content-type': 'text/event-stream' };
		if (p === '/empty-stream') {
			return new Response(new ReadableStream({ start(c) { c.close(); } }), { headers: text });
		}
		if (p === '/misdeclared') {
			return new Response('twelve bytes', { headers: { ...text, 'content-length': '999' } });
		}
		if (p === '/streamed') {
			const enc = new TextEncoder();
			const body = new ReadableStream({
				async start(c) {
					c.enqueue(enc.encode('first|'));
					await new Promise((r) => setTimeout(r, 30));
					c.enqueue(enc.encode('second'));
					c.close();
				}
			});
			return new Response(body, { headers: { ...text, 'content-length': '12', vary: 'accept-language' } });
		}
		if (p === '/declared-bodyless') return new Response(null, { headers: { 'content-length': '12' } });
		if (p === '/declared-304') return new Response(null, { status: 304, headers: { 'content-length': '12' } });
		if (p === '/declared-204') return new Response(null, { status: 204, headers: { 'content-length': '0' } });
		if (p === '/refused-gzip') return new Response('<html>' + 'g'.repeat(4096) + '</html>', { headers: { 'content-type': 'text/html', 'x-app': 'leak', 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
		if (p === '/refused-header') {
			return new Response('x', { headers: { 'x-app': 'leak', 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
		}
		// A refused header in front of a body the writer never reads in full: one
		// that never ends, and one whose second chunk comes after a delay. Each
		// records whether its source was cancelled.
		if (p === '/refused-cancel') {
			globalThis.__refusedCancelled = false;
			return new Response(new ReadableStream({
				pull(c) { c.enqueue(new TextEncoder().encode('never read')); },
				cancel() { globalThis.__refusedCancelled = true; }
			}), { headers: { ...text, 'x-app': 'leak', 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
		}
		if (p === '/refused-stream') {
			globalThis.__refusedCancelled = false;
			const enc = new TextEncoder();
			return new Response(new ReadableStream({
				start(c) { c.enqueue(enc.encode('first|')); },
				pull(c) {
					return new Promise((r) => setTimeout(() => {
						try { c.enqueue(enc.encode('later')); } catch { /* cancelled */ }
						r(undefined);
					}, 200));
				},
				cancel() { globalThis.__refusedCancelled = true; }
			}), { headers: { ...text, 'x-app': 'leak', 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
		}
		if (p === '/refused-cancel-state') return new Response(String(globalThis.__refusedCancelled), { headers: text });
		if (p === '/refused-empty-stream') {
			return new Response(new ReadableStream({ start(c) { c.close(); } }), { headers: { ...text, 'x-app': 'leak', 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
		}
		// A slow render with a refused header, which concurrent anonymous GETs share.
		if (p === '/refused-shared') {
			globalThis.__refusedRenders = (globalThis.__refusedRenders || 0) + 1;
			const shared = { ...text, 'cache-control': 'public' };
			if (globalThis.__refusedRenders === 1) return new Response('warm', { headers: shared });
			await new Promise((r) => setTimeout(r, 150));
			return new Response('x', { headers: { ...shared, 'x-app': 'leak', 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
		}
		if (p === '/public-to-private') {
			const gate = globalThis.__fafPublicToPrivate;
			gate.count++;
			if (gate.count === 1) return new Response('warm', { headers: { 'cache-control': 'public' } });
			if (gate.count === 2) {
				return new Response(new ReadableStream({
					start(c) {
						gate.release = () => { gate.release = undefined; c.enqueue(new TextEncoder().encode('leader')); c.close(); };
					}
				}), { headers: { 'cache-control': 'private' } });
			}
			return new Response('follower', { headers: { 'cache-control': 'private' } });
		}
		if (p === '/refused-renders') return new Response(String(globalThis.__refusedRenders || 0), { headers: text });
		if (p === '/locked') {
			const consumed = new Response('consumed');
			await consumed.text();
			return consumed;
		}
		if (p === '/relayed-te') {
			// A Response relayed from fetch() keeps the upstream's framing header.
			return new Response('upstream body', { headers: { ...text, 'transfer-encoding': 'chunked' } });
		}
		if (p === '/string-chunk') {
			return new Response(new ReadableStream({ start(c) { c.enqueue('hello'); c.close(); } }), { headers: text });
		}
		if (p === '/buffer-chunk') {
			return new Response(new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode('bytes').buffer); c.close(); } }), { headers: text });
		}
		if (p === '/vary-merge') {
			return new Response('<html>' + 'v'.repeat(4096) + '</html>', { headers: { 'content-type': 'text/html', vary: 'Accept-Language' } });
		}
		if (p === '/head-cancel') {
			globalThis.__headCancelled = false;
			return new Response(new ReadableStream({
				pull(c) { c.enqueue(new TextEncoder().encode('never read')); },
				cancel() { globalThis.__headCancelled = true; }
			}), { headers: text });
		}
		if (p === '/head-cancel-state') return new Response(String(globalThis.__headCancelled), { headers: text });
		if (p === '/status-error') return Response.error();
		if (p === '/wide-header') {
			return new Response('x', { headers: { ...text, 'x-note': String.fromCharCode(99, 97, 102, 233), 'content-disposition': DISPOSITION } });
		}
		if (p === '/bad-cookie') {
			return new Response('x', { headers: { ...text, 'x-app': 'leak', 'set-cookie': 'a=' + String.fromCharCode(127) } });
		}
		if (p === '/string-big') {
			const page = '<html>' + 's'.repeat(4096) + '</html>';
			return new Response(new ReadableStream({ start(c) { c.enqueue(page); c.close(); } }), { headers: { 'content-type': 'text/html' } });
		}
		if (p === '/multibyte-chunk') {
			return new Response(new ReadableStream({ start(c) { c.enqueue('héllo €😀'); c.close(); } }), { headers: text });
		}
		if (p === '/view-chunk') {
			// A DataView and a wider typed array, each over an offset into a
			// larger buffer: only the bytes the view spans may go out.
			const bytes = new TextEncoder().encode('ABCDEFGHIJKL');
			return new Response(new ReadableStream({
				start(c) {
					c.enqueue(new DataView(bytes.buffer, 2, 4));
					c.enqueue(new Uint16Array(bytes.buffer, 6, 2));
					c.close();
				}
			}), { headers: text });
		}
		if (p === '/streamed-mixed') {
			// The chunks after the first reach the streaming path, each a
			// different shape of the same kind of content.
			const bytes = new TextEncoder().encode('xxd|yy');
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(new TextEncoder().encode('a|'));
					await new Promise((r) => setTimeout(r, 30));
					c.enqueue('b€|');
					c.enqueue(new TextEncoder().encode('c|').buffer);
					c.enqueue(new DataView(bytes.buffer, 2, 2));
					c.close();
				}
			}), { headers: text });
		}
		if (p === '/string-stream-big') {
			// Past the dedup sharing cap and the read-ahead limit in string
			// chunks: both have to count them to stop holding the body.
			const piece = 'x'.repeat(16 * 1024);
			let sent = 0;
			return new Response(new ReadableStream({
				pull(c) {
					if (sent === 80) { c.close(); return; }
					sent += 1;
					c.enqueue(piece);
				}
			}), { headers: text });
		}
		if (p === '/declared-past-cap') {
			// A first chunk and then nothing, ever: only the lane that trusts
			// the declared length can answer a HEAD for it.
			return new Response(new ReadableStream({
				start(c) { c.enqueue(new TextEncoder().encode('tiny body')); },
				pull() { return new Promise(() => {}); }
			}), { headers: { ...text, 'content-length': '700000' } });
		}
		if (p === '/trailer') return new Response('hello', { headers: { ...text, trailer: 'x-foo' } });
		if (p === '/trailer-204') return new Response(null, { status: 204, headers: { trailer: 'x-foo' } });
		if (p === '/trailer-stream') {
			const enc = new TextEncoder();
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(enc.encode('one|'));
					await new Promise((r) => setTimeout(r, 30));
					c.enqueue(enc.encode('two'));
					c.close();
				}
			}), { headers: { ...text, trailer: 'x-foo' } });
		}
		if (p === '/refuse-mid') {
			// A second chunk the writer cannot send: the source is still open,
			// so the writer has to cancel it.
			const enc = new TextEncoder();
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(enc.encode('part1|'));
					await new Promise((r) => setTimeout(r, 30));
					c.enqueue(42);
				},
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: text });
		}
		if (p === '/late-end') {
			// One chunk, then the end well after it: a single-chunk body.
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(new TextEncoder().encode('hello'));
					await new Promise((r) => setTimeout(r, 50));
					c.close();
				}
			}), { headers: text });
		}
		if (p === '/held-second') {
			return new Response(new ReadableStream({
				start(c) {
					c.enqueue(new TextEncoder().encode('one|'));
					globalThis.__fafReleaseSecond = () => {
						c.enqueue(new TextEncoder().encode('two'));
						c.close();
					};
				}
			}), { headers: text });
		}
		if (p === '/late-second') {
			const enc = new TextEncoder();
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(enc.encode('one|'));
					await new Promise((r) => setTimeout(r, 200));
					c.enqueue(enc.encode('two'));
					c.close();
				}
			}), { headers: text });
		}
		if (p === '/refuse-third' || p === '/fail-third' || p === '/big-first-refuse-third') {
			// Two chunks and then, in the request's own turn, a value that is not
			// a chunk or a failed read. The big variant's first chunk is larger
			// than the socket's buffer holds before it reports backpressure.
			const enc = new TextEncoder();
			let pulls = 0;
			return new Response(new ReadableStream({
				pull(c) {
					pulls++;
					if (pulls === 1) c.enqueue(enc.encode(p === '/big-first-refuse-third' ? 'a'.repeat(20 * 1024) : 'part1|'));
					else if (pulls === 2) c.enqueue(enc.encode('part2|'));
					else if (p === '/fail-third') c.error(new Error('source failed'));
					else c.enqueue(42);
				},
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: live });
		}
		if (p === '/tick-fail-third') {
			// A node stream's shape: each chunk arrives through process.nextTick,
			// which the native tier runs in the request's own turn.
			const enc = new TextEncoder();
			let pulls = 0;
			return new Response(new ReadableStream({
				pull(c) {
					pulls++;
					return new Promise((r) => process.nextTick(() => {
						if (pulls === 1) c.enqueue(enc.encode('part1|'));
						else if (pulls === 2) c.enqueue(enc.encode('part2|'));
						else c.error(new Error('source failed'));
						r(undefined);
					}));
				}
			}), { headers: live });
		}
		if (p === '/big-third-refuse-fourth') {
			// The third chunk fills the socket's buffer past its mark while the
			// turn's cork holds it; the fourth, in the same turn, is no chunk.
			const enc = new TextEncoder();
			let pulls = 0;
			return new Response(new ReadableStream({
				pull(c) {
					pulls++;
					if (pulls === 1) c.enqueue(enc.encode('part1|'));
					else if (pulls === 2) c.enqueue(enc.encode('part2|'));
					else if (pulls === 3) c.enqueue(enc.encode('a'.repeat(20 * 1024)));
					else c.enqueue(42);
				},
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: live });
		}
		if (p.startsWith('/refuse-third-after/')) {
			// A first chunk of the named size, then part2, then a value that is
			// no chunk, all in the request's own turn.
			const enc = new TextEncoder();
			const size = Number(p.slice('/refuse-third-after/'.length));
			let pulls = 0;
			return new Response(new ReadableStream({
				pull(c) {
					pulls++;
					if (pulls === 1) c.enqueue(enc.encode('a'.repeat(size)));
					else if (pulls === 2) c.enqueue(enc.encode('part2|'));
					else c.enqueue(42);
				},
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: live });
		}
		if (p.startsWith('/refuse-second-after/')) {
			// A first chunk of the named size, then a value that is no chunk, in
			// the request's own turn.
			const enc = new TextEncoder();
			const size = Number(p.slice('/refuse-second-after/'.length));
			return new Response(new ReadableStream({
				start(c) { c.enqueue(enc.encode('a'.repeat(size))); c.enqueue(42); },
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: text });
		}
		if (p === '/timer-fail-third') {
			// Two chunks at once, the second after more than a millisecond of
			// work, then a read that fails from a timer already due by then.
			const enc = new TextEncoder();
			let pulls = 0;
			/** @type {Promise<void>} */ let due;
			return new Response(new ReadableStream({
				pull(c) {
					pulls++;
					if (pulls === 1) { due = new Promise((r) => setTimeout(r, 0)); c.enqueue(enc.encode('part1|')); }
					else if (pulls === 2) { const until = Date.now() + 3; while (Date.now() < until) { /* the turn outlasts the timer */ } c.enqueue(enc.encode('part2|')); }
					else return due.then(() => c.error(new Error('source failed')));
				}
			}), { headers: live });
		}
		if (p === '/endless-sync') {
			// A source that always has the next 64 KB ready, 200 MB of it.
			const block = new Uint8Array(64 * 1024).fill(104);
			globalThis.__fafEndlessPulls = 0;
			return new Response(new ReadableStream({
				pull(c) {
					globalThis.__fafEndlessPulls++;
					if (globalThis.__fafEndlessPulls > 3200) c.close();
					else c.enqueue(block);
				}
			}), { headers: text });
		}
		if (p === '/refuse-second-now') {
			// A second chunk the writer cannot send, in the request's own turn.
			const enc = new TextEncoder();
			return new Response(new ReadableStream({
				start(c) { c.enqueue(enc.encode('part1|')); c.enqueue(42); },
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: text });
		}
		if (p === '/first-late-fail-third' || p === '/first-late-refuse-third') {
			// The first chunk comes in a later turn; the second and the failure
			// follow it in that turn.
			const enc = new TextEncoder();
			let pulls = 0;
			return new Response(new ReadableStream({
				pull(c) {
					pulls++;
					if (pulls === 1) return new Promise((r) => setTimeout(() => { c.enqueue(enc.encode('part1|')); r(undefined); }, 30));
					if (pulls === 2) c.enqueue(enc.encode('part2|'));
					else if (p === '/first-late-fail-third') c.error(new Error('source failed'));
					else c.enqueue(42);
				},
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: live });
		}
		if (p === '/undefined-then-refused-late') {
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(undefined);
					await new Promise((r) => setTimeout(r, 30));
					c.enqueue(42);
				},
				cancel() { globalThis.__fafRefuseCancelled = true; }
			}), { headers: text });
		}
		if (p === '/undefined-single') {
			return new Response(new ReadableStream({ start(c) { c.enqueue(undefined); c.close(); } }), { headers: text });
		}
		if (p === '/undefined-stream' || p === '/undefined-first-stream' || p === '/undefined-third') {
			const enc = new TextEncoder();
			return new Response(new ReadableStream({
				start(c) {
					if (p === '/undefined-first-stream') c.enqueue(undefined);
					c.enqueue(enc.encode('u1|'));
					if (p === '/undefined-stream') c.enqueue(undefined);
					if (p === '/undefined-third') c.enqueue(enc.encode('u2|'));
					if (p === '/undefined-third') c.enqueue(undefined);
					c.enqueue(enc.encode('u3'));
					c.close();
				}
			}), { headers: live });
		}
		if (p === '/sab-single') {
			const shared = new SharedArrayBuffer(3);
			new Uint8Array(shared).set(new TextEncoder().encode('sab'));
			return new Response(new ReadableStream({ start(c) { c.enqueue(shared); c.close(); } }), { headers: text });
		}
		if (p === '/late-fail') {
			// One chunk, then a read that fails well after it.
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(new TextEncoder().encode('shell|'));
					await new Promise((r) => setTimeout(r, 50));
					c.error(new Error('late failure'));
				}
			}), { headers: text });
		}
		if (p === '/huge') {
			// Larger than the loopback can hold while its client is not reading,
			// so its response keeps the connection and the next one waits behind it.
			return new Response('h'.repeat(32 * 1024 * 1024), { headers: text });
		}
		if (p === '/fail-mid') {
			const enc = new TextEncoder();
			return new Response(new ReadableStream({
				async start(c) {
					c.enqueue(enc.encode('part1|'));
					await new Promise((r) => setTimeout(r, 30));
					c.enqueue(enc.encode('part2|'));
					await new Promise((r) => setTimeout(r, 30));
					c.error(new Error('source failed'));
				}
			}), { headers: { ...text, 'content-length': '18' } });
		}
		if (p === '/one-string-past-cap') {
			const page = '<html>' + 'b'.repeat(600 * 1024) + '</html>';
			return new Response(new ReadableStream({ start(c) { c.enqueue(page); c.close(); } }), { headers: { 'content-type': 'text/html' } });
		}
		if (p === '/slow-string') {
			await new Promise((r) => setTimeout(r, 200));
			const page = '<html>' + 's'.repeat(4096) + '</html>';
			return new Response(new ReadableStream({ start(c) { c.enqueue(page); c.close(); } }), { headers: { 'content-type': 'text/html' } });
		}
		if (p === '/long-body') {
			// 2 MiB, well past the dedup sharing cap. Finite, so a writer that
			// reads it all instead of cancelling ends rather than hangs.
			globalThis.__longBodyCancelled = false;
			const piece = new Uint8Array(64 * 1024);
			let sent = 0;
			return new Response(new ReadableStream({
				pull(c) {
					if (sent === 32) { c.close(); return; }
					sent += 1;
					c.enqueue(piece);
				},
				cancel() { globalThis.__longBodyCancelled = true; }
			}), { headers: text });
		}
		if (p === '/long-body-state') return new Response(String(globalThis.__longBodyCancelled), { headers: text });
		if (p === '/slow-shared') {
			await new Promise((r) => setTimeout(r, 200));
			return new Response('shared body', { headers: text });
		}
		return new Response('ok', { headers: text });
	}
}
`;

const WS_HANDLER = `
${DISPOSITION_SRC}
export function message() {}
export function authenticate({ headers, cookies }) {
	const mode = headers['x-mode'];
	if (mode === 'wide-cookie-error') {
		// A wide cookie set, then a Response node cannot write a status for:
		// the 500 that answers it carries none of the hook's headers.
		cookies.set('caf' + String.fromCharCode(233), 'v', { path: '/' });
		return Response.error();
	}
	if (mode === 'wide-cookie') {
		// A cookie name past U+00FF, which goes out as its UTF-8 bytes.
		cookies.set(String.fromCharCode(256), 'v', { path: '/' });
		return undefined;
	}
	if (mode === 'wide-header') {
		return new Response('x', { headers: { 'content-type': 'text/plain', 'content-disposition': DISPOSITION } });
	}
	if (mode === 'expires-control') {
		// A cookie the API refuses: an expires that is no Date, whose
		// toUTCString() would carry a control character.
		cookies.set('good', 'v', { path: '/' });
		cookies.set('a', 'v', { path: '/', expires: { toUTCString: () => 'x' + String.fromCharCode(1) + 'y' } });
		return undefined;
	}
	if (mode === 'deny') return false;
	if (mode === 'throw') throw new Error('authenticate boom');
	if (mode === 'body') {
		return new Response('auth body', { headers: { 'content-type': 'text/plain', 'content-length': '999' } });
	}
	if (mode === 'declared') return new Response(null, { headers: { 'content-length': '12' } });
	if (mode === 'declared-304') return new Response(null, { status: 304, headers: { 'content-length': '12' } });
	if (mode === 'bad-204') return new Response(null, { status: 204, headers: { 'x-app': 'leak', 'x-bad': 'a' + String.fromCharCode(1) + 'b' } });
	if (mode === 'trailer') return new Response('auth trailer', { headers: { 'content-type': 'text/plain', trailer: 'x-foo' } });
	if (mode === 'relayed-te') {
		return new Response('auth relayed', { headers: { 'content-type': 'text/plain', 'transfer-encoding': 'chunked' } });
	}
	return {};
}
export function admin(request) {
	const adminPath = new URL(request.url).pathname;
	if (adminPath === '/__realtime/date-bad') return new Response('x', { headers: { date: 'Thu, 01 Jan 2026 00:00:00 GMT', 'x-bad': 'a' + String.fromCharCode(1) + 'b' } });
	if (adminPath === '/__realtime/bad-204') return new Response(null, { status: 204, headers: { 'x-bad': 'a' + String.fromCharCode(1) + 'b' } });
	if (adminPath === '/__realtime/close-bad') {
		return new Response('x', { headers: { connection: 'close', 'x-bad': 'a' + String.fromCharCode(1) + 'b' } });
	}
	if (adminPath === '/__realtime/trailer') {
		return new Response('admin trailer', { headers: { 'content-type': 'text/plain', trailer: 'x-foo' } });
	}
	if (new URL(request.url).pathname === '/__realtime/bad-header') {
		return new Response('x', { headers: { 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
	}
	if (new URL(request.url).pathname === '/__realtime/relayed-te') {
		return new Response('admin relayed', { headers: { 'content-type': 'text/plain', 'transfer-encoding': 'chunked' } });
	}
	if (adminPath === '/__realtime/empty') return new Response('', { headers: { 'content-type': 'text/plain' } });
	if (adminPath === '/__realtime/wide-header') {
		return new Response('x', { headers: { 'content-type': 'text/plain', 'x-note': String.fromCharCode(99, 97, 102, 233), 'content-disposition': DISPOSITION } });
	}
	if (adminPath === '/__realtime/empty-declared') {
		return new Response('', { headers: { 'content-type': 'text/plain', 'content-length': '5' } });
	}
	return new Response('admin', { headers: { 'content-type': 'text/plain' } });
}
`;

/**
 * Write every request on one connection, back to back, and return the whole
 * byte stream the server answers with, read through EOF.
 *
 * @param {number} port
 * @param {string[][]} requests each request as its lines, request line first;
 *   `Host` and, on the last one, `Connection: close` are added here
 * @param {string} [body] written after the FIRST request's header block
 * @returns {Promise<string>} latin1, so byte positions are string positions
 */
function pipeline(port, requests, body = '') {
	const wire = requests.map((lines, i) => {
		const out = [lines[0], `Host: 127.0.0.1:${port}`, ...lines.slice(1)];
		if (i === requests.length - 1) out.push('Connection: close');
		return out.join('\r\n') + '\r\n\r\n' + (i === 0 ? body : '');
	});
	const methods = requests.map((lines) => lines[0].slice(0, lines[0].indexOf(' ')));
	// Each request goes out once the answer ahead of it is complete, as its
	// framing tells: a request pipelined behind an answer still waiting closes
	// the connection, as on the family's native tier. An answer whose framing
	// never completes holds the next request back until the wait runs out.
	return new Promise((resolve, reject) => {
		let sent = 0;
		let buffer = '';
		const socket = net.connect(port, '127.0.0.1', () => { socket.write(wire[sent++]); });
		socket.on('data', (chunk) => {
			buffer += chunk.toString('latin1');
			if (sent < wire.length && answersComplete(buffer, methods.slice(0, sent)) === sent) socket.write(wire[sent++]);
		});
		socket.on('end', () => { clearTimeout(timer); resolve(buffer); });
		socket.on('error', reject);
		const timer = setTimeout(() => { socket.destroy(); resolve(buffer); }, 5000);
		timer.unref?.();
	});
}

/**
 * How many whole answers lead `raw`, framed by their Content-Length, their
 * chunks, or no body for a HEAD, a 204 or a 304.
 *
 * @param {string} raw latin1
 * @param {string[]} methods one per request sent
 */
function answersComplete(raw, methods) {
	let at = 0;
	let count = 0;
	while (count < methods.length) {
		const end = raw.indexOf('\r\n\r\n', at);
		if (end < 0) break;
		const head = raw.slice(at, end).split('\r\n');
		const status = head[0].slice(9, 12);
		const lines = head.slice(1).map((l) => l.toLowerCase());
		let next = end + 4;
		if (methods[count] !== 'HEAD' && status !== '204' && status !== '304') {
			const length = lines.find((l) => l.startsWith('content-length:'));
			if (lines.some((l) => l.startsWith('transfer-encoding:') && l.includes('chunked'))) {
				const last = raw.indexOf('\r\n0\r\n\r\n', next - 2);
				if (last < 0) break;
				next = last + 7;
			} else if (length !== undefined) {
				next += Number(length.slice(15).trim());
				if (raw.length < next) break;
			}
		}
		count++;
		at = next;
	}
	return count;
}

/** @param {string} raw */
function splitFirst(raw) {
	const at = raw.indexOf('\r\n\r\n');
	expect(at, 'a complete header block; got: ' + JSON.stringify(raw.slice(0, 200))).toBeGreaterThan(0);
	const lines = raw.slice(0, at).split('\r\n');
	return { status: lines[0], lines: lines.slice(1), rest: raw.slice(at + 4) };
}

/**
 * @param {string[]} lines
 * @param {string} name
 */
const header = (lines, name) => lines
	.filter((line) => line.toLowerCase().startsWith(name + ':'))
	.map((line) => line.slice(name.length + 1).trim());

/**
 * One request on its own socket: what arrived, and how the socket ended.
 * @param {(onConnect: () => void) => import('node:net').Socket} open
 * @param {string[]} lines the request head
 * @returns {Promise<{ buffer: string, how: string }>}
 */
function exchange(open, lines) {
	return new Promise((resolve) => {
		const socket = open(() => { socket.write(lines.join('\r\n') + '\r\n\r\n'); });
		let buffer = '';
		let how = 'timeout';
		socket.on('data', (chunk) => { buffer += chunk.toString('latin1'); });
		socket.on('end', () => { if (how === 'timeout') how = 'end'; });
		socket.on('error', (err) => { how = 'error ' + /** @type {any} */ (err).code; });
		socket.on('close', () => { clearTimeout(timer); resolve({ buffer, how }); });
		const timer = setTimeout(() => { socket.destroy(); resolve({ buffer, how }); }, 5000);
	});
}

const FOLLOWER = 'the next response begins where the framing says this one ends; got: ';

/**
 * A length-framed answer: exactly one Content-Length, no Transfer-Encoding,
 * the body is that many bytes, and the pipelined follower starts right after.
 *
 * @param {string} raw
 * @param {{ status: string, body: string }} expected
 */
function expectLengthFramed(raw, { status, body }) {
	const first = splitFirst(raw);
	expect(first.status).toContain(status);
	expect(header(first.lines, 'transfer-encoding')).toEqual([]);
	// `raw` is latin1, one character per byte, so the body is cut by its byte
	// length and decoded back before it is compared.
	const bytes = Buffer.byteLength(body);
	expect(header(first.lines, 'content-length')).toEqual([String(bytes)]);
	expect(Buffer.from(first.rest.slice(0, bytes), 'latin1').toString('utf8')).toBe(body);
	const next = first.rest.slice(bytes);
	expect(next.startsWith('HTTP/1.1 200'), FOLLOWER + JSON.stringify(next.slice(0, 40))).toBe(true);
	return first;
}

/**
 * The same framing check for a body the test cannot spell in advance: the
 * length the answer declares is read back, and the follower must begin exactly
 * that many bytes past the header terminator.
 *
 * @param {string} raw
 * @param {string} status
 * @returns {string} the body
 */
function readLengthFramed(raw, status) {
	const first = splitFirst(raw);
	expect(first.status).toContain(status);
	expect(header(first.lines, 'transfer-encoding')).toEqual([]);
	const lengths = header(first.lines, 'content-length');
	expect(lengths).toHaveLength(1);
	const length = Number(lengths[0]);
	const next = first.rest.slice(length);
	expect(next.startsWith('HTTP/1.1 200'), FOLLOWER + JSON.stringify(next.slice(0, 40))).toBe(true);
	return first.rest.slice(0, length);
}

/**
 * A bodyless answer: the Content-Length named (or none), no Transfer-Encoding,
 * and the follower starts right at the header terminator.
 *
 * @param {string} raw
 * @param {{ status: string, length: number | null }} expected
 */
function expectBodyless(raw, { status, length }) {
	const first = splitFirst(raw);
	expect(first.status).toContain(status);
	expect(header(first.lines, 'transfer-encoding')).toEqual([]);
	expect(header(first.lines, 'content-length')).toEqual(length === null ? [] : [String(length)]);
	expect(first.rest.startsWith('HTTP/1.1 200'), FOLLOWER + JSON.stringify(first.rest.slice(0, 40))).toBe(true);
	return first;
}

/**
 * A chunked answer: no Content-Length, the decoded body, and the follower
 * right after the terminating chunk. Decoded as bytes, so a multi-byte body
 * compares as the text it carries.
 *
 * @param {string} raw
 * @param {string} status
 * @returns {string} the decoded body
 */
function readChunked(raw, status) {
	const first = splitFirst(raw);
	expect(first.status).toContain(status);
	expect(header(first.lines, 'content-length')).toEqual([]);
	expect(header(first.lines, 'transfer-encoding')).toEqual(['chunked']);
	let at = 0;
	/** @type {Buffer[]} */
	const parts = [];
	for (;;) {
		const eol = first.rest.indexOf('\r\n', at);
		expect(eol, 'a chunk size line').toBeGreaterThan(-1);
		const size = parseInt(first.rest.slice(at, eol), 16);
		at = eol + 2;
		if (size === 0) { at += 2; break; }
		parts.push(Buffer.from(first.rest.slice(at, at + size), 'latin1'));
		at += size + 2;
	}
	const next = first.rest.slice(at);
	expect(next.startsWith('HTTP/1.1 200'), FOLLOWER + JSON.stringify(next.slice(0, 40))).toBe(true);
	return Buffer.concat(parts).toString('utf8');
}

const OK = ['GET /ok HTTP/1.1'];

/**
 * Run `fn` and return what it resolved with, and the page lane's failure
 * events emitted meanwhile.
 *
 * @template T
 * @param {() => Promise<T>} fn
 * @returns {Promise<{ result: T, failures: any[] }>}
 */
async function withSsrFailures(fn) {
	/** @type {any[]} */
	const events = [];
	const dispose = setOperationalEventSink((record) => { events.push(record); });
	try {
		const result = await fn();
		return { result, failures: events.filter((record) => record.event === 'runtime.ssr.failed') };
	} finally {
		dispose();
	}
}

/**
 * The length-framed 500 the page lane answers a failure with, and its one
 * failure event, which names the request id the answer carries.
 *
 * @param {string} raw
 * @param {any[]} failures
 */
function expectPageFailure(raw, failures) {
	const first = expectLengthFramed(raw, { status: '500', body: 'Internal Server Error' });
	const ids = header(first.lines, 'x-request-id');
	expect(ids).toHaveLength(1);
	expect(failures.map((record) => record.attributes?.requestId)).toEqual(ids);
	expect(header(first.lines, 'x-app'), 'the 500 carries none of the Response\'s headers').toEqual([]);
	return first;
}
const AUTH = (...extra) => ['POST /__ws/auth HTTP/1.1', 'x-requested-with: XMLHttpRequest', 'Content-Length: 0', ...extra];

// A waiting-room renderer whose one header node refuses to write, on a URL
// carrying `wide` one past U+00FF, which goes out as its UTF-8 bytes, and on
// one carrying `lone` a lone surrogate, which goes out as its three bytes.
const BAD_RENDERER = `
export default function renderer(context) {
	if (String(context && context.request && context.request.url).includes('lone')) {
		return {
			body: '<!doctype html><html lang="en" dir="ltr"><head><title>Hold</title></head>' +
				'<body><main><h1>Hold</h1><p role="status" aria-live="polite">wait</p>' +
				'<form method="get"><button type="submit">Retry</button></form></main></body></html>',
			lang: 'en',
			dir: 'ltr',
			headers: { 'x-note': 'a' + String.fromCharCode(0xd800) + 'b' }
		};
	}
	if (String(context && context.request && context.request.url).includes('wide')) {
		return {
			body: '<!doctype html><html lang="en" dir="ltr"><head><title>Hold</title></head>' +
				'<body><main><h1>Hold</h1><p role="status" aria-live="polite">wait</p>' +
				'<form method="get"><button type="submit">Retry</button></form></main></body></html>',
			lang: 'en',
			dir: 'ltr',
			headers: { 'x-note': [99, 97, 102, 233, 32, 9731].map((c) => String.fromCharCode(c)).join('') }
		};
	}
	if (String(context && context.request && context.request.url).includes('trailer')) {
		return {
			body: '<!doctype html><html lang="en" dir="ltr"><head><title>Hold</title></head>' +
				'<body><main><h1>Hold</h1><p role="status" aria-live="polite">wait</p>' +
				'<form method="get"><button type="submit">Retry</button></form></main></body></html>',
			lang: 'en',
			dir: 'ltr',
			headers: { trailer: 'x-foo' }
		};
	}
	return {
		body: '<!doctype html><html lang="en" dir="ltr"><head><title>Hold</title></head>' +
			'<body><main><h1>Hold</h1><p role="status" aria-live="polite">wait</p>' +
			'<form method="get"><button type="submit">Retry</button></form></main></body></html>',
		lang: 'en',
		dir: 'ltr',
		headers: { 'x-note': 'a' + String.fromCharCode(127) + 'b' }
	};
}
`;

/**
 * @param {Record<string, unknown>} wsOptions
 * @param {Record<string, unknown>} [extra] further build options
 */
async function boot(wsOptions, extra = {}) {
	const payload = buildRuntime({
		...extra,
		replace: {
			WS_ENABLED: JSON.stringify(true),
			WS_OPTIONS: JSON.stringify({ ...BASE_WS_OPTS, ...wsOptions })
		},
		serverSource: SERVER,
		wsHandlerSource: WS_HANDLER
	});
	const rt = await bootRuntime(payload);
	return { payload, rt };
}

/** @type {any} */ let open;
/** @type {any} */ let limited;
/** @type {any} */ let siege;
/** @type {any} */ let waiting;

beforeAll(async () => {
	open = await boot({
		adminPath: '/__realtime',
		adminAuthAcknowledged: true,
		upgradeAdmission: { maxConcurrent: 10, waitingRoom: { admitCheckPath: '/__admit-check' } }
	});
	limited = await boot({ authPathRateLimit: 1 });
	waiting = await boot(
		{ upgradeAdmission: { maxConcurrent: 1, waitingRoom: { renderer: './renderer.js' } } },
		{ waitingRoomRendererSource: BAD_RENDERER }
	);
	siege = await boot({
		protection: 'siege',
		upgradeAdmission: { maxConcurrent: 10, waitingRoom: { admitCheckPath: '/__admit-check' } }
	});
}, 60000);

afterAll(async () => {
	for (const built of [open, limited, siege, waiting]) {
		await built?.rt.close();
		built?.payload.cleanup();
	}
});

describe('SSR response framing', () => {
	it('closes a response whose body ends before the declared length', async () => {
		const answer = await exchange(
			(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
			['GET /misdeclared HTTP/1.1', 'Host: 127.0.0.1']
		);
		const first = splitFirst(answer.buffer);
		expect(first.status).toBe('HTTP/1.1 200 OK');
		expect(header(first.lines, 'content-length')).toEqual(['999']);
		expect(header(first.lines, 'transfer-encoding')).toEqual([]);
		expect(first.rest).toBe('twelve bytes');
		expect(answer.how).toBe('end');
	});

	it('writes an empty stream as a zero length', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /empty-stream HTTP/1.1'], OK]), {
			status: '200',
			body: ''
		});
	});

	it('preserves a declared length across asynchronous chunks', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /streamed HTTP/1.1'], OK]), {
			status: '200',
			body: 'first|second'
		});
	});

	it('names zero for a bodyless GET that declared a length, and the declared length for its HEAD', async () => {
		expectBodyless(await pipeline(open.rt.port, [['GET /declared-bodyless HTTP/1.1'], OK]), {
			status: '200',
			length: 0
		});
		expectBodyless(await pipeline(open.rt.port, [['HEAD /declared-bodyless HTTP/1.1'], OK]), {
			status: '200',
			length: 12
		});
	});

	it('keeps a declared length on a 304 and drops one from a 204', async () => {
		expectBodyless(await pipeline(open.rt.port, [['GET /declared-304 HTTP/1.1'], OK]), {
			status: '304',
			length: 12
		});
		expectBodyless(await pipeline(open.rt.port, [['GET /declared-204 HTTP/1.1'], OK]), {
			status: '204',
			length: null
		});
	});

	it('answers a header node refuses to write with the length-framed 500, the request id and its event', async () => {
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /refused-header HTTP/1.1'], OK]));
		expectPageFailure(result, failures);
	});

	it('answers the same way on a HEAD, with the length alone, and cancels the body it never reads', async () => {
		// Credentialed, so the dedup leader does not read the body first.
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['HEAD /refused-cancel HTTP/1.1', 'Cookie: s=1'], OK]));
		const first = expectBodyless(result, { status: '500', length: 21 });
		const ids = header(first.lines, 'x-request-id');
		expect(ids).toHaveLength(1);
		expect(header(first.lines, 'x-app'), 'the 500 carries none of the Response\'s headers').toEqual([]);
		expect(failures.map((record) => record.attributes?.requestId)).toEqual(ids);
		const state = await pipeline(open.rt.port, [['GET /refused-cancel-state HTTP/1.1']]);
		expect(splitFirst(state).rest).toBe('true');
	});

	it('answers the same way on a body it would have streamed, and cancels that body', async () => {
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /refused-stream HTTP/1.1', 'Cookie: s=1'], OK]));
		expectPageFailure(result, failures);
		const state = await pipeline(open.rt.port, [['GET /refused-cancel-state HTTP/1.1']]);
		expect(splitFirst(state).rest).toBe('true');
	});

	it('discards compression and default response headers on a compressible refused page', async () => {
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /refused-gzip HTTP/1.1', 'Accept-Encoding: gzip'], OK]));
		const first = expectPageFailure(result, failures);
		expect(header(first.lines, 'content-encoding')).toEqual([]);
		expect(header(first.lines, 'x-content-type-options')).toEqual([]);
	});

	it('answers the same way on a body that turns out empty', async () => {
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /refused-empty-stream HTTP/1.1', 'Cookie: s=1'], OK]));
		expectPageFailure(result, failures);
	});

	it('answers each request sharing one render the same way, each with its own id and event', async () => {
		const renders = async () => Number(splitFirst(await pipeline(open.rt.port, [['GET /refused-renders HTTP/1.1']])).rest);
		expectLengthFramed(await pipeline(open.rt.port, [['GET /refused-shared HTTP/1.1'], OK]), { status: '200', body: 'warm' });
		const before = await renders();
		const { result, failures } = await withSsrFailures(() => Promise.all([0, 1, 2].map(() =>
			pipeline(open.rt.port, [['GET /refused-shared HTTP/1.1'], OK]))));
		const ids = result.map((raw) => {
			const first = expectLengthFramed(raw, { status: '500', body: 'Internal Server Error' });
			expect(header(first.lines, 'x-app'), 'each waiter discards the shared response headers').toEqual([]);
			return header(first.lines, 'x-request-id')[0];
		});
		expect(new Set(ids).size).toBe(3);
		expect(failures.map((record) => record.attributes?.requestId).sort()).toEqual([...ids].sort());
		expect(await renders() - before, 'one render shared by all three').toBe(1);
	});

	it('drops a Transfer-Encoding the Response carries, and frames the body by its length', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [['GET /relayed-te HTTP/1.1'], OK]), {
			status: '200',
			body: 'upstream body'
		});
		expect(header(first.lines, 'transfer-encoding')).toEqual([]);
	});

	it('lets followers render for themselves once a previously public answer turns out private', async () => {
		const gate = /** @type {{ count: number, release?: () => void }} */ ({ count: 0 });
		/** @type {any} */ (globalThis).__fafPublicToPrivate = gate;
		const ask = () => pipeline(open.rt.port, [['GET /public-to-private HTTP/1.1'], OK]);
		try {
			expectLengthFramed(await ask(), { status: '200', body: 'warm' });
			const leader = ask();
			try {
				await expect.poll(() => typeof gate.release).toBe('function');
				const received = new Promise((resolve) => open.rt.handler.server.once('request', resolve));
				const follower = ask();
				await received;
				gate.release?.();
				expectLengthFramed(await follower, { status: '200', body: 'follower' });
				expect(gate.count).toBe(3);
			} finally {
				gate.release?.();
				expectLengthFramed(await leader, { status: '200', body: 'leader' });
			}
		} finally {
			delete /** @type {any} */ (globalThis).__fafPublicToPrivate;
		}
	});

	it('writes a body enqueued as a string or an ArrayBuffer', async () => {
		// Credentialed, so the dedup leader leaves the stream to this writer.
		expectLengthFramed(await pipeline(open.rt.port, [['GET /string-chunk HTTP/1.1', 'Cookie: s=1'], OK]), {
			status: '200',
			body: 'hello'
		});
		expectLengthFramed(await pipeline(open.rt.port, [['GET /buffer-chunk HTTP/1.1', 'Cookie: s=1'], OK]), {
			status: '200',
			body: 'bytes'
		});
	});

	it('writes the bytes a view spans and a multi-byte string as UTF-8', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /view-chunk HTTP/1.1', 'Cookie: s=1'], OK]), { status: '200', body: 'CDEFGHIJ' });
		expectLengthFramed(await pipeline(open.rt.port, [['GET /multibyte-chunk HTTP/1.1', 'Cookie: s=1'], OK]), {
			status: '200',
			body: 'h\u00e9llo \u20ac\u{1F600}'
		});
	});

	it('takes a string, an ArrayBuffer and a view after the first chunk of a stream', async () => {
		const body = readChunked(await pipeline(open.rt.port, [['GET /streamed-mixed HTTP/1.1', 'Cookie: s=1'], OK]), '200');
		expect(body).toBe('a|b\u20ac|c|d|');
	});

	it('compresses a finite string body on the direct writer', async () => {
		// Uncredentialed and not a GET, so neither the BREACH rule nor the
		// dedup leader decides: only the chunk's own shape does.
		const first = splitFirst(await pipeline(open.rt.port, [
			['POST /string-big HTTP/1.1', 'Accept-Encoding: gzip', 'Content-Length: 0'],
			OK
		]));
		expect(first.status).toContain('200');
		expect(header(first.lines, 'content-encoding')).toEqual(['gzip']);
		const length = Number(header(first.lines, 'content-length')[0]);
		expect(length).toBeGreaterThan(0);
		expect(gunzipSync(Buffer.from(first.rest.slice(0, length), 'latin1')).toString()).toBe('<html>' + 's'.repeat(4096) + '</html>');
	});

	it('answers a Set-Cookie value node refuses to write with the length-framed 500, the request id and its event', async () => {
		// Credentialed, so the dedup leader leaves the Response to this writer.
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /bad-cookie HTTP/1.1', 'Cookie: s=1'], OK]));
		const first = expectPageFailure(result, failures);
		expect(header(first.lines, 'set-cookie')).toEqual([]);
	});

	it('answers a Response carrying a status node cannot write the same way', async () => {
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /status-error HTTP/1.1', 'Cookie: s=1'], OK]));
		const first = expectPageFailure(result, failures);
		expect(header(first.lines, 'content-type')).toEqual(['text/plain']);
	});

	it('drops an upstream Trailer on an answer it streams chunked', async () => {
		const raw = await pipeline(open.rt.port, [['GET /trailer-stream HTTP/1.1', 'Cookie: s=1'], OK]);
		expect(header(splitFirst(raw).lines, 'trailer')).toEqual([]);
		expect(readChunked(raw, '200')).toBe('one|two');
	});

	it('leaves the client nothing of a stream that fails in its request\'s own turn', async () => {
		// The native tier holds everything a handler writes in its turn - the
		// handler and the ticks and microtasks it queues - in one cork, and a
		// close in that turn drops it: a source that fails or hands over a
		// value that is no chunk right after the writes before it leaves the
		// client nothing, not even the status line. The big first chunk fills
		// the socket's buffer past its mark while the turn's cork holds it; a
		// writer that waited for that drain would read the refused chunk in a
		// later turn and let the first ones out. A stream that hands over each
		// chunk through process.nextTick is still in the turn, where node on
		// its own would have flushed the first chunks at the first tick.
		for (const target of ['/fail-third', '/refuse-third', '/tick-fail-third', '/refuse-third-after/16000']) {
			delete /** @type {any} */ (globalThis).__fafRefuseCancelled;
			const { result, failures } = await withSsrFailures(() => exchange(
				(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
				[`GET ${target} HTTP/1.1`, 'Host: 127.0.0.1', 'Cookie: s=1']
			));
			expect(result.buffer, target).toBe('');
			expect(result.how, target).toBe('end');
			expect(failures, target).toHaveLength(1);
			if (!target.includes('fail')) expect(/** @type {any} */ (globalThis).__fafRefuseCancelled, target + ': the source was cancelled').toBe(true);
		}
	});

	it('keeps everything the turn wrote once it has passed the native tier\'s cork buffer', async () => {
		// The native tier holds 16 KB of a turn's writes; past that it hands
		// them to the socket and corks nothing more of the turn, so a close
		// later in the turn leaves the client every byte written. The hold
		// here ends at the same size, whichever write crosses it; the exact
		// byte differs by this runtime's longer header block.
		for (const [target, sent] of [
			['/refuse-third-after/16500', ['a'.repeat(16500), 'part2|']],
			['/big-first-refuse-third', ['a'.repeat(20 * 1024), 'part2|']],
			['/big-third-refuse-fourth', ['part1|', 'part2|', 'a'.repeat(20 * 1024)]]
		]) {
			delete /** @type {any} */ (globalThis).__fafRefuseCancelled;
			const { result, failures } = await withSsrFailures(() => exchange(
				(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
				[`GET ${target} HTTP/1.1`, 'Host: 127.0.0.1', 'Cookie: s=1']
			));
			expect(header(splitFirst(result.buffer).lines, 'transfer-encoding'), target).toEqual(['chunked']);
			for (const part of sent) expect(result.buffer, target).toContain(part);
			expect(result.buffer.endsWith('0\r\n\r\n'), target + ': no terminal chunk').toBe(false);
			expect(result.how, target).toBe('end');
			expect(failures, target).toHaveLength(1);
			expect(/** @type {any} */ (globalThis).__fafRefuseCancelled, target + ': the source was cancelled').toBe(true);
		}
	});

	it('ends the turn of a request served behind an answered one before the next timers phase', async () => {
		// Handed out from the line in the check phase, the stream's first
		// writes are held; the failure comes from a timer already due, which
		// the native tier runs in a later turn, so the bytes go out first.
		const { result, failures } = await withSsrFailures(() => exchange(
			(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
			['GET /ok HTTP/1.1', 'Host: 127.0.0.1', 'Cookie: s=1', '', 'GET /timer-fail-third HTTP/1.1', 'Host: 127.0.0.1', 'Cookie: s=1']
		));
		expect(result.buffer).toContain('HTTP/1.1 200 OK\r\n');
		expect(result.buffer, 'the stream\'s bytes before the failure').toContain('part1|');
		expect(result.buffer).toContain('part2|');
		expect(result.buffer.endsWith('0\r\n\r\n'), 'no terminal chunk').toBe(false);
		expect(result.how).toBe('end');
		expect(failures).toHaveLength(1);
	});

	it('stops pulling a source whose client is not reading, in the request\'s own turn too', async () => {
		// Once the turn's hold is full the writes reach the socket, and a
		// socket that is not drained holds the writer like any other: a source
		// that always has the next chunk ready is not read to its end.
		const socket = await new Promise((resolve) => {
			const s = net.connect(open.rt.port, '127.0.0.1', () => {
				s.write('GET /endless-sync HTTP/1.1\r\nHost: 127.0.0.1\r\nCookie: s=1\r\n\r\n');
				s.pause();
				setTimeout(() => resolve(s), 1000);
			});
			s.on('error', () => {});
		});
		const pulls = /** @type {any} */ (globalThis).__fafEndlessPulls;
		socket.destroy();
		expect(pulls, 'the writer pulled').toBeGreaterThan(0);
		expect(pulls, 'the writer waited on the socket').toBeLessThan(400);
	});

	it('closes an interrupted length-framed stream after its last delivered byte', async () => {
		const { result, failures } = await withSsrFailures(() => exchange(
			(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
			['GET /fail-mid HTTP/1.1', 'Host: 127.0.0.1', 'Cookie: s=1']
		));
		const first = splitFirst(result.buffer);
		expect(first.status).toBe('HTTP/1.1 200 OK');
		expect(header(first.lines, 'content-length')).toEqual(['18']);
		expect(header(first.lines, 'transfer-encoding')).toEqual([]);
		expect(first.rest).toBe('part1|part2|');
		expect(result.how).toBe('end');
		expect(failures).toHaveLength(1);
	});

	it('cuts a chunked body that fails in a later turn after the bytes written before it, before its terminal chunk', async () => {
		// Written in a turn after the request's own, each chunk left when its
		// write did, so the client keeps every byte sent before the failure;
		// the cut leaves out the terminal chunk, and the close is a plain one.
		for (const [target, sent] of [['/first-late-fail-third', ['part1|', 'part2|']], ['/first-late-refuse-third', ['part1|', 'part2|']]]) {
			delete /** @type {any} */ (globalThis).__fafRefuseCancelled;
			const { result: chunked, failures } = await withSsrFailures(() => exchange(
				(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
				[`GET ${target} HTTP/1.1`, 'Host: 127.0.0.1', 'Cookie: s=1']
			));
			expect(header(splitFirst(chunked.buffer).lines, 'transfer-encoding'), target).toEqual(['chunked']);
			for (const part of sent) expect(chunked.buffer, target).toContain(part);
			expect(chunked.buffer.endsWith('0\r\n\r\n'), target + ': no terminal chunk').toBe(false);
			expect(chunked.how, target).toBe('end');
			expect(failures, target).toHaveLength(1);
			if (target === '/first-late-refuse-third') expect(/** @type {any} */ (globalThis).__fafRefuseCancelled, target + ': the source was cancelled').toBe(true);
		}
	});

	it('cuts after the headers and the first chunk for a second chunk it cannot send in a later turn', async () => {
		// The native tier writes the headers and the first two chunks in one
		// cork, and the refused second fails after the first two writes: in a
		// later turn the client keeps the headers and the first chunk.
		delete /** @type {any} */ (globalThis).__fafRefuseCancelled;
		const { result, failures } = await withSsrFailures(() => exchange(
			(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
			['GET /refuse-mid HTTP/1.1', 'Host: 127.0.0.1', 'Cookie: s=1']
		));
		const first = splitFirst(result.buffer);
		expect(first.status).toBe('HTTP/1.1 200 OK');
		expect(header(first.lines, 'transfer-encoding')).toEqual(['chunked']);
		expect(first.rest).toBe('6\r\npart1|\r\n');
		expect(result.how).toBe('end');
		expect(/** @type {any} */ (globalThis).__fafRefuseCancelled, 'the source was cancelled').toBe(true);
		expect(failures).toHaveLength(1);
	});

	it('refuses invalid chunks before headers and cancels the source', async () => {
		for (const target of ['/undefined-single', '/undefined-stream', '/undefined-first-stream', '/sab-single', '/refuse-second-now', '/refuse-second-after/16000', '/refuse-second-after/16500', '/undefined-then-refused-late']) {
			const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [[`GET ${target} HTTP/1.1`, 'Cookie: s=1'], OK]));
			expectPageFailure(result, failures);
		}
	});

	it('drops the buffered answer when its ready third chunk is invalid', async () => {
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /undefined-third HTTP/1.1', 'Cookie: s=1']]));
		expect(result).toBe('');
		expect(failures).toHaveLength(1);
	});

	it('keeps the ready prefix when a deferred second read fails', async () => {
		const { result, failures } = await withSsrFailures(() => pipeline(open.rt.port, [['GET /late-fail HTTP/1.1', 'Cookie: s=1']]));
		expect(splitFirst(result).status).toBe('HTTP/1.1 200 OK');
		expect(header(splitFirst(result).lines, 'transfer-encoding')).toEqual(['chunked']);
		expect(result.endsWith('0\r\n\r\n')).toBe(false);
		expect(failures).toHaveLength(1);
	});

	it('closes the connection under the answer ahead for a stream queued behind it, reporting the source\'s own failure', async () => {
		// The answer ahead is too large for the loopback while the client is
		// not reading, so the failing stream behind it holds no socket yet; the
		// native tier's close cuts the connection where the answer ahead
		// stands, and the client gets nothing of the stream behind it.
		const { result, failures } = await withSsrFailures(() => new Promise((resolve) => {
			let bytes = 0;
			let how = 'timeout';
			let tail = '';
			const socket = net.connect(open.rt.port, '127.0.0.1', () => {
				socket.write('GET /huge HTTP/1.1\r\nHost: x\r\nCookie: s=1\r\n\r\nGET /fail-third HTTP/1.1\r\nHost: x\r\nCookie: s=1\r\n\r\n');
				socket.pause();
				setTimeout(() => socket.resume(), 500);
			});
			socket.on('data', (chunk) => { bytes += chunk.length; tail = (tail + chunk.toString('latin1')).slice(-200); });
			socket.on('end', () => { how = 'end'; });
			socket.on('error', (err) => { how = 'error ' + /** @type {any} */ (err).code; });
			const started = Date.now();
			socket.on('close', () => resolve({ bytes, how, tail, ms: Date.now() - started }));
			setTimeout(() => socket.destroy(), 8000);
		}));
		const queued = /** @type {{ bytes: number, how: string, tail: string, ms: number }} */ (result);
		expect(queued.how, 'the server closed it').not.toBe('timeout');
		expect(queued.ms, 'closed as the stream failed, not at the keep-alive timeout').toBeLessThan(3000);
		expect(queued.bytes, 'the answer ahead was under way').toBeGreaterThan(0);
		expect(queued.tail, 'nothing of the stream behind it').not.toContain('HTTP/1.1 200');
		expect(queued.tail).not.toContain('part1|');
		expect(failures).toHaveLength(1);
		expect(JSON.stringify(failures[0].attributes?.error)).toContain('source failed');
	});

	it('streams a ready chunk before a deferred end on either path', async () => {
		// Credentialed, the writer reads it; anonymous, the dedup leader does.
		// Both flush the ready prefix while the next read is pending.
		for (const cookie of [['Cookie: s=1'], []]) {
			expect(readChunked(await pipeline(open.rt.port, [['GET /late-end HTTP/1.1', ...cookie], OK]), '200')).toBe('hello');
		}
	});

	it('streams the first chunk before the deferred second chunk', async () => {
		const raw = await new Promise((resolve, reject) => {
			let raw = '', released = false;
			const socket = net.connect(open.rt.port, '127.0.0.1', () => {
				socket.write('GET /held-second HTTP/1.1\r\nHost: x\r\nCookie: s=1\r\nConnection: close\r\n\r\n');
			});
			const timer = setTimeout(() => {
				reject(new Error('Ready prefix was held behind the deferred read'));
				/** @type {any} */ (globalThis).__fafReleaseSecond?.();
				socket.destroy();
			}, 3000);
			socket.on('data', chunk => {
				raw += chunk.toString('latin1');
				if (!released && raw.includes('one|')) {
					released = true;
					/** @type {any} */ (globalThis).__fafReleaseSecond();
				}
			});
			socket.on('error', reject);
			socket.on('close', () => {
				clearTimeout(timer);
				delete /** @type {any} */ (globalThis).__fafReleaseSecond;
				resolve(raw);
			});
		});
		const first = splitFirst(raw);
		expect(first.status).toBe('HTTP/1.1 200 OK');
		expect(header(first.lines, 'transfer-encoding')).toEqual(['chunked']);
		expect(first.rest).toBe('4\r\none|\r\n3\r\ntwo\r\n0\r\n\r\n');
	});

	it('drops a Trailer the Response carries, which node refuses on a length-framed answer', async () => {
		for (const cookie of [[], ['Cookie: s=1']]) {
			const first = expectLengthFramed(await pipeline(open.rt.port, [['GET /trailer HTTP/1.1', ...cookie], OK]), {
				status: '200',
				body: 'hello'
			});
			expect(header(first.lines, 'trailer')).toEqual([]);
		}
		const empty = expectBodyless(await pipeline(open.rt.port, [['GET /trailer-204 HTTP/1.1'], OK]), { status: '204', length: null });
		expect(header(empty.lines, 'trailer')).toEqual([]);
	});

	it('keeps the app Vary beside the Accept-Encoding it adds for a compressed body', async () => {
		const first = splitFirst(await pipeline(open.rt.port, [['GET /vary-merge HTTP/1.1', 'Accept-Encoding: gzip'], OK]));
		expect(header(first.lines, 'content-encoding')).toEqual(['gzip']);
		const vary = header(first.lines, 'vary').join(', ').toLowerCase();
		expect(vary).toContain('accept-language');
		expect(vary).toContain('accept-encoding');
	});

	it('cancels the body of a HEAD it never reads', async () => {
		// Credentialed, so the dedup leader does not read it first.
		const head = splitFirst(await pipeline(open.rt.port, [['HEAD /head-cancel HTTP/1.1', 'Cookie: s=1'], OK]));
		expect(head.status).toContain('200');
		const state = await pipeline(open.rt.port, [['GET /head-cancel-state HTTP/1.1']]);
		expect(splitFirst(state).rest).toBe('true');
	});

	it('length-frames the 500 for a Response whose body was already read', async () => {
		// Credentialed, so the request-dedup leader, which reads the body
		// before this writer sees it, stays out of the way.
		expectLengthFramed(await pipeline(open.rt.port, [['GET /locked HTTP/1.1', 'Cookie: s=1'], OK]), {
			status: '500',
			body: 'Fatal error: Response body is locked. ' +
				"This can happen when the response was already read (for example through 'response.json()' or 'response.text()')."
		});
	});
});

describe('the authenticate endpoint length-frames every answer it writes', () => {
	it('on a refused hook', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: deny'), OK]), {
			status: '401',
			body: 'Unauthorized'
		});
	});

	it('on a throwing hook', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: throw'), OK]), {
			status: '500',
			body: 'Internal Server Error'
		});
		expect(header(first.lines, 'x-request-id')).toHaveLength(1);
	});

	it('on a request header that arrives twice', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [
			AUTH('Authorization: Bearer one', 'Authorization: Bearer two'),
			OK
		]), { status: '400', body: 'Bad Request' });
	});

	it('on a foreign origin', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [
			['POST /__ws/auth HTTP/1.1', 'Origin: http://foreign.example', 'Content-Length: 0'],
			OK
		]), { status: '403', body: 'Origin not allowed' });
	});

	it('on a rate-limited client', async () => {
		const admitted = splitFirst(await pipeline(limited.rt.port, [AUTH(), AUTH(), OK]));
		expect(admitted.status).toContain('204');
		expect(admitted.rest.startsWith('HTTP/1.1 429'), FOLLOWER + JSON.stringify(admitted.rest.slice(0, 40))).toBe(true);
		readLengthFramed(admitted.rest, '429');
	});

	it('on a body past the cap', async () => {
		const big = 'x'.repeat(64 * 1024 + 1);
		const first = splitFirst(await pipeline(open.rt.port, [
			['POST /__ws/auth HTTP/1.1', 'x-requested-with: XMLHttpRequest', `Content-Length: ${big.length}`]
		], big));
		expect(first.status).toBe('HTTP/1.1 413 Content Too Large');
		expect(header(first.lines, 'transfer-encoding')).toEqual([]);
		expect(header(first.lines, 'content-length')).toEqual([String('Content Too Large'.length)]);
		expect(first.rest.slice(0, 'Content Too Large'.length)).toBe('Content Too Large');
	});

	it('on a Response the hook returns, by the body it carries rather than the length it declares', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: body'), OK]), {
			status: '200',
			body: 'auth body'
		});
	});

	it('on a Response the hook relays with its own Transfer-Encoding, dropping that header', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: relayed-te'), OK]), {
			status: '200',
			body: 'auth relayed'
		});
	});

	it('on a relayed 204 with a header node refuses, with a 500 that carries its body', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: bad-204'), OK]), {
			status: '500',
			body: 'Internal Server Error'
		});
		expect(first.status).toBe('HTTP/1.1 500 Internal Server Error');
		expect(header(first.lines, 'x-app'), 'the 500 carries none of the Response\'s headers').toEqual([]);
	});

	it('on the 500 for a status node refuses, which carries nothing of the hook\'s', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: wide-cookie-error'), OK]), {
			status: '500',
			body: 'Internal Server Error'
		});
		expect(header(first.lines, 'set-cookie')).toEqual([]);
	});

	it('on a cookie past U+00FF beside the implicit 204, which goes out as its UTF-8 bytes', async () => {
		// A name past U+00FF goes out as its UTF-8 bytes, and the implicit 204
		// stays bodyless.
		const first = expectBodyless(await pipeline(open.rt.port, [AUTH('x-mode: wide-cookie'), OK]), { status: '204', length: null });
		const wire = Buffer.from(String.fromCharCode(256) + '=v', 'utf8').toString('latin1');
		expect(header(first.lines, 'set-cookie').some((c) => c.startsWith(wire))).toBe(true);
	});

	it('on a cookie the API refuses beside the implicit 204, with a 500 that carries its body', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: expires-control'), OK]), {
			status: '500',
			body: 'Internal Server Error'
		});
		expect(header(first.lines, 'x-request-id')).toHaveLength(1);
		expect(header(first.lines, 'set-cookie')).toEqual([]);
	});

	it('on a relayed Trailer, which it drops', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: trailer'), OK]), {
			status: '200',
			body: 'auth trailer'
		});
		expect(header(first.lines, 'trailer')).toEqual([]);
	});

	it('on a bodyless Response the hook returns, by the bodyless rule', async () => {
		expectBodyless(await pipeline(open.rt.port, [AUTH('x-mode: declared'), OK]), { status: '200', length: 0 });
		expectBodyless(await pipeline(open.rt.port, [AUTH('x-mode: declared-304'), OK]), { status: '304', length: 12 });
	});
});

describe('the admin lane frames what it writes', () => {
	it('answers a relayed 204 with a header node refuses with a 500 that carries its body', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /__realtime/bad-204 HTTP/1.1'], OK]), {
			status: '500',
			body: '{"error":"internal error"}'
		});
	});

	it('keeps the connection for its follower when a refused header came with connection: close', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /__realtime/close-bad HTTP/1.1'], OK]), {
			status: '500',
			body: '{"error":"internal error"}'
		});
	});

	it('keeps its Date on the 500 after a refused header', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [['GET /__realtime/date-bad HTTP/1.1'], OK]), {
			status: '500',
			body: '{"error":"internal error"}'
		});
		expect(header(first.lines, 'date')).toHaveLength(1);
		expect(header(first.lines, 'date')).not.toEqual(['Thu, 01 Jan 2026 00:00:00 GMT']);
	});

	it('drops a relayed Trailer', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [['GET /__realtime/trailer HTTP/1.1'], OK]), {
			status: '200',
			body: 'admin trailer'
		});
		expect(header(first.lines, 'trailer')).toEqual([]);
	});

	it('answers a header node refuses with its length-framed 500', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [['GET /__realtime/bad-header HTTP/1.1'], OK]), {
			status: '500',
			body: '{"error":"internal error"}'
		});
		expect(first.status).toBe('HTTP/1.1 500 Internal Server Error');
	});

	it('drops a Transfer-Encoding the Response carries, and frames the body by its length', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /__realtime/relayed-te HTTP/1.1'], OK]), {
			status: '200',
			body: 'admin relayed'
		});
	});

	it('answers an empty body by the bodyless rule: zero to a GET, the declared length or none to a HEAD', async () => {
		// An empty body is no body to frame, so a HEAD names what the handler
		// declared, as it does for a null body, rather than a length of zero.
		expectBodyless(await pipeline(open.rt.port, [['HEAD /__realtime/empty HTTP/1.1'], OK]), { status: '200', length: null });
		expectBodyless(await pipeline(open.rt.port, [['HEAD /__realtime/empty-declared HTTP/1.1'], OK]), { status: '200', length: 5 });
		expectBodyless(await pipeline(open.rt.port, [['GET /__realtime/empty HTTP/1.1'], OK]), { status: '200', length: 0 });
		expectBodyless(await pipeline(open.rt.port, [['GET /__realtime/empty-declared HTTP/1.1'], OK]), { status: '200', length: 0 });
	});
});

describe('the request-dedup leader reads a body the way the writer does', () => {
	// Uncredentialed GET and HEAD go through the leader, which buffers a
	// render it may share before the writer sees it.
	it('keeps an ArrayBuffer, a view and a multi-byte string intact', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /buffer-chunk HTTP/1.1'], OK]), { status: '200', body: 'bytes' });
		expectLengthFramed(await pipeline(open.rt.port, [['GET /view-chunk HTTP/1.1'], OK]), { status: '200', body: 'CDEFGHIJ' });
		expectLengthFramed(await pipeline(open.rt.port, [['GET /string-chunk HTTP/1.1'], OK]), { status: '200', body: 'hello' });
		expectLengthFramed(await pipeline(open.rt.port, [['GET /multibyte-chunk HTTP/1.1'], OK]), {
			status: '200',
			body: 'h\u00e9llo \u20ac\u{1F600}'
		});
	});

	it('counts string chunks toward its sharing cap and streams the rest', async () => {
		const body = readChunked(await pipeline(open.rt.port, [['GET /string-stream-big HTTP/1.1'], OK]), '200');
		expect(body.length).toBe(80 * 16 * 1024);
		expect(body.replaceAll('x', '')).toBe('');
	});

	it('answers a HEAD past a declared cap with the declared length, not the body it carries', async () => {
		expectBodyless(await pipeline(open.rt.port, [['HEAD /declared-past-cap HTTP/1.1'], OK]), {
			status: '200',
			length: 700000
		});
	});

	it('answers a HEAD whose body runs past the cap without reading on, and cancels it', async () => {
		expectBodyless(await pipeline(open.rt.port, [['HEAD /long-body HTTP/1.1'], OK]), { status: '200', length: null });
		const state = await pipeline(open.rt.port, [['GET /long-body-state HTTP/1.1', 'Cookie: s=1']]);
		expect(splitFirst(state).rest).toBe('true');
	});

	it('compresses a finite string body for the leader and waiter', async () => {
		const [leader, waiter] = await Promise.all([
			pipeline(open.rt.port, [['GET /slow-string HTTP/1.1', 'Accept-Encoding: gzip'], OK]),
			new Promise((r) => setTimeout(r, 50)).then(() => pipeline(open.rt.port, [['GET /slow-string HTTP/1.1', 'Accept-Encoding: gzip'], OK]))
		]);
		for (const raw of [leader, /** @type {string} */ (waiter)]) {
			const first = splitFirst(raw);
			expect(first.status).toContain('200');
			expect(header(first.lines, 'content-encoding')).toEqual(['gzip']);
			const length = Number(header(first.lines, 'content-length')[0]);
			expect(length).toBeGreaterThan(0);
			expect(gunzipSync(Buffer.from(first.rest.slice(0, length), 'latin1')).toString()).toBe('<html>' + 's'.repeat(4096) + '</html>');
		}
	});

	it('compresses a finite string body past the sharing cap', async () => {
		const first = splitFirst(await pipeline(open.rt.port, [['GET /one-string-past-cap HTTP/1.1', 'Accept-Encoding: gzip'], OK]));
		expect(first.status).toContain('200');
		expect(header(first.lines, 'content-encoding')).toEqual(['gzip']);
		const length = Number(header(first.lines, 'content-length')[0]);
		expect(length).toBeGreaterThan(0);
		expect(gunzipSync(Buffer.from(first.rest.slice(0, length), 'latin1')).toString()).toBe('<html>' + 'b'.repeat(600 * 1024) + '</html>');
	});

	it('answers a waiting HEAD by the HEAD rule too, not by the shared body', async () => {
		// Two at once: the second arrives while the first renders, and is
		// answered from the first one's buffer.
		const [leader, waiter] = await Promise.all([
			pipeline(open.rt.port, [['HEAD /slow-shared HTTP/1.1'], OK]),
			new Promise((r) => setTimeout(r, 50)).then(() => pipeline(open.rt.port, [['HEAD /slow-shared HTTP/1.1'], OK]))
		]);
		expectBodyless(leader, { status: '200', length: null });
		expectBodyless(/** @type {string} */ (waiter), { status: '200', length: null });
	});
});

describe('bodylessLength', () => {
	it('reports no length for a declared value that is not a length', async () => {
		const { bodylessLength } = await import('../src/runtime/handler/http-helpers.js');
		for (const declared of ['-5', 'abc']) {
			expect(bodylessLength(200, declared, true), declared).toBe(null);
			expect(bodylessLength(304, declared, false), declared).toBe(null);
		}
		expect(bodylessLength(304, '12', false)).toBe(12);
	});
});

describe('a header value past ASCII goes out as its UTF-8 bytes', () => {
	// As the native tier writes it: node takes one byte per character and refuses
	// one past U+00FF, so every lane that relays an app header hands node the
	// value's UTF-8 bytes, one character each - which is how a latin1 read of
	// the wire spells them.
	// A Response header is a ByteString, so it carries at most U+00FF - `é`,
	// which uWS writes as `c3 a9`; a renderer's plain headers can carry more.
	const WIDE = Buffer.from(String.fromCharCode(99, 97, 102, 233), 'utf8').toString('latin1');
	const WIDER = Buffer.from(String.fromCharCode(99, 97, 102, 233, 32, 9731), 'utf8').toString('latin1');
	// node writes a content-disposition stored after a content-length as
	// latin1, so this one also shows the writer staged it ahead of the length.
	const DOWNLOAD = Buffer.from('attachment; filename="' + String.fromCharCode(220) + 'bersicht.pdf"', 'utf8').toString('latin1');

	it('on a page', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [['GET /wide-header HTTP/1.1', 'Cookie: s=1'], OK]), { status: '200', body: 'x' });
		expect(header(first.lines, 'x-note')).toEqual([WIDE]);
		expect(header(first.lines, 'content-disposition')).toEqual([DOWNLOAD]);
	});

	it('on the admin route', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [['GET /__realtime/wide-header HTTP/1.1'], OK]), { status: '200', body: 'x' });
		expect(header(first.lines, 'x-note')).toEqual([WIDE]);
		expect(header(first.lines, 'content-disposition')).toEqual([DOWNLOAD]);
	});

	it('on the authenticate endpoint', async () => {
		const first = expectLengthFramed(await pipeline(open.rt.port, [AUTH('x-mode: wide-header'), OK]), { status: '200', body: 'x' });
		expect(header(first.lines, 'content-disposition')).toEqual([DOWNLOAD]);
	});

	it('on the runtime holding page', async () => {
		const raw = await pipeline(waiting.rt.port, [['GET /__waiting-room?wide HTTP/1.1', 'Accept: text/html'], OK]);
		readLengthFramed(raw, '200');
		expect(header(splitFirst(raw).lines, 'x-note')).toEqual([WIDER]);
	});

	it('on the runtime holding page, a lone surrogate as its three bytes', async () => {
		const raw = await pipeline(waiting.rt.port, [['GET /__waiting-room?lone HTTP/1.1', 'Accept: text/html'], OK]);
		readLengthFramed(raw, '200');
		expect(header(splitFirst(raw).lines, 'x-note')).toEqual(['a\xed\xa0\x80b']);
	});

	it('on the test server\'s holding page', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: { message() {} },
			upgradeAdmission: {
				maxConcurrent: 1,
				waitingRoom: {
					renderer: () => ({
						body: '<!doctype html><html lang="en" dir="ltr"><head><title>Hold</title></head>' +
							'<body><main><h1>Hold</h1><p role="status" aria-live="polite">wait</p>' +
							'<form method="get"><button type="submit">Retry</button></form></main></body></html>',
						lang: 'en',
						dir: 'ltr',
						headers: { 'x-note': String.fromCharCode(99, 97, 102, 233, 32, 9731) }
					})
				}
			}
		});
		try {
			const raw = await pipeline(mirror.port, [['GET /__waiting-room HTTP/1.1', 'Accept: text/html'], ['GET /healthz HTTP/1.1']]);
			readLengthFramed(raw, '200');
			expect(header(splitFirst(raw).lines, 'x-note')).toEqual([WIDER]);
		} finally {
			await mirror.close();
		}
	});

	it('on the test server\'s admin mirror', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: {
				message() {},
				admin() {
					return new Response('x', { headers: { 'x-note': String.fromCharCode(99, 97, 102, 233) } });
				}
			}
		});
		try {
			const first = expectLengthFramed(await pipeline(mirror.port, [['GET /__realtime/x HTTP/1.1'], ['GET /healthz HTTP/1.1']]), { status: '200', body: 'x' });
			expect(header(first.lines, 'x-note')).toEqual([WIDE]);
		} finally {
			await mirror.close();
		}
	});
});

describe('a waiting-room renderer header node refuses', () => {
	it('is answered with the plain 500 on the runtime holding page', async () => {
		const first = expectLengthFramed(await pipeline(waiting.rt.port, [['GET /__waiting-room HTTP/1.1', 'Accept: text/html'], OK]), {
			status: '500',
			body: 'Internal Server Error'
		});
		expect(first.status).toBe('HTTP/1.1 500 Internal Server Error');
		for (const name of ['cache-control', 'content-language', 'vary']) expect(header(first.lines, name)).toEqual([]);
	});

	it('serves the runtime holding page without a Trailer its renderer set', async () => {
		const raw = await pipeline(waiting.rt.port, [['GET /__waiting-room?trailer HTTP/1.1', 'Accept: text/html'], OK]);
		const body = readLengthFramed(raw, '200');
		expect(header(splitFirst(raw).lines, 'trailer')).toEqual([]);
		expect(body).toContain('<h1>Hold</h1>');
	});

	it('is answered the same way by the test server, and nothing escapes it', async () => {
		/** @type {unknown[]} */
		const escaped = [];
		const onEscaped = (/** @type {unknown} */ err) => { escaped.push(err); };
		process.on('uncaughtException', onEscaped);
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: { message() {} },
			upgradeAdmission: {
				maxConcurrent: 1,
				waitingRoom: {
					renderer: (/** @type {any} */ context) => ({
						body: '<!doctype html><html lang="en" dir="ltr"><head><title>Hold</title></head>' +
							'<body><main><h1>Hold</h1><p role="status" aria-live="polite">wait</p>' +
							'<form method="get"><button type="submit">Retry</button></form></main></body></html>',
						lang: 'en',
						dir: 'ltr',
						headers: String(context && context.request && context.request.url).includes('trailer')
							? { trailer: 'x-foo' }
							: { 'x-note': 'a' + String.fromCharCode(127) + 'b' }
					})
				}
			}
		});
		try {
			const first = expectLengthFramed(await pipeline(mirror.port, [['GET /__waiting-room HTTP/1.1', 'Accept: text/html'], ['GET /healthz HTTP/1.1']]), {
				status: '500',
				body: 'Internal Server Error'
			});
			for (const name of ['cache-control', 'content-language', 'vary']) expect(header(first.lines, name)).toEqual([]);
			const served = await pipeline(mirror.port, [['GET /__waiting-room?trailer HTTP/1.1', 'Accept: text/html'], ['GET /healthz HTTP/1.1']]);
			readLengthFramed(served, '200');
			expect(header(splitFirst(served).lines, 'trailer')).toEqual([]);
			expect(escaped, 'nothing escaped the request listener').toEqual([]);
		} finally {
			process.off('uncaughtException', onEscaped);
			await mirror.close();
		}
	});
});

describe('the 400 for a non-ASCII target', () => {
	it('carries its body to a GET and its length alone to a HEAD, keeping the connection', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /café HTTP/1.1'], OK]), {
			status: '400', body: 'Bad Request'
		});
		expectBodyless(await pipeline(open.rt.port, [['HEAD /café HTTP/1.1'], OK]), {
			status: '400', length: 11
		});
	});

	it('bounds unrecognized bytes before the request line instead of skipping them', async () => {
		for (const ahead of ['\r\n\r\n', '\r']) {
			const answer = await exchange(
				(onConnect) => net.connect(open.rt.port, '127.0.0.1', onConnect),
				[`${ahead}HEAD /café HTTP/1.1`, 'Host: 127.0.0.1', 'x'.repeat(4096)]
			);
			expect(splitFirst(answer.buffer).status, JSON.stringify(ahead)).toBe('HTTP/1.1 431 Request Header Fields Too Large');
			expect(answer.how, JSON.stringify(ahead)).toBe('end');
		}
	});
});

describe('the upgrade-capacity answers are length-framed', () => {
	it('on the admitting poll', async () => {
		expectLengthFramed(await pipeline(open.rt.port, [['GET /__admit-check HTTP/1.1'], OK]), {
			status: '200',
			body: '{"admit":true}'
		});
	});

	it('on the queueing poll and the bare refusal on the socket path', async () => {
		const body = readLengthFramed(await pipeline(siege.rt.port, [['GET /__admit-check HTTP/1.1'], OK]), '202');
		expect(JSON.parse(body).admit).toBe(false);

		expectLengthFramed(await pipeline(siege.rt.port, [['GET /ws HTTP/1.1', 'Accept: application/json'], OK]), {
			status: '503',
			body: 'Server is at upgrade capacity, please retry'
		});
	});
});

describe('createTestServer', () => {
	it('answers a refused header on a bodyless or HEAD admin answer with the 500', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: {
				message() {},
				admin(request) {
					const p = new URL(request.url).pathname;
					if (p === '/__realtime/trailer') return new Response('t', { headers: { trailer: 'x-foo' } });
					if (p === '/__realtime/close-bad') return new Response('x', { headers: { connection: 'close', 'x-bad': 'a' + String.fromCharCode(1) + 'b' } });
					const status = p === '/__realtime/204' ? 204 : 200;
					return new Response(status === 204 ? null : 'x', { status, headers: { 'x-bad': 'a' + String.fromCharCode(1) + 'b' } });
				}
			}
		});
		try {
			for (const target of ['GET /__realtime/204 HTTP/1.1', 'HEAD /__realtime/x HTTP/1.1']) {
				const first = splitFirst(await pipeline(mirror.port, [[target], ['GET /healthz HTTP/1.1']]));
				expect(first.status, target).toBe('HTTP/1.1 500 Internal Server Error');
				const body = '{"error":"internal error"}';
				expect(header(first.lines, 'content-length'), target).toEqual([String(body.length)]);
				const bodyBytes = target.startsWith('HEAD') ? '' : body;
				expect(first.rest.slice(0, bodyBytes.length), target).toBe(bodyBytes);
				expect(first.rest.slice(bodyBytes.length).startsWith('HTTP/1.1 200'), target).toBe(true);
			}
			const trailer = expectLengthFramed(await pipeline(mirror.port, [['GET /__realtime/trailer HTTP/1.1'], ['GET /healthz HTTP/1.1']]), { status: '200', body: 't' });
			expect(header(trailer.lines, 'trailer')).toEqual([]);
			const closeBad = expectLengthFramed(await pipeline(mirror.port, [['GET /__realtime/close-bad HTTP/1.1'], ['GET /healthz HTTP/1.1']]), {
				status: '500',
				body: '{"error":"internal error"}'
			});
			expect(header(closeBad.lines, 'connection')).not.toContain('close');
		} finally {
			await mirror.close();
		}
	});

	it('drops a Trailer and keeps the connection on its bodyless admin answers too', async () => {
		const bad = 'a' + String.fromCharCode(1) + 'b';
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: {
				message() {},
				admin(request) {
					const p = new URL(request.url).pathname;
					if (p === '/__realtime/trailer') return new Response('t', { headers: { trailer: 'x-foo' } });
					if (p === '/__realtime/trailer-204') return new Response(null, { status: 204, headers: { trailer: 'x-foo' } });
					if (p === '/__realtime/close-bad') return new Response('x', { headers: { connection: 'close', 'x-bad': bad } });
					return new Response(null, { status: 204, headers: { connection: 'close', 'x-bad': bad } });
				}
			}
		});
		try {
			// A HEAD declares the length of the body the handler returned.
			const head = expectBodyless(await pipeline(mirror.port, [['HEAD /__realtime/trailer HTTP/1.1'], ['GET /healthz HTTP/1.1']]), { status: '200', length: 1 });
			expect(header(head.lines, 'trailer')).toEqual([]);
			const empty = expectBodyless(await pipeline(mirror.port, [['GET /__realtime/trailer-204 HTTP/1.1'], ['GET /healthz HTTP/1.1']]), { status: '204', length: null });
			expect(header(empty.lines, 'trailer')).toEqual([]);
			const body = '{"error":"internal error"}';
			for (const target of ['HEAD /__realtime/close-bad HTTP/1.1', 'GET /__realtime/close-bad-204 HTTP/1.1']) {
				const first = splitFirst(await pipeline(mirror.port, [[target], ['GET /healthz HTTP/1.1']]));
				expect(first.status, target).toBe('HTTP/1.1 500 Internal Server Error');
				expect(header(first.lines, 'connection'), target).not.toContain('close');
				expect(header(first.lines, 'content-length'), target).toEqual([String(body.length)]);
				const bodyBytes = target.startsWith('HEAD') ? '' : body;
				expect(first.rest.slice(0, bodyBytes.length), target).toBe(bodyBytes);
				expect(first.rest.slice(bodyBytes.length).startsWith('HTTP/1.1 200'), target + ': the follower is served').toBe(true);
			}
		} finally {
			await mirror.close();
		}
	});

	it('answers an empty admin body by the bodyless rule, as the runtime does', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: {
				message() {},
				admin(request) {
					const declared = new URL(request.url).pathname === '/__realtime/empty-declared';
					return new Response('', { headers: declared ? { 'content-length': '5' } : {} });
				}
			}
		});
		try {
			const follower = ['GET /healthz HTTP/1.1'];
			expectBodyless(await pipeline(mirror.port, [['HEAD /__realtime/empty HTTP/1.1'], follower]), { status: '200', length: null });
			expectBodyless(await pipeline(mirror.port, [['HEAD /__realtime/empty-declared HTTP/1.1'], follower]), { status: '200', length: 5 });
			expectBodyless(await pipeline(mirror.port, [['GET /__realtime/empty HTTP/1.1'], follower]), { status: '200', length: 0 });
			expectBodyless(await pipeline(mirror.port, [['GET /__realtime/empty-declared HTTP/1.1'], follower]), { status: '200', length: 0 });
		} finally {
			await mirror.close();
		}
	});

	it('answers a header node refuses in its admin mirror, as the runtime does', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: {
				message() {},
				admin() {
					return new Response('x', { headers: { 'x-bad': 'a' + String.fromCharCode(127) + 'b' } });
				}
			}
		});
		try {
			const first = expectLengthFramed(await pipeline(mirror.port, [['GET /__realtime/x HTTP/1.1'], ['GET /healthz HTTP/1.1']]), {
				status: '500',
				body: '{"error":"internal error"}'
			});
			expect(first.status).toBe('HTTP/1.1 500 Internal Server Error');
		} finally {
			await mirror.close();
		}
	});

	it('drops a Transfer-Encoding its admin mirror is handed', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({
			handler: {
				message() {},
				admin() {
					return new Response('admin relayed', { headers: { 'content-type': 'text/plain', 'transfer-encoding': 'chunked' } });
				}
			}
		});
		try {
			expectLengthFramed(await pipeline(mirror.port, [['GET /__realtime/x HTTP/1.1'], ['GET /healthz HTTP/1.1']]), {
				status: '200',
				body: 'admin relayed'
			});
		} finally {
			await mirror.close();
		}
	});

	it('length-frames its answer to a path it does not route', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const mirror = await createTestServer({ handler: { upgrade: () => ({}) } });
		try {
			expectLengthFramed(await pipeline(mirror.port, [['GET /nowhere HTTP/1.1'], ['GET /healthz HTTP/1.1']]), {
				status: '404',
				body: '<html><body><h1>File Not Found</h1><hr><i>uWebSockets/20 Server</i></body></html>'
			});
		} finally {
			await mirror.close();
		}
	});
});

describe('a body that fails mid-stream over TLS', () => {
	// The same cuts as over TCP: a failure in the request's own turn leaves the
	// client nothing, a later one cuts the chunked answer before its terminal
	// chunk after the bytes written before it, and the connection is closed
	// rather than left open with nothing more to send.
	const prefix = 'SAW_FAF_TLS_';
	const certs = path.join(path.dirname(fileURLToPath(import.meta.url)), 'fixtures', 'tls');
	/** @type {any} */ let secure;

	beforeAll(async () => {
		process.env[prefix + 'SSL_CERT'] = path.join(certs, 'localhost.crt');
		process.env[prefix + 'SSL_KEY'] = path.join(certs, 'localhost.key');
		process.env[prefix + 'SSL_WATCH'] = '0';
		const payload = buildRuntime({ replace: { ENV_PREFIX: JSON.stringify(prefix) }, serverSource: SERVER });
		secure = { payload, rt: await bootRuntime(payload) };
	}, 60000);

	afterAll(async () => {
		for (const name of ['SSL_CERT', 'SSL_KEY', 'SSL_WATCH']) delete process.env[prefix + name];
		await secure?.rt.close();
		secure?.payload.cleanup();
	});

	it('cuts the chunked body before its terminal chunk, closes, cancels the source, and lets shutdown drain', async () => {
		/** @param {string} target */
		const ask = (target) => exchange(
			(onConnect) => tls.connect({ host: '127.0.0.1', port: secure.rt.port, rejectUnauthorized: false }, onConnect),
			[`GET ${target} HTTP/1.1`, 'Host: 127.0.0.1', 'Cookie: s=1']
		);
		const interrupted = await ask('/fail-mid');
		const fixed = splitFirst(interrupted.buffer);
		expect(fixed.status).toBe('HTTP/1.1 200 OK');
		expect(header(fixed.lines, 'content-length')).toEqual(['18']);
		expect(header(fixed.lines, 'transfer-encoding')).toEqual([]);
		expect(fixed.rest).toBe('part1|part2|');
		expect(interrupted.how).toBe('end');
		for (const target of ['/first-late-fail-third', '/first-late-refuse-third']) {
			delete /** @type {any} */ (globalThis).__fafRefuseCancelled;
			const answer = await ask(target);
			const first = splitFirst(answer.buffer);
			expect(first.status, target).toBe('HTTP/1.1 200 OK');
			expect(header(first.lines, 'content-length'), target).toEqual([]);
			expect(first.rest, target).toContain('part1|');
			expect(header(first.lines, 'transfer-encoding'), target).toEqual(['chunked']);
			expect(answer.buffer.endsWith('0\r\n\r\n'), target + ': no terminal chunk').toBe(false);
			expect(answer.how, target + ' is closed, not left open').not.toBe('timeout');
			expect(first.rest, target).toContain('part2|');
			if (target === '/first-late-refuse-third') {
				expect(/** @type {any} */ (globalThis).__fafRefuseCancelled, target + ': the refused source was cancelled').toBe(true);
			}
		}
		// A failure in the request's own turn leaves the client nothing.
		for (const target of ['/fail-third', '/refuse-third']) {
			delete /** @type {any} */ (globalThis).__fafRefuseCancelled;
			const dropped = await ask(target);
			expect(dropped.buffer, target).toBe('');
			expect(dropped.how, target + ' is closed, not left open').not.toBe('timeout');
			if (target === '/refuse-third') expect(/** @type {any} */ (globalThis).__fafRefuseCancelled, target + ': the refused source was cancelled').toBe(true);
		}
		// A second chunk it cannot send in a later turn leaves the headers and
		// the first chunk.
		delete /** @type {any} */ (globalThis).__fafRefuseCancelled;
		const refused = await ask('/refuse-mid');
		const refusedFirst = splitFirst(refused.buffer);
		expect(refusedFirst.status).toBe('HTTP/1.1 200 OK');
		expect(refusedFirst.rest).toBe('6\r\npart1|\r\n');
		expect(refused.how, 'closed, not left open').not.toBe('timeout');
		expect(/** @type {any} */ (globalThis).__fafRefuseCancelled, 'the refused source was cancelled').toBe(true);
		expect(await secure.rt.handler.shutdown({ timeoutMs: 2000 }), 'nothing is left in flight').toBe(true);
	});
});
