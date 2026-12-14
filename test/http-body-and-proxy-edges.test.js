import { EventEmitter } from 'node:events';
import http, { Server as HttpServer } from 'node:http';
import net from 'node:net';
import { Duplex } from 'node:stream';
import { isNativeError } from 'node:util/types';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { resetRuntimeEnv, setRuntimeEnv } from '../src/runtime/runtime.js';
import { DRAIN_ALLOWANCE } from '../src/runtime/handler/http-helpers.js';
import { installHttpReads } from '../src/runtime/handler/proxy-protocol.js';
import { buildRuntime } from './helpers/build-runtime.js';

function createVirtualClock(runtimeModule) {
	let nowMs = 1000;
	let nextId = 1;
	/** @type {Map<number, { at: number, cb: Function }>} */
	const timers = new Map();
	/** @type {Function[]} */
	const immediates = [];
	/** @type {Function[]} */
	const microtasks = [];

	runtimeModule.setRuntimeEnv({
		clock: {
			now: () => nowMs,
			monotonic: () => nowMs,
			processMonotonic: () => nowMs,
			wallEpoch: () => nowMs
		},
		timers: {
			set(cb, ms) {
				const id = nextId++;
				timers.set(id, { at: nowMs + ms, cb });
				return { id, unref() {} };
			},
			clear(handle) {
				if (handle && typeof handle.id === 'number') timers.delete(handle.id);
			},
			setImmediate(cb) {
				immediates.push(cb);
				return cb;
			},
			clearImmediate() {},
			queueMicrotask(cb) {
				microtasks.push(cb);
			}
		}
	});

	return {
		pendingTimers: () => timers.size,
		flushMicrotasks() {
			while (microtasks.length) microtasks.shift()();
		},
		flushImmediates() {
			while (immediates.length) immediates.shift()();
		},
		advance(ms) {
			nowMs += ms;
			for (const [id, entry] of [...timers]) {
				if (entry.at <= nowMs) {
					timers.delete(id);
					entry.cb();
				}
			}
		}
	};
}

function fakeReq(headers = {}) {
	const req = new EventEmitter();
	req.headers = headers;
	req.readableEnded = false;
	req.destroyed = false;
	let paused = false;
	let socketDestroyed = false;
	req.socket = {
		get destroyed() { return socketDestroyed; },
		destroy() { socketDestroyed = true; }
	};
	req.pause = () => { paused = true; };
	req.resume = () => { paused = false; };
	req.isPaused = () => paused;
	return req;
}

function fakeSocket(parserExecute) {
	const sock = new Duplex({ read() {}, write(_c, _e, cb) { cb(); } });
	sock.parser = { execute: parserExecute };
	return sock;
}

describe('HTTP body deadline suspension, refused-body cap, and PROXY v2 edge fixes', () => {
	/** @type {ReturnType<typeof buildRuntime> | null} */
	let built = null;
	/** @type {any} */
	let builtRuntimeMod = null;

	afterEach(() => {
		builtRuntimeMod?.resetRuntimeEnv?.();
		builtRuntimeMod = null;
		resetRuntimeEnv();
		built?.cleanup();
		built = null;
	});

	it('suspends readBody 10s receive deadline while backpressure-paused and rearms on pull', async () => {
		built = buildRuntime({});
		builtRuntimeMod = await import(pathToFileURL(path.join(built.dir, 'runtime.js')).href);
		const clock = createVirtualClock(builtRuntimeMod);
		const { readBody } = await import(pathToFileURL(path.join(built.dir, 'handler/ssr.js')).href);

		const req = fakeReq({ 'content-length': '65536' });
		const state = { aborted: false };
		const stream = readBody(req, 1024 * 1024, state);
		clock.flushMicrotasks();
		expect(clock.pendingTimers()).toBe(1);

		// First chunk fills the stream highWaterMark and pauses req, suspending the deadline.
		req.emit('data', Buffer.alloc(16384, 97));
		expect(req.isPaused()).toBe(true);
		expect(clock.pendingTimers()).toBe(0);

		// Advancing 30 seconds while consumer-paused must not destroy the socket.
		clock.advance(30_000);
		expect(req.socket.destroyed).toBe(false);

		// Consumer reads a chunk -> pull() resumes req and re-arms the 10s receive deadline.
		const reader = stream.getReader();
		const first = await reader.read();
		expect(first.value.byteLength).toBe(16384);
		expect(req.isPaused()).toBe(false);
		expect(clock.pendingTimers()).toBe(1);

		// If the client then stalls for 10s while resumed, the socket IS destroyed.
		clock.advance(10_000);
		expect(req.socket.destroyed).toBe(true);
	});

	it('does not allow repeated 2-chunk Slowloris bursts to reset the 10s receive deadline', async () => {
		built = buildRuntime({});
		builtRuntimeMod = await import(pathToFileURL(path.join(built.dir, 'runtime.js')).href);
		const clock = createVirtualClock(builtRuntimeMod);
		const { readBody } = await import(pathToFileURL(path.join(built.dir, 'handler/ssr.js')).href);

		const req = fakeReq({ 'transfer-encoding': 'chunked' });
		const state = { aborted: false };
		const stream = readBody(req, 1024 * 1024, state);
		clock.flushMicrotasks();
		const reader = stream.getReader();

		// Send two 1-byte chunks every 4s while an active reader drains them:
		// chunk 2 triggers a transient pause -> microtask pull(), which must NOT reset the 10s budget.
		for (let round = 0; round < 3; round++) {
			const pendingRead = reader.read();
			req.emit('data', Buffer.from('a'));
			req.emit('data', Buffer.from('b'));
			await pendingRead;
			await reader.read();
			if (round < 2) {
				clock.advance(4_000);
				expect(req.socket.destroyed).toBe(false);
			}
		}
		// Total unpaused time is now 8s; 2s more must hit the 10s floor even after 3 pause/resume pairs.
		clock.advance(2_000);
		expect(req.socket.destroyed).toBe(true);
	});

	it('bounds discardRefusedBody at 8 MiB (DRAIN_ALLOWANCE) and clears timer on close', async () => {
		built = buildRuntime({});
		builtRuntimeMod = await import(pathToFileURL(path.join(built.dir, 'runtime.js')).href);
		const clock = createVirtualClock(builtRuntimeMod);
		const { discardRefusedBody } = await import(pathToFileURL(path.join(built.dir, 'handler/ssr.js')).href);

		// Closing the request clears the timer without leaking.
		const closingReq = fakeReq({ 'content-length': '99999999' });
		discardRefusedBody(closingReq);
		expect(clock.pendingTimers()).toBe(1);
		closingReq.emit('close');
		expect(clock.pendingTimers()).toBe(0);
		clock.advance(15_000);
		expect(closingReq.socket.destroyed).toBe(false);

		// Flooding past DRAIN_ALLOWANCE (8 MiB) destroys the socket immediately and clears the timer.
		const floodReq = fakeReq({ 'content-length': '99999999' });
		discardRefusedBody(floodReq);
		expect(DRAIN_ALLOWANCE).toBe(8 * 1024 * 1024);
		floodReq.emit('data', Buffer.alloc(DRAIN_ALLOWANCE, 97));
		expect(floodReq.socket.destroyed).toBe(false);
		floodReq.emit('data', Buffer.alloc(1, 97));
		expect(floodReq.socket.destroyed).toBe(true);
		expect(clock.pendingTimers()).toBe(0);
	});

	it('arms PREAMBLE_TIMEOUT_MS on 0-byte silent PROXY v2 connections and adjusts split fallback parse results on real llhttp', async () => {
		const clock = createVirtualClock({ setRuntimeEnv });
		const mockServer = new HttpServer();
		installHttpReads(mockServer, true, false);

		// 1. Silent 0-byte connection destroys at 10s without receiving any bytes.
		const silent = fakeSocket((buf) => buf.length);
		mockServer.emit('connection', silent);
		expect(clock.pendingTimers()).toBe(1);
		clock.advance(9_999);
		expect(silent.destroyed).toBe(false);
		clock.advance(1);
		expect(silent.destroyed).toBe(true);
		resetRuntimeEnv();

		// 2. Real Node HTTP server + llhttp: split non-PP2 fallback (`\r\n` then malformed HTTP header)
		// preserves llhttp's part-relative error bytesParsed without double-subtracting `before`.
		const realServer = http.createServer((_req, res) => { res.end('ok'); });
		installHttpReads(realServer, true, false);
		/** @type {any[]} */
		const executeResults = [];
		realServer.on('connection', (socket) => {
			const wrapped = socket.parser.execute;
			socket.parser.execute = function observed(data) {
				const out = wrapped.call(this, data);
				executeResults.push(out);
				return out;
			};
		});
		await new Promise((resolve) => realServer.listen(0, '127.0.0.1', resolve));
		const { port } = /** @type {import('node:net').AddressInfo} */ (realServer.address());
		try {
			const client = net.connect(port, '127.0.0.1');
			let raw = '';
			client.on('data', (chunk) => { raw += chunk.toString('latin1'); });
			const closed = new Promise((resolve) => client.once('close', resolve));
			await new Promise((resolve) => client.once('connect', resolve));
			// Chunk 1: leading CRLF matches PP2 signature prefix (before = 2).
			client.write('\r\n');
			await new Promise((resolve) => setTimeout(resolve, 25));
			// Chunk 2: HTTP/1.1 head with invalid header name triggers real llhttp HPE_INVALID_HEADER_TOKEN.
			const badHead = Buffer.from('GET / HTTP/1.1\r\nBad Header: x\r\n\r\n');
			client.write(badHead);
			await closed;

			expect(raw).toContain('400 Bad Request');
			expect(executeResults[0]).toBe(2);
			const second = executeResults[1];
			expect(isNativeError(second)).toBe(true);
			expect(second.code).toBe('HPE_INVALID_HEADER_TOKEN');
			// `llhttp` already receives `part` with leading CRLF stripped, so bytesParsed matches badHead directly.
			expect(second.bytesParsed).toBe(badHead.indexOf(' Header'));

			// 3. Split non-PP2 fallback on a valid HTTP/1.1 request adjusts the numeric return by `- before`.
			executeResults.length = 0;
			const validClient = net.connect(port, '127.0.0.1');
			let validRaw = '';
			validClient.on('data', (chunk) => { validRaw += chunk.toString('latin1'); });
			const validClosed = new Promise((resolve) => validClient.once('close', resolve));
			await new Promise((resolve) => validClient.once('connect', resolve));
			validClient.write('\r\n');
			await new Promise((resolve) => setTimeout(resolve, 25));
			const validHead = Buffer.from('GET / HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n');
			validClient.write(validHead);
			await validClosed;

			expect(validRaw).toContain('200 OK');
			expect(executeResults[0]).toBe(2);
			expect(executeResults[1]).toBe(validHead.length);
		} finally {
			await new Promise((resolve) => realServer.close(resolve));
		}
	});
});
