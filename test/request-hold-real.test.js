// A client that sends HTTP requests without waiting for the answers, against the
// built server in a process of its own. Linux only, as the size of one read is.

import { fork } from 'node:child_process';
import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { Worker } from 'node:worker_threads';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { closeBodyLoopHold, closeLoopHold } from '../src/runtime/handler/http-helpers.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../src/runtime/runtime.js';
import { createRequestHold, REQUEST_COST } from '../src/runtime/utils/loop-hold.js';
import { buildRuntime } from './helpers/build-runtime.js';
import { buildFixtureOnce } from './helpers/fixture-build.js';
import { findOpenssl, loopbackCertificate } from './helpers/openssl.js';

const linux = process.platform === 'linux';
const openssl = linux ? findOpenssl() : null;

/** A free loopback port. */
const freePort = () => new Promise((resolve, reject) => {
	const probe = net.createServer();
	probe.on('error', reject).listen(0, '127.0.0.1', () => {
		const { port } = probe.address();
		probe.close(() => resolve(port));
	});
});

/**
 * Send `head` once and `text` again and again, always some megabytes ahead, from a thread of
 * its own. Says 'closed' when the server ends it and 'open' after three seconds.
 */
function flood(port, secure, head, text) {
	const worker = new Worker(`
		const { parentPort, workerData: { port, secure, head, text } } = require('node:worker_threads');
		const options = { port, host: '127.0.0.1', rejectUnauthorized: false };
		const socket = secure ? require('node:tls').connect(options) : require('node:net').connect(options);
		const block = Buffer.from(text.repeat(Math.ceil(5e5 / text.length)));
		let queued = 0;
		const send = () => { for (; queued < 8 && !socket.destroyed; queued++) socket.write(block, (error) => { queued--; if (!error) send(); }); };
		socket.once(secure ? 'secureConnect' : 'connect', () => { socket.write(head || block); send(); });
		socket.on('data', () => {}).on('error', () => {}).on('close', () => { parentPort.postMessage('closed'); process.exit(); });
		setTimeout(() => { parentPort.postMessage('open'); process.exit(); }, 3000);
	`, { eval: true, workerData: { port, secure, head, text } });
	return new Promise((resolve, reject) => worker.once('message', resolve).once('error', reject));
}

const HOST = 'Host: 127.0.0.1\r\n';
const chunked = (target) => `POST ${target} HTTP/1.1\r\n${HOST}Content-Type: application/octet-stream\r\nTransfer-Encoding: chunked\r\n\r\n`;
const HEALTH = `GET /healthz HTTP/1.1\r\n${HOST}\r\n`;
const FLOODS = [
	['a health check', '', HEALTH],
	['a file', '', `GET /test.txt HTTP/1.1\r\n${HOST}\r\n`],
	// 64 pages take a while on a slow machine, and that many are always answered.
	['a page', '', `GET / HTTP/1.1\r\n${HOST}\r\n`, 250],
	['a request it refuses', '', `GET /x/../healthz HTTP/1.1\r\n${HOST}\r\n`],
	['a handshake it refuses', '', `GET /ws HTTP/1.1\r\n${HOST}Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 12\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n`],
	['a body in chunks of one byte', chunked('/upload-digest'), '1\r\nx\r\n'],
	['a body in chunks of one byte that nobody wants', chunked('/x/../healthz'), '1\r\nx\r\n']
];

describe.runIf(linux).each([['HTTP', false], ['TLS', true]])('a client that sends without a pause over %s', (_name, secure) => {
	let child, port, dir;
	let log = '';
	const skip = secure && openssl === null;
	beforeAll(async () => {
		if (skip) return;
		expect(buildFixtureOnce()).toBe(true);
		port = await freePort();
		const env = { ...process.env, ORIGIN: `http${secure ? 's' : ''}://127.0.0.1:${port}` };
		if (secure) {
			dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ws-request-hold-'));
			loopbackCertificate(openssl, dir);
			Object.assign(env, { SSL_CERT: path.join(dir, 'loopback.crt'), SSL_KEY: path.join(dir, 'loopback.key') });
		}
		const here = (file) => fileURLToPath(new URL(file, import.meta.url));
		child = fork(here('./helpers/static-backpressure-child.js'), [path.join(here('./fixture'), 'static'), String(port)], { stdio: ['ignore', 'pipe', 'pipe', 'ipc'], env });
		for (const stream of [child.stdout, child.stderr]) stream.on('data', (data) => { log += data; });
		await new Promise((resolve, reject) => {
			child.once('message', resolve);
			child.once('exit', (code) => reject(new Error('server exited ' + code + '\n' + log)));
		});
		// The first pages are slow, as nothing is compiled yet.
		for (let i = 0; i < 200; i++) await visit('/');
	}, 400000);
	afterAll(() => {
		child?.kill('SIGKILL');
		if (dir) fs.rmSync(dir, { recursive: true, force: true });
	});

	/** The time another visitor waits for an answer, in ms. */
	const visit = (target = '/healthz') => new Promise((resolve, reject) => {
		const start = performance.now();
		(secure ? https : http).get({ port, host: '127.0.0.1', path: target, agent: false, rejectUnauthorized: false }, (response) => {
			response.resume().on('end', () => resolve(performance.now() - start));
		}).on('error', reject);
	});

	it.skipIf(skip).each(FLOODS)('leaves everybody else their turn: %s', async (_what, head, text, limit = 100) => {
		// A busy machine makes a visitor wait as well, but not every time.
		let shortest = Infinity;
		for (let attempt = 0; attempt < 20 && shortest >= limit; attempt++) {
			log = '';
			let outcome;
			const over = flood(port, secure, head, text).then((value) => { outcome = value; });
			let longest = 0;
			while (!outcome) longest = Math.max(longest, await visit());
			await over;
			longest = Math.max(longest, await visit());
			// Over TLS the server can lose a part of a large read behind an answer, which ends the
			// connection too. Plain connections end only by the guard, which names each one once.
			const lines = log.split('event=http.loop-held').length - 1;
			if (secure) expect(lines).toBeLessThan(2);
			else expect({ outcome, lines }).toEqual({ outcome: 'closed', lines: 1 });
			shortest = Math.min(shortest, longest);
			if (outcome === 'open') break;
		}
		expect(shortest).toBeLessThan(limit);
	}, 60000);

	/** Send `count` requests over the connections of `agent`, all at once. Resolves to the answers other than 200. */
	const sendAll = async (agent, count, options, body) => {
		const sockets = new Set();
		const answers = await Promise.all(Array.from({ length: count }, () => new Promise((resolve, reject) => {
			const request = (secure ? https : http).request({ port, host: '127.0.0.1', agent, ...options }, (response) => {
				response.resume().on('end', () => resolve(response.statusCode));
			});
			request.on('socket', (socket) => sockets.add(socket)).on('error', reject).end(body);
		})));
		agent.destroy();
		return { failed: answers.filter((status) => status !== 200), connections: sockets.size };
	};
	const agent = (maxSockets) => new (secure ? https : http).Agent({ keepAlive: true, maxSockets, rejectUnauthorized: false });

	it.skipIf(skip)('serves many visitors over the few connections of a proxy', async () => {
		const body = Buffer.alloc(400000, 'x');
		const headers = { 'content-type': 'application/octet-stream', 'content-length': body.length };
		expect(await sendAll(agent(4), 600, { path: '/upload-digest', method: 'POST', headers }, body)).toEqual({ failed: [], connections: 4 });
	}, 30000);

	it.skipIf(skip)('serves a page that loads 200 files at once', async () => {
		expect(await sendAll(agent(6), 200, { path: '/test.txt' })).toEqual({ failed: [], connections: 6 });
	}, 15000);

	it.runIf(!secure)('serves a client that is ten requests ahead of the answers', async () => {
		const socket = net.connect({ port, host: '127.0.0.1' });
		const ask = `GET /test.txt HTTP/1.1\r\n${HOST}\r\n`;
		const status = 'HTTP/1.1 200 OK';
		let answered = 0, tail = '';
		const outcome = await new Promise((resolve, reject) => {
			socket.on('data', (data) => {
				const text = tail + data;
				const more = text.split(status).length - 1;
				tail = text.slice(1 - status.length);
				answered += more;
				if (answered >= 2000) resolve('served');
				else socket.write(ask.repeat(more));
			});
			socket.on('error', reject).on('close', () => resolve('closed after ' + answered));
			socket.write(ask.repeat(10));
		});
		expect(outcome).toBe('served');
		socket.destroy();
	}, 15000);
});

// svelte-adapter-uws asserts its createTestServer closes such a client too. Here that helper
// is the shared uWS-based wire harness, not this adapter's node:http path, so the
// node guard does not apply to it; the built-server floods above cover the real server.

describe('the hold of the event loop by requests', () => {
	let time, turn, hold;
	const setup = () => {
		time = 0;
		turn = () => {};
		hold = createRequestHold(() => time, (callback) => { turn = callback; });
	};
	// The connection is its socket; a plain value stands in for one here.
	const connection = (id) => id;
	/** `count` requests of `res` that take `ms` in all. */
	const handle = (res, count, ms) => {
		let closed = false;
		for (let i = 0; i < count; i++) {
			time += ms / count;
			closed = hold(res, REQUEST_COST) || closed;
		}
		return closed;
	};

	it('closes a connection that has a turn to itself', () => {
		setup();
		expect(handle(connection(1), 400, 100)).toBe(true);
	});

	it('leaves many requests alone that take no time', () => {
		setup();
		expect(handle(connection(1), 10000, 20)).toBe(false);
	});

	it('leaves 64 slow requests of one connection alone', () => {
		setup();
		expect(handle(connection(1), 64, 60000)).toBe(false);
	});

	it('leaves any number of connections alone that share a slow turn', () => {
		setup();
		let closed = false;
		for (let i = 0; i < 20000; i++) closed = handle(connection(1000 + i % 5000), 1, 5) || closed;
		expect(closed).toBe(false);
	});

	it('counts from the last turn', () => {
		setup();
		for (let i = 0; i < 50; i++) {
			expect(handle(connection(1), 64, 200)).toBe(false);
			turn();
		}
	});

	it('does not close the one that comes after the one that held the loop', () => {
		setup();
		expect(handle(connection(1), 64, 5000)).toBe(false);
		expect(handle(connection(2), 400, 20)).toBe(false);
	});
});

describe('what was read together with the end of a connection', () => {
	let built;
	afterEach(() => {
		built?.cleanup();
		resetRuntimeEnv();
		vi.restoreAllMocks();
	});
	// Every reading of the clock is a second later, and no turn ends.
	const slow = () => {
		let time = 0;
		return { clock: { monotonic: () => (time += 1000) }, timers: { setImmediate: () => {} } };
	};
	const open = () => ({ destroyed: false, destroy() { this.destroyed = true; } });

	// Node 22.0 and 24.9 go on with the requests of that read, later versions stop.
	it('is refused without another line in the log', () => {
		setRuntimeEnv(slow());
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const socket = open();
		let handled = 0;
		for (let i = 0; i < 2000; i++) if (!closeLoopHold(socket)) handled++;
		expect(handled).toBeLessThan(5 * 32);
		expect(warn.mock.calls.filter(([line]) => line.includes('event=http.loop-held'))).toHaveLength(1);
	});

	it('does not pass a part of a body off as all of it', async () => {
		built = buildRuntime({});
		const load = (file) => import(pathToFileURL(path.join(built.dir, file)).href);
		const { readBody } = await load('handler/ssr.js');
		(await load('runtime.js')).setRuntimeEnv(slow());
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const req = Object.assign(new EventEmitter(), {
			headers: { 'transfer-encoding': 'chunked' }, socket: open(), pause() {}, resume() {}, isPaused: () => false
		});
		const read = new Response(readBody(req, Infinity, { aborted: false })).arrayBuffer()
			.then((body) => body.byteLength, (error) => error.message);
		for (let i = 0; i < 5000; i++) req.emit('data', Buffer.from('x'));
		req.emit('end');
		expect(await read).toBe('Request aborted');
		expect(req.socket.destroyed).toBe(true);
		expect(warn.mock.calls.filter(([line]) => line.includes('event=http.loop-held'))).toHaveLength(1);
	});

	it('leaves the body of an answered request to the app', () => {
		const answered = { destroyed: true, destroy() { throw new Error('closed twice'); } };
		expect(closeBodyLoopHold(answered, 1)).toBe(false);
	});
});

describe('the pieces of a body', () => {
	afterEach(resetRuntimeEnv);
	const pieces = (length, past) => {
		// Every reading of the clock is a second later, and no turn ends.
		let time = 0, closed = false;
		setRuntimeEnv({ clock: { monotonic: () => (time += 1000) }, timers: { setImmediate: () => {} } });
		const socket = { destroy: () => { closed = true; } };
		for (let i = 0; i < 100000 && !closed; i++) closeBodyLoopHold(socket, length, past);
		return closed;
	};
	it('count when they are tiny, or past the end of what is read', () => {
		expect(pieces(1024)).toBe(false);
		expect(pieces(1)).toBe(true);
		expect(pieces(65536, true)).toBe(true);
	});
});
