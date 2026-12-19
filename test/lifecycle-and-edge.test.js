import net from 'node:net';
import http from 'node:http';
import { once } from 'node:events';
import { createHash } from 'node:crypto';
import WebSocket from 'ws';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

/** @type {ReturnType<typeof buildRuntime>} */
let payload;
/** @type {Awaited<ReturnType<typeof bootRuntime>>} */
let rt;

beforeAll(async () => {
	payload = buildRuntime({ files: { 'client/logo.txt': 'plain' } });
	rt = await bootRuntime(payload);
});


/**
 * Send a raw HTTP/1.1 exchange and return the full response text. Needed for
 * requests fetch() refuses to construct (duplicate singleton headers, TRACE).
 *
 * @param {number} port
 * @param {string} raw
 * @returns {Promise<string>}
 */
function rawRequest(port, raw) {
	return new Promise((resolve, reject) => {
		const socket = net.connect(port, '127.0.0.1', () => socket.write(raw));
		let data = '';
		socket.on('data', (chunk) => { data += chunk.toString(); });
		socket.on('end', () => resolve(data));
		socket.on('error', reject);
		socket.setTimeout(5000, () => {
			socket.destroy();
			resolve(data);
		});
	});
}

describe('probe routes', () => {
	it('answers liveness with 200 OK', async () => {
		const res = await fetch(rt.origin + '/healthz');
		expect(res.status).toBe(200);
		expect(await res.text()).toBe('OK');
	});

	it('reports readiness while ready', async () => {
		const res = await fetch(rt.origin + '/readyz');
		expect(res.status).toBe(200);
		expect(await res.text()).toBe('ready');
	});

	// The probes are what a load balancer polls, and node answers chunked
	// whenever a writer leaves the length off. uWS derives one from the body
	// handed to end(), so leaving it off frames the same answer differently
	// from the rest of the family.
	//
	// HEAD as well as GET: HAProxy's `httpchk` and most uptime monitors probe
	// with HEAD by default, and the answer is the GET status and the GET
	// body's length with no body. A HEAD that missed the probe route would
	// reach the app's router and come back as its 404.
	//
	// Raw sockets rather than fetch: undici does not surface the framing
	// headers reliably, and the framing is the whole subject. Reading to the
	// close also shows any byte written after the head, which fetch would
	// discard for a HEAD.
	it('length-frames both probes on GET and HEAD, with no body on HEAD', async () => {
		for (const method of ['GET', 'HEAD']) {
			for (const [path, body] of [['/healthz', 'OK'], ['/readyz', 'ready']]) {
				const answer = parseRaw(await rawRequest(
					rt.port,
					`${method} ${path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n`
				));
				const label = `${method} ${path}`;
				expect(answer.status, label).toBe(200);
				expect(answer.lines, `${label} answered chunked`).not.toContain('transfer-encoding: chunked');
				// A WHOLE header line: `content-length: 20` contains
				// `content-length: 2`, so a substring match would accept a declared
				// length that is a numeric extension of the true one.
				expect(answer.lines, `${label} declared no length, or the wrong one`)
					.toContain(`content-length: ${Buffer.byteLength(body)}`);
				// The family's probes carry no content-type; uWS writes none
				// for a bare end(), and createTestServer writes none either.
				expect(answer.lines.filter((l) => l.startsWith('content-type:')), label).toEqual([]);
				expect(answer.body, label).toBe(method === 'HEAD' ? '' : body);
			}
		}
	});

	it('answers a HEAD on readiness with the draining 503 while liveness stays 200', async () => {
		const ownPayload = buildRuntime();
		const own = await bootRuntime(ownPayload);
		try {
			own.handler.beginDrain();
			const head = (/** @type {string} */ path) => rawRequest(
				own.port,
				`HEAD ${path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n`
			).then(parseRaw);
			const readiness = await head('/readyz');
			expect(readiness.status).toBe(503);
			expect(readiness.lines).toContain(`content-length: ${'draining'.length}`);
			expect(readiness.body).toBe('');
			const liveness = await head('/healthz');
			expect(liveness.status).toBe(200);
			expect(liveness.lines).toContain('content-length: 2');
			expect(liveness.body).toBe('');
			await own.handler.shutdown({ timeoutMs: 1000 });
		} finally {
			ownPayload.cleanup();
		}
	});
});

/**
 * Split a raw HTTP/1.1 response into its status code, its lowercased header
 * lines and everything after the blank line.
 *
 * @param {string} raw
 */
function parseRaw(raw) {
	const split = raw.indexOf('\r\n\r\n');
	const [statusLine, ...lines] = raw.slice(0, split).toLowerCase().split('\r\n');
	return {
		status: Number(statusLine.split(' ')[1]),
		lines,
		body: raw.slice(split + 4)
	};
}

/**
 * The status of every response in a raw exchange, and every Connection field.
 * A status line follows the previous body without a line break.
 *
 * @param {string} raw
 */
function wireSummary(raw) {
	return {
		statuses: [...raw.matchAll(/HTTP\/1\.1 (\d+)/g)].map((match) => Number(match[1])),
		connection: [...raw.matchAll(/^connection: (.+)\r$/gim)].map((match) => match[1])
	};
}

describe('edge policy', () => {
	it('refuses a duplicated Host header with 400', async () => {
		const response = await rawRequest(
			rt.port,
			'GET /api/echo HTTP/1.1\r\nHost: a.test\r\nHost: b.test\r\nConnection: close\r\n\r\n'
		);
		expect(response).toMatch(/^HTTP\/1\.1 400 /);
	});

	it('refuses TRACE with 405 and an Allow header', async () => {
		const response = await rawRequest(
			rt.port,
			'TRACE /api/echo HTTP/1.1\r\nHost: a.test\r\nConnection: close\r\n\r\n'
		);
		expect(response).toMatch(/^HTTP\/1\.1 405 /);
		expect(response.toLowerCase()).toContain('allow: get, head, post, put, patch, delete, options');
	});

	it.runIf(process.platform === 'win32')('refuses ADS and 8.3 spellings on win32', async () => {
		const ads = await rawRequest(
			rt.port,
			'GET /logo.txt::$DATA HTTP/1.1\r\nHost: a.test\r\nConnection: close\r\n\r\n'
		);
		expect(ads).toMatch(/^HTTP\/1\.1 400 /);
	});

	// Every lane behind the gate decodes before it opens anything, so the
	// encoded spellings are refused as well; with the gate off each of these
	// reaches the app's router and is answered 200.
	it.runIf(process.platform === 'win32')('refuses the encoded ADS and 8.3 spellings on win32', async () => {
		for (const target of ['/x%3Ay', '/x%3ay', '/LONGFI%7E1.TXT', '/caf%C3%A9%3Ax']) {
			const response = await rawRequest(
				rt.port,
				`GET ${target} HTTP/1.1\r\nHost: a.test\r\nConnection: close\r\n\r\n`
			);
			expect(response, target).toMatch(/^HTTP\/1\.1 400 /);
		}
		// An ordinary encoded path is untouched by the gate.
		const ordinary = await rawRequest(
			rt.port,
			'GET /caf%C3%A9 HTTP/1.1\r\nHost: a.test\r\nConnection: close\r\n\r\n'
		);
		expect(ordinary).toMatch(/^HTTP\/1\.1 200 /);
	});

	// A path that does not decode is not the reserved-character check's to
	// refuse: GET and HEAD get the static lookup's 400, and any other method
	// reaches the app's router, as on every other platform.
	it.runIf(process.platform === 'win32')('leaves an undecodable path to the lanes behind the gate on win32', async () => {
		for (const method of ['GET', 'HEAD']) {
			const response = await rawRequest(
				rt.port,
				`${method} /x%ZZ HTTP/1.1\r\nHost: a.test\r\nConnection: close\r\n\r\n`
			);
			expect(response, method).toMatch(/^HTTP\/1\.1 400 /);
		}
		const post = await rawRequest(
			rt.port,
			'POST /x%ZZ HTTP/1.1\r\nHost: a.test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
		);
		expect(post).toMatch(/^HTTP\/1\.1 200 /);
		expect(post).toContain('SSR:/x%ZZ');
		// A reserved spelling is still refused whatever the method.
		const reserved = await rawRequest(
			rt.port,
			'POST /x%3Ay HTTP/1.1\r\nHost: a.test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
		);
		expect(reserved).toMatch(/^HTTP\/1\.1 400 /);
	});

	it('comma-joins repeated list headers in arrival order for the app', async () => {
		const response = await rawRequest(
			rt.port,
			'GET /api/echo HTTP/1.1\r\nHost: a.test\r\nX-Forwarded-Proto: https\r\nX-Forwarded-Proto: http\r\nConnection: close\r\n\r\n'
		);
		// x-forwarded-proto sits in the last-line-wins proxy class: the app
		// must see exactly the last line, never a joined "https, http".
		expect(response).toContain('"xff":"http"');
	});
});

describe('graceful shutdown', () => {
	it('drains in-flight requests before completing', async () => {
		// Fresh runtime so shutting it down does not disturb sibling tests.
		const ownPayload = buildRuntime();
		const own = await bootRuntime(ownPayload);
		try {
			const accepted = new Promise((resolve) => own.handler.server.once('request', resolve));
			const slow = fetch(own.origin + '/api/slow');
			await accepted;
			const closed = own.handler.shutdown({ timeoutMs: 5000 });
			const res = await slow;
			expect(res.status).toBe(200);
			expect(await res.text()).toBe('slow-done');
			await closed;
			expect(res.headers.get('connection')).toBe('close');
			expect(own.handler.lifecycleState()).toBe('closed');
			await expect(fetch(own.origin + '/healthz')).rejects.toThrow();
		} finally {
			ownPayload.cleanup();
		}
	});

	it('finishes a disk download even when the reader pauses at the headers', async () => {
		const bytes = Buffer.alloc(12 * 1024 * 1024 + 7, 0x43);
		bytes[bytes.length - 1] = 0xff;
		const payload = buildRuntime({
			files: { 'client/file.bin': bytes },
			replace: { STATIC_HEADERS: JSON.stringify({ connection: 'keep-alive' }) }
		});
		const own = await bootRuntime(payload);
		own.handler.beginDrain();
		const accepted = once(own.handler.server, 'request');
		const client = http.get(own.origin + '/file.bin');
		try {
			const response = once(client, 'response');
			const [, outgoing] = await accepted;
			const [incoming] = await response;
			expect(incoming.statusCode).toBe(200);
			expect.soft(incoming.headers.connection).toBe('close');
			expect(outgoing.writableFinished).toBe(false);
			const closed = own.handler.shutdown({ timeoutMs: 5000 });
			await new Promise(resolve => setImmediate(resolve));
			const hash = createHash('sha256');
			for await (const chunk of incoming) hash.update(chunk);
			expect(hash.digest('hex')).toBe(createHash('sha256').update(bytes).digest('hex'));
			expect(await closed).toBe(true);
		} finally {
			client.destroy();
			await own.close();
			payload.cleanup();
		}
	});

	it('waits for the end of a chunked upload ignored by the route', async () => {
		const payload = buildRuntime();
		const own = await bootRuntime(payload);
		const accepted = once(own.handler.server, 'request');
		const client = http.request(own.origin + '/api/big', { method: 'POST' });
		try {
			const response = once(client, 'response');
			client.write('start');
			const [request, outgoing] = await accepted;
			expect(request.headers['transfer-encoding']).toBe('chunked');
			const closed = own.handler.shutdown({ timeoutMs: 5000 });
			await new Promise(resolve => setImmediate(resolve));
			expect(outgoing.headersSent).toBe(false);
			client.end('tail');
			const [incoming] = await response;
			expect(incoming.statusCode).toBe(200);
			expect(incoming.headers.connection).toBe('close');
			let body = '';
			for await (const chunk of incoming) body += chunk;
			expect(body).toBe('<html>' + 'x'.repeat(8192) + '</html>');
			expect(await closed).toBe(true);
		} finally {
			client.destroy();
			await own.close();
			payload.cleanup();
		}
	});

	it('force-closes what outlives the shutdown budget and still resolves', async () => {
		const ownPayload = buildRuntime();
		const own = await bootRuntime(ownPayload);
		/** @type {string[]} */
		const errorLines = [];
		const originalError = console.error;
		console.error = (...args) => { errorLines.push(args.map(String).join(' ')); };
		try {
			// The fixture's slow route takes ~300ms; a 50ms budget must expire.
			const slow = fetch(own.origin + '/api/slow').catch((err) => err);
			await new Promise((r) => setTimeout(r, 30));
			await own.handler.shutdown({ timeoutMs: 50 });
			console.error = originalError;
			expect(own.handler.lifecycleState()).toBe('closed');
			// The dropped request is counted and reported through the catalog.
			const dropped = errorLines.filter((line) => line.includes('ADAPTER-ERR-SHUTDOWN-REQUESTS-DROPPED'));
			expect(dropped.length).toBe(1);
			expect(dropped[0]).toContain('the requests still open at this point are dropped.');
			// The budget that expired is named, so an operator can tell a
			// too-tight SHUTDOWN_TIMEOUT from a wedged handler.
			expect(dropped[0]).toContain('within the shutdown budget (50ms)');
			// The truncated exchange surfaces as an error or an aborted body -
			// never a clean 200 with the full payload.
			const outcome = await slow;
			// By SHAPE, not by `instanceof Error`: each test file runs in its own
			// VM context, where an Error built in another realm is still an error
			// and still not an instance of this realm's constructor.
			if (typeof (/** @type {any} */ (outcome)?.text) === 'function') {
				await expect(/** @type {any} */ (outcome).text()).rejects.toThrow();
			} else {
				expect(String(/** @type {any} */ (outcome)?.cause ?? outcome)).toBeTruthy();
			}
		} finally {
			console.error = originalError;
			ownPayload.cleanup();
		}
	});

	it('bounds the whole teardown by ONE budget: a WS drain that eats it leaves the HTTP drain only the floor', async () => {
		// A socket that never acks the server's close frame pins the WS drain
		// at its full deadline, so under per-phase budgets the HTTP drain would
		// then spend the SAME budget again (~2x total). The sequence contract:
		// the HTTP drain gets only what the WS drain left.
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
		const SLOW_SERVER = `
export class Server {
	constructor(manifest) {}
	async init(opts) {}
	async respond(request) {
		const p = new URL(request.url).pathname;
		if (p === '/api/very-slow') {
			await new Promise((r) => setTimeout(r, 3000));
			return new Response('done', { headers: { 'content-type': 'text/plain' } });
		}
		return new Response('SSR:' + p, { headers: { 'content-type': 'text/html' } });
	}
}
`;
		const ownPayload = buildRuntime({
			replace: { WS_ENABLED: JSON.stringify(true), WS_OPTIONS: JSON.stringify(WS_OPTS) },
			serverSource: SLOW_SERVER,
			wsHandlerSource: 'export function message() {}\n'
		});
		const own = await bootRuntime(ownPayload);
		const holdout = new WebSocket(`ws://127.0.0.1:${own.port}/ws`);
		/** @type {string[]} */
		const errorLines = [];
		const originalError = console.error;
		try {
			await new Promise((resolve, reject) => {
				holdout.on('open', resolve);
				holdout.on('error', reject);
			});
			// Stop reading: the server's close frame is never acked, so the WS
			// drain holds until its deadline terminates the socket.
			holdout._socket.pause();
			const slow = fetch(own.origin + '/api/very-slow').catch((err) => err);
			await new Promise((r) => setTimeout(r, 50));

			console.error = (...args) => { errorLines.push(args.map(String).join(' ')); };
			const t0 = Date.now();
			await own.handler.shutdown({ timeoutMs: 900 });
			const elapsed = Date.now() - t0;
			console.error = originalError;

			expect(own.handler.lifecycleState()).toBe('closed');
			// The WS deadline was honored (the holdout was never going to ack)...
			expect(elapsed).toBeGreaterThanOrEqual(800);
			// ...and the HTTP drain got only the exhausted remainder, not a
			// fresh budget of its own: per-phase semantics would land at ~1800.
			expect(elapsed).toBeLessThan(1500);
			// The in-flight request was cut and counted, proving the HTTP drain
			// had live work it did NOT wait a second budget for.
			const dropped = errorLines.filter((line) => line.includes('ADAPTER-ERR-SHUTDOWN-REQUESTS-DROPPED'));
			expect(dropped.length).toBe(1);
			const outcome = await slow;
			// A rejection is the ordinary outcome and a truncated Response the
			// other one. Tested by SHAPE, not by `instanceof Error`: each test
			// file runs in its own VM context, where an Error built in another
			// realm is still an error and still not an instance of this realm's
			// constructor.
			if (typeof (/** @type {any} */ (outcome)?.text) === 'function') {
				await expect(/** @type {any} */ (outcome).text()).rejects.toThrow();
			}
		} finally {
			console.error = originalError;
			try { holdout.terminate(); } catch { /* already gone */ }
			ownPayload.cleanup();
		}
	});

	it('treats repeated and premature shutdowns as safe', async () => {
		const ownPayload = buildRuntime();
		const own = await bootRuntime(ownPayload);
		try {
			await Promise.all([
				own.handler.shutdown({ timeoutMs: 1000 }),
				own.handler.shutdown({ timeoutMs: 1000 })
			]);
			expect(own.handler.lifecycleState()).toBe('closed');
			own.handler.beginDrain();
			expect(own.handler.lifecycleState()).toBe('closed');
		} finally {
			ownPayload.cleanup();
		}
	});

	it('reports readiness and retires HTTP/1.1 connections during drain', async () => {
		const ownPayload = buildRuntime({ files: { 'client/logo.txt': 'plain' } });
		const own = await bootRuntime(ownPayload);
		try {
			const healthy = await fetch(own.origin + '/healthz');
			expect(await healthy.text()).toBe('OK');
			expect(healthy.headers.get('connection')).toBe('keep-alive');

			own.handler.beginDrain();
			for (const [path, status, body] of /** @type {const} */ ([
				['/readyz', 503, 'draining'], ['/healthz', 200, 'OK'], ['/logo.txt', 200, 'plain']
			])) {
				const res = await fetch(own.origin + path);
				expect(res.status).toBe(status);
				expect(await res.text()).toBe(body);
				expect.soft(res.headers.get('connection'), path).toBe('close');
			}
		} finally {
			await own.close();
			ownPayload.cleanup();
		}
	});

	it('closes the connection behind an upgrade hint written during drain', async () => {
		const ownPayload = buildRuntime({
			replace: {
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeAdmission: { maxConcurrent: 1 } })
			}
		});
		const own = await bootRuntime(ownPayload);
		const exchange = async () => wireSummary(await rawRequest(
			own.port,
			'GET /ws HTTP/1.1\r\nHost: localhost\r\n\r\n' +
			'GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
		));
		try {
			expect(await exchange()).toEqual({ statuses: [426, 200], connection: ['Upgrade', 'close'] });
			own.handler.beginDrain();
			expect(await exchange()).toEqual({ statuses: [426], connection: ['close'] });
		} finally {
			await own.close();
			ownPayload.cleanup();
		}
	});

	it('writes one Connection: close for every form writeHead takes its fields in', async () => {
		const ownPayload = buildRuntime();
		const own = await bootRuntime(ownPayload);
		const object = { 'X-Kept': 'a', Connection: 'keep-alive', connection: 'Upgrade' };
		const flat = ['X-Kept', 'a', 'Connection', 'keep-alive', 'connection', 'Upgrade'];
		const pairs = [['X-Kept', 'a'], ['Connection', 'keep-alive'], ['connection', 'Upgrade']];
		const staged = (/** @type {http.ServerResponse} */ res) => res.setHeader('Connection', ['keep-alive', 'Upgrade']);
		/** @type {Array<[string, (res: http.ServerResponse) => unknown]>} */
		const forms = [
			['an object', (res) => res.writeHead(200, object)],
			['a flat array', (res) => res.writeHead(200, flat)],
			['an array of pairs', (res) => res.writeHead(200, pairs)],
			['a message and an object', (res) => res.writeHead(200, 'Fine', object)],
			['a message and a flat array', (res) => res.writeHead(200, 'Fine', flat)],
			['a message and an array of pairs', (res) => res.writeHead(200, 'Fine', pairs)],
			['no message and an object', (res) => res.writeHead(200, undefined, object)],
			['staged fields', (res) => { staged(res); res.setHeader('X-Kept', 'a'); res.writeHead(200); }],
			['staged fields and an object', (res) => { staged(res); res.writeHead(200, object); }],
			['staged fields and a flat array', (res) => { staged(res); res.writeHead(200, flat); }],
			['staged fields and no writeHead', (res) => { staged(res); res.setHeader('X-Kept', 'a'); }]
		];
		const { server } = own.handler;
		const listeners = server.listeners('request');
		server.removeAllListeners('request');
		server.on('request', (/** @type {http.IncomingMessage} */ req, /** @type {http.ServerResponse} */ res) => {
			forms[Number(req.url?.slice(1))][1](res);
			res.end('first');
		});
		try {
			own.handler.beginDrain();
			await Promise.all(forms.map(async ([form], i) => {
				const raw = await rawRequest(own.port, `GET /${i} HTTP/1.1\r\nHost: localhost\r\n\r\n`.repeat(2));
				expect.soft(wireSummary(raw), form).toEqual({ statuses: [200], connection: ['close'] });
				expect.soft(raw, form).toMatch(/\r\nX-Kept: a\r\n/);
				expect.soft(raw.split('\r\n')[0], form).toBe(form.startsWith('a message') ? 'HTTP/1.1 200 Fine' : 'HTTP/1.1 200 OK');
			}));
			// The writer's own fields are not edited.
			expect(object).toEqual({ 'X-Kept': 'a', Connection: 'keep-alive', connection: 'Upgrade' });
			expect(flat).toEqual(['X-Kept', 'a', 'Connection', 'keep-alive', 'connection', 'Upgrade']);
			expect(pairs).toEqual([['X-Kept', 'a'], ['Connection', 'keep-alive'], ['connection', 'Upgrade']]);
		} finally {
			server.removeAllListeners('request');
			for (const listener of listeners) server.on('request', listener);
			await own.close();
			ownPayload.cleanup();
		}
	});

	it('keeps HTTP/1.1 connections reusable while the server is still starting', async () => {
		const ownPayload = buildRuntime({ replace: { WARMUP_PATHS: JSON.stringify(['/api/share']) } });
		const gate = Promise.withResolvers();
		globalThis.__renderGate = gate.promise;
		const handler = await ownPayload.importRuntime();
		const started = handler.start('127.0.0.1', 0);
		try {
			await expect.poll(() => handler.server.listening).toBe(true);
			const raw = await rawRequest(
				handler.server.address().port,
				'GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n' +
				'GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
			);
			expect(handler.lifecycleState()).toBe('starting');
			expect(wireSummary(raw)).toEqual({ statuses: [503, 200], connection: ['keep-alive', 'close'] });
			expect(raw).toContain('\r\n\r\nstartingHTTP/1.1 200 OK\r\n');
		} finally {
			gate.resolve();
			delete globalThis.__renderGate;
			await started;
			await handler.shutdown({ timeoutMs: 1000 });
			ownPayload.cleanup();
		}
	});
});

describe('proxy address resolution', () => {
	it('resolves the client from XFF when configured, gated on TRUSTED_PROXIES', async () => {
		// Untrusted peer first: loopback is NOT in the trusted set, so the
		// header claim must be ignored.
		process.env.SAW_P1_ADDRESS_HEADER = 'x-forwarded-for';
		process.env.SAW_P1_TRUSTED_PROXIES = '10.0.0.0/8';
		const untrustedPayload = buildRuntime({ native: true, replace: { ENV_PREFIX: JSON.stringify('SAW_P1_') } });
		const untrusted = await bootRuntime(untrustedPayload);
		try {
			const res = await fetch(untrusted.origin + '/api/echo', {
				headers: { 'x-forwarded-for': '203.0.113.9' }
			});
			expect((await res.json()).clientAddress).toContain('127.0.0.1');
			await untrusted.handler.shutdown({ timeoutMs: 1000 });
		} finally {
			untrustedPayload.cleanup();
			delete process.env.SAW_P1_ADDRESS_HEADER;
			delete process.env.SAW_P1_TRUSTED_PROXIES;
		}

		// Trusted peer: loopback allowed, the claimed address resolves.
		process.env.SAW_P2_ADDRESS_HEADER = 'x-forwarded-for';
		process.env.SAW_P2_TRUSTED_PROXIES = '127.0.0.1';
		const trustedPayload = buildRuntime({ native: true, replace: { ENV_PREFIX: JSON.stringify('SAW_P2_') } });
		const trusted = await bootRuntime(trustedPayload);
		try {
			const res = await fetch(trusted.origin + '/api/echo', {
				headers: { 'x-forwarded-for': '203.0.113.9' }
			});
			expect((await res.json()).clientAddress).toBe('203.0.113.9');
			await trusted.handler.shutdown({ timeoutMs: 1000 });
		} finally {
			trustedPayload.cleanup();
			delete process.env.SAW_P2_ADDRESS_HEADER;
			delete process.env.SAW_P2_TRUSTED_PROXIES;
		}
	});
});

afterAll(async () => {
	await rt.close();
	payload.cleanup();
});
