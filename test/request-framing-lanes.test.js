// Check refusal and accounting over raw sockets. A coding list ending in
// chunked reaches the handler. Whether an empty coding reaches it depends
// on Node's parser. Neither case may keep the connection open.

import http from 'node:http';
import { once } from 'node:events';
import net from 'node:net';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const WS_OPTS = {
	metrics: './metrics.js',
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
	adminAuthAcknowledged: true,
	upgradeAdmission: { maxConcurrent: 10, waitingRoom: { admitCheckPath: '/__admit-check' } }
};

// Counts every counter series in a table the test reads back: the registry
// module is evaluated in this process, so the table is shared.
const REGISTRY_SRC = `
const table = globalThis.__framingCounts ??= new Map();
const noop = { inc() {}, set() {}, observe() {} };
export default {
	counter(name) {
		return {
			inc(labels) {
				const key = name + ' ' + JSON.stringify(labels ?? {});
				table.set(key, (table.get(key) || 0) + 1);
			}
		};
	},
	gauge() { return noop; },
	histogram() { return noop; },
	serialize() { return ''; }
};
`;

const WS_HANDLER = `
export function message() {}
export function authenticate() { return {}; }
export function admin() { return new Response('{"ok":true}', { headers: { 'content-type': 'application/json' } }); }
`;

/** @param {string} reason */
const rejected = (reason) => /** @type {Map<string, number>} */ (globalThis.__framingCounts)
	?.get('upgrade_rejected_total ' + JSON.stringify({ reason })) || 0;

/**
 * One request, the connection left open from this side: what came back and
 * whether the SERVER hung up within the grace window.
 *
 * @param {number} port
 * @param {string[]} lines request line and headers
 * @param {string} [body]
 */
function probe(port, lines, body = '') {
	const wire = [...lines, `Host: 127.0.0.1:${port}`].join('\r\n') + '\r\n\r\n' + body;
	return new Promise((resolve, reject) => {
		const socket = net.connect(port, '127.0.0.1', () => socket.write(wire));
		let raw = '';
		let closedByServer = false;
		const timer = setTimeout(() => socket.destroy(), 1000);
		socket.on('data', (chunk) => { raw += chunk.toString('latin1'); });
		socket.on('end', () => { closedByServer = true; });
		socket.on('error', (err) => {
			if (/** @type {any} */ (err).code === 'ECONNRESET') { closedByServer = true; return; }
			clearTimeout(timer);
			reject(err);
		});
		socket.on('close', () => {
			clearTimeout(timer);
			const at = raw.indexOf('\r\n\r\n');
			const head = at < 0 ? raw : raw.slice(0, at);
			resolve({
				status: (head.match(/^HTTP\/1\.1 (\d{3})/) || [])[1],
				statuses: [...raw.matchAll(/HTTP\/1\.1 (\d{3})/g)].map((m) => m[1]),
				lines: head.split('\r\n').slice(1).map((l) => l.toLowerCase()),
				body: at < 0 ? '' : raw.slice(at + 4),
				closedByServer
			});
		});
	});
}

/**
 * Refused with 400, the connection ended by the server, and exactly one
 * `connection: close` line.
 *
 * @param {Awaited<ReturnType<typeof probe>>} answer
 */
function expectRefusedAndClosed(answer) {
	expect(answer.status).toBe('400');
	expect(answer.closedByServer, 'the server ends a connection it can no longer read').toBe(true);
	expect(answer.lines.filter((l) => l.replace(/ /g, '') === 'connection:close')).toHaveLength(1);
}

// Measure parser dispatch independently of the adapter. A parser refusal
// never reaches either the admin writer or the upgrade counters.
const delivered = new Set();
async function measureParser() {
	const server = http.createServer((_req, res) => {
		res.writeHead(204, { connection: 'close' }).end();
	});
	server.on('clientError', (_err, socket) => socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n'));
	server.listen(0, '127.0.0.1');
	await once(server, 'listening');
	try {
		for (const body of ['', 'hello']) {
			const lines = ['GET / HTTP/1.1', 'Transfer-Encoding:'];
			if (body) lines.push('Content-Length: 5');
			const answer = await probe(server.address().port, lines, body);
			expect(['204', '400']).toContain(answer.status);
			if (answer.status === '204') delivered.add(body);
		}
	} finally {
		server.close();
	}
}

function expectAdminRefusal(answer, body) {
	expectRefusedAndClosed(answer);
	expect(answer.body).toBe(delivered.has(body)
		? 'Bad Request'
		: '<h1>Bad Request</h1><hr><i>uWebSockets/20 Server</i>');
}

const LIST = 'Transfer-Encoding: gzip, chunked';
const CHUNKED_AA = '2\r\nAA\r\n0\r\n\r\n';
const HANDSHAKE = [
	'GET /ws HTTP/1.1',
	'Upgrade: websocket',
	'Connection: Upgrade',
	'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
	'Sec-WebSocket-Version: 13'
];

/** @param {Record<string, unknown>} wsOptions */
async function boot(wsOptions) {
	const payload = buildRuntime({
		replace: {
			WS_ENABLED: JSON.stringify(true),
			WS_OPTIONS: JSON.stringify({ ...WS_OPTS, ...wsOptions })
		},
		wsHandlerSource: WS_HANDLER,
		metricsRegistrySource: REGISTRY_SRC,
		files: { 'client/asset.txt': 'asset', 'prerendered/about.html': '<p>about</p>' }
	});
	return { payload, rt: await bootRuntime(payload) };
}

/** @type {any} */ let open;
/** @type {any} */ let sieged;

beforeAll(async () => {
	await measureParser();
	open = await boot({});
	sieged = await boot({ protection: 'siege' });
}, 60000);

afterAll(async () => {
	for (const built of [open, sieged]) {
		await built?.rt.close();
		built?.payload.cleanup();
	}
});

describe('the built runtime refuses a coding list ending in chunked ahead of every lane', () => {
	const LANES = [
		['a built asset', ['GET /asset.txt HTTP/1.1']],
		['a prerendered page', ['GET /about HTTP/1.1']],
		['the liveness probe', ['GET /healthz HTTP/1.1']],
		['the readiness probe', ['GET /readyz HTTP/1.1']],
		['the non-upgrade answer on the WebSocket path', ['GET /ws HTTP/1.1']],
		['the waiting-room poll', ['GET /__admit-check HTTP/1.1']],
		['the authenticate endpoint', ['POST /__ws/auth HTTP/1.1', 'x-requested-with: XMLHttpRequest']],
		['the admin lane', ['GET /__realtime/introspect HTTP/1.1']],
		['an SSR route', ['POST /api/echo HTTP/1.1']]
	];
	for (const [name, lines] of LANES) {
		it(`on ${name}`, async () => {
			// The control: the same request framed plainly chunked is answered.
			const served = await probe(open.rt.port, [...lines, 'Transfer-Encoding: chunked'], CHUNKED_AA);
			expect(served.status, 'plain chunked is answered').not.toBe('400');
			expectRefusedAndClosed(await probe(open.rt.port, [...lines, LIST], CHUNKED_AA));
		});
	}
});

it('refuses coding lists on the zero-config health and readiness fast paths without a metrics registry', async () => {
	const payload = buildRuntime();
	const runtime = await bootRuntime(payload);
	try {
		for (const method of ['GET', 'HEAD']) {
			for (const path of ['/healthz', '/readyz']) {
				const answer = await probe(runtime.port, [method + ' ' + path + ' HTTP/1.1', LIST], CHUNKED_AA);
				expectRefusedAndClosed(answer);
				expect(answer.statuses).toEqual(['400']);
			}
		}
	} finally {
		await runtime.close();
		payload.cleanup();
	}
}, 30000);

describe('every lane refuses an empty Transfer-Encoding', () => {
	for (const [label, framing, body] of [
		['lone', ['Transfer-Encoding:'], ''],
		['alongside Content-Length', ['Transfer-Encoding:', 'Content-Length: 5'], 'hello']
	]) {
		it(`on an SSR route (${label})`, async () => {
			expectRefusedAndClosed(await probe(open.rt.port, ['GET /api/echo HTTP/1.1', ...framing], body));
		});

		it(`on the authenticate endpoint (${label})`, async () => {
			expectRefusedAndClosed(await probe(open.rt.port, [
				'POST /__ws/auth HTTP/1.1', 'x-requested-with: XMLHttpRequest', ...framing
			], body));
		});

		it(`on the admin lane, before dispatch (${label})`, async () => {
			const answer = await probe(open.rt.port, ['GET /__realtime/introspect HTTP/1.1', ...framing], body);
			expectAdminRefusal(answer, body);
		});

		for (const path of ['/healthz', '/readyz']) {
			it(`on ${path} (${label})`, async () => {
				expectRefusedAndClosed(await probe(open.rt.port, [`GET ${path} HTTP/1.1`, ...framing], body));
			});
		}

		it(`on a built asset and a prerendered page (${label})`, async () => {
			for (const path of ['/asset.txt', '/about']) {
				expect((await probe(open.rt.port, [`GET ${path} HTTP/1.1`])).status).toBe('200');
				expectRefusedAndClosed(await probe(open.rt.port, [`GET ${path} HTTP/1.1`, ...framing], body));
			}
		});
	}
});

describe('a repeated non-framing header is refused and keeps its connection', () => {
	const TWO = ['Authorization: Bearer one', 'Authorization: Bearer two'];
	for (const [name, lines] of [
		['an SSR route', ['GET /api/echo HTTP/1.1']],
		['the authenticate endpoint', ['POST /__ws/auth HTTP/1.1', 'x-requested-with: XMLHttpRequest', 'Content-Length: 0']],
		['the admin lane', ['GET /__realtime/introspect HTTP/1.1']]
	]) {
		it(`on ${name}`, async () => {
			const answer = await probe(open.rt.port, [...lines, ...TWO]);
			expect(answer.status).toBe('400');
			expect(answer.closedByServer, 'nothing about it makes the connection unreadable').toBe(false);
			expect(answer.lines.some((l) => l.startsWith('connection: close'))).toBe(false);
		});
	}
});

describe('the handshake answers the framing question first, under its own reason', () => {
	it('ahead of the siege short-circuit', async () => {
		const before = { framing: rejected('ambiguous_framing'), siege: rejected('siege') };
		const plain = await probe(sieged.rt.port, HANDSHAKE);
		expect(plain.status, 'siege refuses every new upgrade').toBe('503');
		const framed = await probe(sieged.rt.port, [...HANDSHAKE, LIST], CHUNKED_AA);
		expect(framed.status, 'framing is answered before the posture').toBe('400');
		expect(framed.closedByServer).toBe(true);
		expect(rejected('ambiguous_framing') - before.framing).toBe(1);
		expect(rejected('siege') - before.siege).toBe(1);
	});

	it('names an empty Transfer-Encoding as framing, not as a duplicate', async () => {
		for (const [framing, body] of [
			[['Transfer-Encoding:'], ''],
			[['Transfer-Encoding:', 'Content-Length: 5'], 'hello']
		]) {
			const before = { framing: rejected('ambiguous_framing'), duplicate: rejected('duplicate_header') };
			const answer = await probe(open.rt.port, [...HANDSHAKE, ...framing], body);
			expectRefusedAndClosed(answer);
			expect(rejected('ambiguous_framing') - before.framing).toBe(Number(delivered.has(body)));
			expect(rejected('duplicate_header') - before.duplicate).toBe(0);
		}
	});

	it('refuses empty Transfer-Encoding (lone and with Content-Length) ahead of siege and malformed_handshake', async () => {
		for (const [framing, body] of [
			[['Transfer-Encoding:'], ''],
			[['Transfer-Encoding:', 'Content-Length: 5'], 'hello']
		]) {
			const beforeSiege = { framing: rejected('ambiguous_framing'), siege: rejected('siege') };
			const siegedAnswer = await probe(sieged.rt.port, [...HANDSHAKE, ...framing], body);
			expectRefusedAndClosed(siegedAnswer);
			expect(rejected('ambiguous_framing') - beforeSiege.framing).toBe(Number(delivered.has(body)));
			expect(rejected('siege') - beforeSiege.siege).toBe(0);

			const beforeMalformed = { framing: rejected('ambiguous_framing'), malformed: rejected('malformed_handshake') };
			const badVersion = [...HANDSHAKE.slice(0, 4), 'Sec-WebSocket-Version: 99', ...framing];
			const malformedAnswer = await probe(open.rt.port, badVersion, body);
			expectRefusedAndClosed(malformedAnswer);
			expect(rejected('ambiguous_framing') - beforeMalformed.framing).toBe(Number(delivered.has(body)));
			expect(rejected('malformed_handshake') - beforeMalformed.malformed).toBe(0);
		}
	});

	it('closes behind a WebSocket path navigation refusal when framing is empty Transfer-Encoding', async () => {
		for (const [framing, body] of [
			[['Transfer-Encoding:'], ''],
			[['Transfer-Encoding:', 'Content-Length: 5'], 'hello']
		]) {
			expectRefusedAndClosed(await probe(open.rt.port, ['GET /ws HTTP/1.1', ...framing], body));
			expectRefusedAndClosed(await probe(sieged.rt.port, ['GET /ws HTTP/1.1', ...framing], body));
		}
	});

	it('never dispatches a follower pipelined behind compound empty Transfer-Encoding + Content-Length', async () => {
		const follower = 'GET /asset.txt HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n';
		for (const [port, lines] of [
			[open.rt.port, ['GET /api/echo HTTP/1.1']],
			[open.rt.port, ['GET /__realtime/introspect HTTP/1.1']],
			[open.rt.port, HANDSHAKE],
			[sieged.rt.port, HANDSHAKE]
		]) {
			const answer = await probe(port, [...lines, 'Transfer-Encoding:', 'Content-Length: 5'], 'hello' + follower);
			expectRefusedAndClosed(answer);
			expect(answer.statuses).toEqual(['400']);
		}
	});

	it('refuses empty Transfer-Encoding ahead of connection_capacity when the gate is full', async () => {
		const { WebSocket } = await import('ws');
		const capped = await boot({ upgradeAdmission: { maxConcurrent: 10, maxConnections: 1 } });
		let held;
		try {
			held = new WebSocket(`ws://127.0.0.1:${capped.rt.port}/ws`);
			await new Promise((resolve, reject) => { held.once('open', resolve); held.once('error', reject); });
			const plain = await probe(capped.rt.port, HANDSHAKE);
			expect(plain.status).toBe('503');
			for (const [framing, body] of [
				[['Transfer-Encoding:'], ''],
				[['Transfer-Encoding:', 'Content-Length: 5'], 'hello']
			]) {
				const before = { framing: rejected('ambiguous_framing'), cap: rejected('connection_capacity') };
				const answer = await probe(capped.rt.port, [...HANDSHAKE, ...framing], body);
				expectRefusedAndClosed(answer);
				expect(rejected('ambiguous_framing') - before.framing).toBe(Number(delivered.has(body)));
				expect(rejected('connection_capacity') - before.cap).toBe(0);
			}
		} finally {
			held?.terminate();
			await capped.rt.close();
			capped.payload.cleanup();
		}
	});

	it('names a repeated identity header as a duplicate', async () => {
		const before = { framing: rejected('ambiguous_framing'), duplicate: rejected('duplicate_header') };
		const answer = await probe(open.rt.port, [...HANDSHAKE, 'Authorization: Bearer one', 'Authorization: Bearer two']);
		expect(answer.status).toBe('400');
		expect(rejected('duplicate_header') - before.duplicate).toBe(1);
		expect(rejected('ambiguous_framing') - before.framing).toBe(0);
	});
});

describe('createTestServer mirrors the refusals', () => {
	/** @type {any} */ let mirror;
	/** @type {any} */ let siegedMirror;
	const counts = new Map();
	const metrics = {
		/** @param {string} name */
		counter(name) {
			return { inc(labels) { const k = name + ' ' + JSON.stringify(labels ?? {}); counts.set(k, (counts.get(k) || 0) + 1); } };
		},
		gauge() { return { set() {} }; },
		histogram() { return { observe() {} }; }
	};
	/** @param {string} reason */
	const mirrored = (reason) => counts.get('upgrade_rejected_total ' + JSON.stringify({ reason })) || 0;

	beforeAll(async () => {
		const { createTestServer } = await import('../src/testing.js');
		const handler = {
			upgrade: () => ({}),
			admin: () => new Response('{"ok":true}', { headers: { 'content-type': 'application/json' } })
		};
		mirror = await createTestServer({ metrics, handler });
		siegedMirror = await createTestServer({ metrics, handler, protection: 'siege', upgradeAdmission: { maxConcurrent: 50 } });
	});

	afterAll(async () => {
		await mirror?.close();
		await siegedMirror?.close();
	});

	it('refuses a coding list ending in chunked on a route answered from the method alone', async () => {
		const served = await probe(mirror.port, ['GET /healthz HTTP/1.1', 'Transfer-Encoding: chunked'], CHUNKED_AA);
		expect(served.status).toBe('200');
		expectRefusedAndClosed(await probe(mirror.port, ['GET /healthz HTTP/1.1', LIST], CHUNKED_AA));
	});

	it('refuses an empty Transfer-Encoding through the admin mirror and hangs up', async () => {
		for (const [framing, body] of [
			[['Transfer-Encoding:'], ''],
			[['Transfer-Encoding:', 'Content-Length: 5'], 'hello']
		]) {
			const answer = await probe(mirror.port, ['GET /__realtime/introspect HTTP/1.1', ...framing], body);
			expectAdminRefusal(answer, body);
		}
	});

	it('refuses ambiguous framing where no route answers, and never reads a follower behind it', async () => {
		const follower = 'GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n';
		for (const line of ['GET /missing HTTP/1.1', 'POST /healthz HTTP/1.1', 'POST /__ws/auth HTTP/1.1', 'GET /ws HTTP/1.1']) {
			const plain = await probe(mirror.port, [line], follower);
			expect(plain.statuses, 'the control keeps its connection').toEqual(['404', '200']);
			for (const [framing, body] of [
				[[LIST], CHUNKED_AA],
				[['Transfer-Encoding:'], ''],
				[['Transfer-Encoding:', 'Content-Length: 5'], 'hello'],
				[['Content-Length: 0', 'Content-Length: 0'], '']
			]) {
				const answer = await probe(mirror.port, [line, ...framing], body + follower);
				expectRefusedAndClosed(answer);
				expect(answer.statuses).toEqual(['400']);
			}
		}
	});

	it('keeps the admin mirror connection for a repeated identity header', async () => {
		const answer = await probe(mirror.port, ['GET /__realtime/introspect HTTP/1.1', 'Authorization: Bearer one', 'Authorization: Bearer two']);
		expect(answer.status).toBe('400');
		expect(answer.closedByServer).toBe(false);
	});

	it('answers the handshake framing question ahead of siege, under its own reason', async () => {
		const before = { framing: mirrored('ambiguous_framing'), siege: mirrored('siege') };
		expect((await probe(siegedMirror.port, HANDSHAKE)).status).toBe('503');
		const framed = await probe(siegedMirror.port, [...HANDSHAKE, LIST], CHUNKED_AA);
		expect(framed.status).toBe('400');
		expect(mirrored('ambiguous_framing') - before.framing).toBe(1);
		expect(mirrored('siege') - before.siege).toBe(1);
	});

	it('names an empty Transfer-Encoding on the handshake as framing across open, siege, and full-gate postures', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const { WebSocket } = await import('ws');
		const cappedMirror = await createTestServer({
			metrics,
			handler: { upgrade: () => ({}) },
			upgradeAdmission: { maxConcurrent: 10, maxConnections: 1 }
		});
		let held;
		try {
			held = new WebSocket(`ws://127.0.0.1:${cappedMirror.port}/ws`);
			await new Promise((resolve, reject) => { held.once('open', resolve); held.once('error', reject); });
			expect((await probe(cappedMirror.port, HANDSHAKE)).status).toBe('503');

			for (const [framing, body] of [
				[['Transfer-Encoding:'], ''],
				[['Transfer-Encoding:', 'Content-Length: 5'], 'hello']
			]) {
				const before = { framing: mirrored('ambiguous_framing'), duplicate: mirrored('duplicate_header') };
				const mirrorAnswer = await probe(mirror.port, [...HANDSHAKE, ...framing], body);
				expectRefusedAndClosed(mirrorAnswer);
				expect(mirrored('ambiguous_framing') - before.framing).toBe(Number(delivered.has(body)));
				expect(mirrored('duplicate_header') - before.duplicate).toBe(0);

				const beforeSiege = { framing: mirrored('ambiguous_framing'), siege: mirrored('siege') };
				const siegedMirrorAnswer = await probe(siegedMirror.port, [...HANDSHAKE, ...framing], body);
				expectRefusedAndClosed(siegedMirrorAnswer);
				expect(mirrored('ambiguous_framing') - beforeSiege.framing).toBe(Number(delivered.has(body)));
				expect(mirrored('siege') - beforeSiege.siege).toBe(0);

				const beforeCap = { framing: mirrored('ambiguous_framing'), cap: mirrored('connection_capacity') };
				const cappedMirrorAnswer = await probe(cappedMirror.port, [...HANDSHAKE, ...framing], body);
				expectRefusedAndClosed(cappedMirrorAnswer);
				expect(mirrored('ambiguous_framing') - beforeCap.framing).toBe(Number(delivered.has(body)));
				expect(mirrored('connection_capacity') - beforeCap.cap).toBe(0);
			}
		} finally {
			held?.terminate();
			await cappedMirror.close();
		}
	});
});
