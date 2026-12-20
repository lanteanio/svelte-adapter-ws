// Integration test for the upgrade-admission wiring. The factory itself
// (createUpgradeAdmission) has unit tests covering its standalone semantics;
// this file complements those by asserting that a real server (the
// createTestServer harness) actually triggers the 503-shed path under a real
// connection storm. Closes the coverage gap between "the factory works" and
// "the wiring works."

import { describe, it, expect, afterEach } from 'vitest';
import { once } from 'node:events';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { startRealRuntime } from './helpers/real-runtime.js';
import { serializeWsOptions } from '../src/index.js';
import { createUpgradeAdmission } from '../src/runtime/utils/upgrade-admission.js';
import { rawUpgrade } from './helpers/raw-upgrade.js';


let server;

// Open a single upgrade. `subprotocol` sets Sec-WebSocket-Protocol so a test
// can route the upgrade through the cursor lane; omit it for an ordinary
// main-lane upgrade. When `socket` is provided, reuse an already-accepted TCP
// socket so a burst lands in one event-loop turn on Linux (where libuv accepts
// at most one new connection per epoll turn).
async function attemptUpgrade(url, subprotocol, headers, socket) {
	const { WebSocket } = await import('ws');
	return await new Promise((resolve) => {
		const opts = {};
		if (headers) opts.headers = headers;
		if (socket) opts.createConnection = () => socket;
		const ws = new WebSocket(url, subprotocol || undefined, Object.keys(opts).length ? opts : undefined);
		const result = { opened: false, status: null, body: '', headers: null, ws: null };
		ws.on('open', () => { result.opened = true; result.ws = ws; resolve(result); });
		ws.on('unexpected-response', (_req, res) => {
			result.status = res.statusCode;
			result.headers = res.headers;
			const chunks = [];
			res.on('data', (c) => chunks.push(c));
			res.on('end', () => { result.body = Buffer.concat(chunks).toString('utf8'); resolve(result); });
			res.on('error', () => { result.body = Buffer.concat(chunks).toString('utf8'); resolve(result); });
		});
		ws.on('error', () => {
			if (result.status === null && !result.opened) resolve(result);
		});
	});
}

// Pre-connect `count` sockets and complete one keep-alive /healthz round-trip
// on each so every socket is already accepted by the server before the upgrade
// burst writes simultaneously.
async function burstUpgrades(srv, count) {
	const { default: net } = await import('node:net');
	const sockets = [];
	for (let i = 0; i < count; i++) {
		sockets.push(await new Promise((resolve, reject) => {
			const sock = net.connect(srv.port, '127.0.0.1');
			sock.once('error', reject);
			sock.once('connect', () => {
				sock.write(`GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:${srv.port}\r\n\r\n`);
				let buf = '';
				const onData = (chunk) => {
					buf += chunk.toString('latin1');
					const end = buf.indexOf('\r\n\r\n');
					if (end >= 0 && buf.length >= end + 6) {
						sock.off('data', onData);
						sock.off('error', reject);
						resolve(sock);
					}
				};
				sock.on('data', onData);
			});
		}));
	}
	return Promise.all(sockets.map((sock) => attemptUpgrade(srv.wsUrl, undefined, undefined, sock)));
}

const CURSOR_SUBPROTOCOL = 'svelte-realtime-cursor';

describe('connection budgets on the built runtime', () => {
	it.each([0, 1])('returns address capacity on disconnect before a pending hook settles (worker limit %i)', async maxConnections => {
		const { WebSocket } = await import('ws');
		const slot = Symbol.for('test.address-admission');
		let release, enter;
		const started = new Promise(resolve => { enter = resolve; });
		const parked = new Promise(resolve => { release = resolve; });
		globalThis[slot] = () => { enter(); return parked; };
		const payload = buildRuntime({
			replace: {
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({
					allowedOrigins: '*', upgradeRateLimit: 0, upgradeTimeout: 0,
					upgradeAdmission: { maxConnections, maxConnectionsPerIp: 1 }
				})
			},
			wsHandlerSource: `
				export function upgrade({ headers }) {
					if (headers['x-park']) return globalThis[Symbol.for('test.address-admission')]();
					return {};
				}
			`
		});
		const runtime = await bootRuntime(payload);
		const url = 'ws://127.0.0.1:' + runtime.port + '/ws';
		const pending = new WebSocket(url, { headers: { 'x-park': 'yes' } });
		pending.on('error', () => {});
		let replacement;
		try {
			await started;
			expect((await attemptUpgrade(url)).status).toBe(maxConnections ? 503 : 429);
			pending.terminate();
			await expect.poll(async () => {
				const attempt = await attemptUpgrade(url);
				replacement = attempt.ws;
				return attempt.opened;
			}, { timeout: 1500 }).toBe(true);
			release({});
			const pong = once(replacement, 'pong');
			replacement.ping();
			await pong;
			expect((await attemptUpgrade(url)).status).toBe(maxConnections ? 503 : 429);
		} finally {
			release({});
			pending.terminate();
			replacement?.terminate();
			delete globalThis[slot];
			await runtime.close();
			payload.cleanup();
		}
	});


	it('counts resolved addresses separately and requires a message only when configured', async () => {
		const app = await startRealRuntime({
			variant: 'addresscapacity',
			env: { ADDRESS_HEADER: 'x-client-ip', TRUSTED_PROXIES: '127.0.0.1' }
		});
		const clients = [];
		const open = async ip => {
			const reply = await attemptUpgrade(app.wsUrl, undefined, { 'x-client-ip': ip });
			if (reply.ws) clients.push(reply.ws);
			return reply;
		};
		try {
			const active = (await open('192.0.2.1')).ws;
			active.send(JSON.stringify({ type: 'subscribe', topic: 'notes' }));
			expect((await open('192.0.2.1')).status).toBe(429);
			const idle = (await open('192.0.2.2')).ws;
			const closed = once(idle, 'close');
			expect((await open('192.0.2.3')).status).toBe(503);
			const pong = once(idle, 'pong');
			idle.ping('present');
			expect((await pong)[0].toString()).toBe('present');
			const [code, reason] = await closed;
			expect([code, reason.toString()]).toEqual([1008, 'First message timeout']);
			expect((await open('192.0.2.1')).status).toBe(429);
			expect((await open('192.0.2.2')).opened).toBe(true);
		} finally {
			for (const ws of clients) ws.terminate();
			await app.stop();
		}
	}, 60000);
});

describe('upgrade-admission wiring on createTestServer', () => {
	it.each(['maxConnectionsPerIp', 'firstMessageTimeoutMs'])('validates %s at build and startup', option => {
		for (const value of [-1, 0.5, Infinity, '0', null, ...(option === 'firstMessageTimeoutMs' ? [2 ** 31] : [])]) {
			const upgradeAdmission = { [option]: value };
			expect(() => serializeWsOptions({ upgradeAdmission }, false)).toThrow(option);
			expect(() => createUpgradeAdmission(upgradeAdmission)).toThrow(option);
		}
		for (const value of [0, 100]) {
			const upgradeAdmission = { [option]: value };
			expect(serializeWsOptions({ upgradeAdmission }, false).upgradeAdmission).toEqual(upgradeAdmission);
		}
	});

	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('accepts every connection when admission is disabled (default)', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer();

		const results = await Promise.all(
			Array.from({ length: 8 }, () => attemptUpgrade(server.wsUrl))
		);
		expect(results.every(r => r.opened)).toBe(true);
		expect(results.every(r => r.status === null)).toBe(true);

		for (const r of results) r.ws?.close();
	});

	it('sheds with 503 when concurrent in-flight exceeds maxConcurrent (no upgrade hook)', async () => {
		const { createTestServer } = await import('../src/testing.js');
		// Slow the synchronous upgrade enough to keep multiple in flight
		// at once so tryAcquire actually contends. With no user upgrade
		// handler the upgrade is otherwise instantaneous.
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 2, perTickBudget: 1 }
		});

		// Fire a burst much larger than maxConcurrent. With perTickBudget=1,
		// admit() defers via setImmediate, holding the in-flight slot long
		// enough for follow-on upgrades in the same tick to see capacity
		// pressure and shed via tryAcquire's 503 path.
		const results = await burstUpgrades(server, 30);

		const opened = results.filter(r => r.opened);
		const shed = results.filter(r => r.status === 503);

		// Some opened (admission lets traffic through across ticks), some
		// shed with 503 (admission rejected the in-flight surplus).
		expect(opened.length).toBeGreaterThan(0);
		expect(shed.length).toBeGreaterThan(0);
		// Every result is one of the two terminal states; nothing hangs.
		expect(opened.length + shed.length).toBe(results.length);

		for (const r of opened) r.ws?.close();
	});

	it('sheds a pacing-only burst when the finite deferred queue is full', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			upgradeAdmission: { perTickBudget: 1, maxDeferred: 0 }
		});

		const results = await burstUpgrades(server, 30);
		const opened = results.filter((r) => r.opened);
		const shed = results.filter((r) => r.status === 503);

		expect(opened.length).toBeGreaterThan(0);
		expect(shed.length).toBeGreaterThan(0);
		expect(opened.length + shed.length).toBe(results.length);

		for (const r of opened) r.ws?.close();
	});

	it('sheds with 503 against a slow user upgrade hook (in-flight stays held while async)', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 2 },
			handler: {
				// 80ms async block keeps each upgrade in-flight long enough
				// for the burst's follow-on connections to see contention.
				upgrade: async () => {
					await new Promise((r) => setTimeout(r, 80));
					return {};
				}
			}
		});

		const results = await Promise.all(
			Array.from({ length: 12 }, () => attemptUpgrade(server.wsUrl))
		);

		const shed = results.filter(r => r.status === 503).length;
		const opened = results.filter(r => r.opened).length;

		// At most maxConcurrent (2) can be in-flight at any moment. With
		// 12 simultaneous attempts and 80ms each, the surplus (10) gets
		// shed before the slow hook even starts running.
		expect(shed).toBeGreaterThanOrEqual(8);
		expect(opened).toBeLessThanOrEqual(4);
		expect(opened + shed).toBe(results.length);

		for (const r of results) r.ws?.close();
	});

	it('shed responses use the documented status text', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 1 },
			handler: {
				upgrade: async () => { await new Promise((r) => setTimeout(r, 60)); return {}; }
			}
		});

		// One holds the slot; subsequent attempts should be shed with 503.
		const burst = await Promise.all(
			Array.from({ length: 5 }, () => attemptUpgrade(server.wsUrl))
		);
		const shed = burst.find(r => r.status === 503);
		expect(shed).toBeDefined();
		expect(shed.status).toBe(503);

		for (const r of burst) r.ws?.close();
	});

	it('releases the in-flight slot after the upgrade completes (no permanent capacity loss)', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 1 }
		});

		// First batch fills capacity; some succeed, some shed.
		await Promise.all(Array.from({ length: 5 }, () => attemptUpgrade(server.wsUrl)))
			.then(rs => rs.forEach(r => r.ws?.close()));

		// After the dust settles, capacity should be fully released.
		await new Promise(r => setTimeout(r, 50));

		// A fresh quiet attempt must succeed - if release() were buggy and
		// in-flight stuck above max, we would shed with 503 here too.
		const fresh = await attemptUpgrade(server.wsUrl);
		expect(fresh.opened).toBe(true);
		fresh.ws?.close();
	});

	it('keeps maxConcurrent scoped to handshakes, so sequential held sockets still open', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 1 }
		});

		// Each handshake completes before the next begins, but every accepted
		// socket remains open. maxConcurrent is intentionally NOT a live-socket
		// cap and must retain that established behavior.
		const held = [];
		for (let i = 0; i < 4; i++) held.push(await attemptUpgrade(server.wsUrl));
		expect(held.every((result) => result.opened)).toBe(true);
		for (const result of held) result.ws?.close();
	});

	it('cancels the deadline on first data or close, and leaves receive-only sockets usable by default', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({ upgradeAdmission: { maxConnectionsPerIp: 2, firstMessageTimeoutMs: 500 } });
		const plain = await createTestServer({ upgradeAdmission: { maxConnectionsPerIp: 0, firstMessageTimeoutMs: 0 } });
		try {
			const reader = (await attemptUpgrade(plain.wsUrl)).ws;
			const early = (await attemptUpgrade(server.wsUrl)).ws;
			early.close();
			await once(early, 'close');
			const active = (await attemptUpgrade(server.wsUrl)).ws;
			active.send(Buffer.from('notes'));
			const idle = (await attemptUpgrade(server.wsUrl)).ws;
			expect((await attemptUpgrade(server.wsUrl)).status).toBe(429);
			expect((await once(idle, 'close'))[0]).toBe(1008);
			for (const ws of [reader, active]) {
				const pong = once(ws, 'pong');
				ws.ping('ready');
				expect((await pong)[0].toString()).toBe('ready');
				ws.close();
			}
		} finally { await plain.close(); }
	});

	it('counts pending upgrades and releases the original address on refusal and close', async () => {
		const { createTestServer } = await import('../src/testing.js');
		let entered, answer;
		const pending = new Promise(resolve => { entered = resolve; });
		const decision = new Promise(resolve => { answer = resolve; });
		let calls = 0;
		server = await createTestServer({
			upgradeAdmission: { maxConnectionsPerIp: 1 },
			handler: { upgrade() {
				if (++calls === 1) { entered(); return decision; }
				return { remoteAddress: 'application value' };
			} }
		});
		const first = attemptUpgrade(server.wsUrl);
		await pending;
		try {
			expect((await attemptUpgrade(server.wsUrl)).status).toBe(429);
			expect(calls).toBe(1);
		} finally { answer(false); }
		expect((await first).status).toBe(401);
		const { ws } = await attemptUpgrade(server.wsUrl);
		expect((await attemptUpgrade(server.wsUrl)).status).toBe(429);
		ws.close();
		await once(ws, 'close');
		const replacement = await attemptUpgrade(server.wsUrl);
		expect(replacement.opened).toBe(true);
		replacement.ws.close();
	});

	it('holds maxConnections permits for the full socket lifetime and reopens after close', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 1, maxConnections: 2 }
		});

		const first = await attemptUpgrade(server.wsUrl);
		const second = await attemptUpgrade(server.wsUrl);
		expect(first.opened).toBe(true);
		expect(second.opened).toBe(true);

		// Both handshakes are over, but their sockets are deliberately held.
		// A handshake-only counter would now be zero and admit this third socket.
		const crossed = await attemptUpgrade(server.wsUrl);
		expect(crossed.opened).toBe(false);
		expect(crossed.status).toBe(503);
		expect(crossed.body).toBe('Server is at upgrade capacity, please retry');

		await new Promise((resolve) => {
			first.ws.once('close', resolve);
			first.ws.close();
		});

		const replacement = await attemptUpgrade(server.wsUrl);
		expect(replacement.opened).toBe(true);
		second.ws?.close();
		replacement.ws?.close();
	});
});

describe('cursor-lane admission on createTestServer', () => {
	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('treats a cursor-subprotocol upgrade as ordinary when the lane is disabled', async () => {
		const { createTestServer } = await import('../src/testing.js');
		// No cursorLane configured: the subprotocol carries no lane meaning, the
		// upgrade goes through the main path like any other.
		server = await createTestServer({ upgradeAdmission: { maxConcurrent: 4 } });

		const r = await attemptUpgrade(server.wsUrl, CURSOR_SUBPROTOCOL);
		expect(r.opened).toBe(true);
		r.ws?.close();
	});

	it('sheds a cursor upgrade with 503 when the cursor sub-budget is saturated while the main lane still admits', async () => {
		const { createTestServer } = await import('../src/testing.js');
		// maxConcurrent 8 with a 0.25 fraction reserves 2 cursor slots. Hold each
		// upgrade in flight via a slow hook so a burst contends.
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 8, cursorLane: { fraction: 0.25 } },
			handler: {
				upgrade: async () => { await new Promise((r) => setTimeout(r, 80)); return {}; }
			}
		});

		// A burst of cursor upgrades. Only two cursor slots exist, so the surplus
		// must shed with 503 even though the main ceiling (8) is far from full.
		const cursorResults = await Promise.all(
			Array.from({ length: 8 }, () => attemptUpgrade(server.wsUrl, CURSOR_SUBPROTOCOL))
		);
		const cursorShed = cursorResults.filter((r) => r.status === 503);
		expect(cursorShed.length).toBeGreaterThan(0);
		// The cursor reject is a bare 503, never the holding page - but it
		// backs off like every other refusal: the cursor lane carries the same
		// jittered Retry-After, so a client honoring the header never reads
		// this lane as "retry immediately" while the same condition tells the
		// main lane to wait.
		for (const r of cursorShed) {
			expect(r.body).toBe('Server is at upgrade capacity, please retry');
			const seconds = Number(r.headers['retry-after']);
			expect(Number.isInteger(seconds)).toBe(true);
			expect(seconds).toBeGreaterThanOrEqual(2);
			expect(seconds).toBeLessThanOrEqual(3);
		}

		// While cursor upgrades shed, a main-lane upgrade in the same window is
		// still admitted - the cursor lane never starves the main lane.
		const main = await attemptUpgrade(server.wsUrl);
		expect(main.opened).toBe(true);
		main.ws?.close();

		for (const r of cursorResults) r.ws?.close();
	});

	it('refuses a cursor upgrade with a bare 503 under a pinned siege (never the holding page) while main is also refused', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 50, cursorLane: { fraction: 0.25 } },
			protection: 'siege'
		});

		// Even with an HTML Accept (which would steer a normal browser upgrade to
		// the holding page), a cursor upgrade under siege must still get the bare
		// 503, never the 200 page - a worker is never a browser, so the cursor
		// lane never renders HTML.
		const cursor = await attemptUpgrade(server.wsUrl, CURSOR_SUBPROTOCOL, { Accept: 'text/html' });
		expect(cursor.opened).toBe(false);
		expect(cursor.status).toBe(503);
		expect(cursor.body).toBe('Server is at upgrade capacity, please retry');
		// Under siege the cursor refusal carries the siege-widened band on the
		// default base: 2 + floor(random() * max(2, ceil(2 * 1.5))) -> 2..4.
		const cursorSeconds = Number(cursor.headers['retry-after']);
		expect(Number.isInteger(cursorSeconds)).toBe(true);
		expect(cursorSeconds).toBeGreaterThanOrEqual(2);
		expect(cursorSeconds).toBeLessThanOrEqual(4);

		// The main lane is also refused under siege.
		const main = await attemptUpgrade(server.wsUrl);
		expect(main.opened).toBe(false);
	});

	it('does not leak cursor-lane slots across a 401 rejection (a freed sub-budget admits later cursor upgrades)', async () => {
		const { createTestServer } = await import('../src/testing.js');
		// One cursor slot. A hook that rejects the first cursor upgrade must
		// release the cursor slot so the next cursor upgrade is admitted.
		let calls = 0;
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 4, cursorLane: { fraction: 0.25 } },
			handler: {
				upgrade: async () => {
					calls++;
					if (calls === 1) return false; // 401: the cursor slot must be freed
					return {};
				}
			}
		});

		const rejected = await attemptUpgrade(server.wsUrl, CURSOR_SUBPROTOCOL);
		expect(rejected.status).toBe(401);

		// Let the release settle, then a fresh cursor upgrade must succeed - if
		// the 401 path had not released the cursor slot, the single-slot lane
		// would now be permanently full.
		await new Promise((r) => setTimeout(r, 30));
		const fresh = await attemptUpgrade(server.wsUrl, CURSOR_SUBPROTOCOL);
		expect(fresh.opened).toBe(true);
		fresh.ws?.close();
	});
});


const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Every refusal between taking a slot and accepting has to hand that slot back,
// and each return sits on its own branch. Nothing else here can cover for them:
// the harness answers an upgrade through a response object and arms its abort
// callback only after these branches have run, so a served refusal never fires
// it. A deleted release is therefore a permanent one, and the next handshake
// under a one-slot ceiling is what says so.
describe('a refused upgrade returns its harness slot', () => {
	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('recovers after a duplicate-header 400', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({ upgradeAdmission: { maxConcurrent: 1 } });

		const refused = await rawUpgrade(server.port, [
			'GET /ws HTTP/1.1',
			`Host: 127.0.0.1:${server.port}`,
			'Upgrade: websocket',
			'Connection: Upgrade',
			'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
			'Sec-WebSocket-Version: 13',
			'Content-Type: text/plain',
			'Content-Type: text/plain'
		]);
		expect(refused).toContain('400');

		const healthy = await attemptUpgrade(server.wsUrl);
		expect(healthy.status).not.toBe(503);
		expect(healthy.opened).toBe(true);
		healthy.ws?.close();
	});

	it('recovers after a connection-ceiling refusal', async () => {
		const { createTestServer } = await import('../src/testing.js');
		// One live connection and one concurrent handshake. The refusal below
		// is charged to the connection ceiling, but it is holding an in-flight
		// slot when it happens - and that half is invisible whenever
		// maxConcurrent is unset, because then nothing counts it.
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 1, maxConnections: 1 }
		});

		const held = await attemptUpgrade(server.wsUrl);
		expect(held.opened).toBe(true);

		const refused = await attemptUpgrade(server.wsUrl);
		expect(refused.opened).toBe(false);
		expect(refused.status).toBe(503);

		await new Promise((resolve) => {
			held.ws.once('close', resolve);
			held.ws.close();
		});
		await sleep(60);

		const replacement = await attemptUpgrade(server.wsUrl);
		expect(replacement.opened).toBe(true);
		replacement.ws?.close();
	});

	it('recovers after a paced upgrade is shed by a full deferral queue', async () => {
		const { createTestServer } = await import('../src/testing.js');
		// One handshake per turn and no queue behind it, so a second upgrade
		// landing in the same turn is shed by the pacer rather than the
		// ceiling. The ceiling of one is what makes a kept slot visible: with
		// no upgrade hook every admitted callback runs and frees its slot
		// synchronously, so nothing else here can be refused for capacity.
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 1, perTickBudget: 1, maxDeferred: 0 }
		});

		const results = await burstUpgrades(server, 30);
		const shed = results.filter((r) => r.status === 503);
		expect(shed.length).toBeGreaterThan(0);
		for (const r of results) r.ws?.close();
		await sleep(60);

		const quiet = await attemptUpgrade(server.wsUrl);
		expect(quiet.status).not.toBe(503);
		expect(quiet.opened).toBe(true);
		quiet.ws?.close();
	});
});
