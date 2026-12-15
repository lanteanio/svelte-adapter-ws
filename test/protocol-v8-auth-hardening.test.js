import { describe, it, expect, afterEach } from 'vitest';
import { AsyncLocalStorage } from 'node:async_hooks';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';
import path from 'node:path';
import WebSocket, { WebSocketServer } from 'ws';
import { encodeValue, decodeValueExact } from '../src/runtime/wire-value.js';
import { buildBinaryFrame, buildBinaryGenerationFrame, createCapCounts } from '../src/runtime/wire.js';
import {
	decodeGameFrame,
	GAME_INGRESS_KIND,
	GAME_INGRESS_SCHEMA_VERSION,
	GAME_FANOUT_SCHEMA_VERSION
} from '../src/runtime/handler/game-ingress.js';
import { readBinaryFrame } from '../src/client-connection.js';
import { createDeliveryAuthorization } from '../src/runtime/utils/delivery-authorization.js';
import { clonePlatform } from '../src/runtime/utils/platform-clone.js';
import { createMessageAdmission } from '../src/runtime/utils/message-admission.js';
import { filterHelloCaps, allowHelloFrame, KNOWN_CAPABILITIES, MAX_UNKNOWN_CAPS_PER_SOCKET, MAX_GLOBAL_UNKNOWN_CAPS } from '../src/runtime/utils/hello-caps.js';
import { releaseIdleCompression } from '../src/runtime/handler/ws-deflate.js';
import { createTestServer } from '../src/testing.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { freePort } from './helpers/real-runtime.js';

const ROOT = fileURLToPath(new URL('..', import.meta.url));
const pkg = JSON.parse(readFileSync(path.join(ROOT, 'package.json'), 'utf8'));
const readme = readFileSync(path.join(ROOT, 'README.md'), 'utf8');

describe('protocol, delivery authorization, V8 hidden classes, and ws hardening', () => {
	const servers = [];

	afterEach(async () => {
		while (servers.length > 0) {
			const s = servers.pop();
			try { await s.close(); } catch { /* ignore */ }
		}
	});

	describe('strict game:1 and game.fanout:1 framing', () => {
		it('decodeValueExact rejects trailing bytes and accepts exact values', () => {
			const exact = encodeValue(['move', { x: 1, y: 2 }]);
			expect(decodeValueExact(exact)).toEqual(['move', { x: 1, y: 2 }]);

			const trailing = new Uint8Array(exact.length + 1);
			trailing.set(exact, 0);
			trailing[exact.length] = 0x00;
			expect(() => decodeValueExact(trailing)).toThrow(RangeError);
		});

		it('decodeGameFrame enforces schemaVersion 1, exact bytes, and 2/3-tuple arity', () => {
			expect(GAME_INGRESS_SCHEMA_VERSION).toBe(1);
			expect(GAME_FANOUT_SCHEMA_VERSION).toBe(1);

			const twoTuple = encodeValue(['move', { x: 3 }]);
			expect(decodeGameFrame(twoTuple, 1)).toEqual({ event: 'move', data: { x: 3 }, id: undefined });
			expect(decodeGameFrame(twoTuple, 0)).toBeNull();
			expect(decodeGameFrame(twoTuple, 2)).toBeNull();

			const trailing = new Uint8Array(twoTuple.length + 1);
			trailing.set(twoTuple, 0);
			expect(decodeGameFrame(trailing, 1)).toBeNull();

			const threeTuple = encodeValue(['shot', { dx: 1 }, 'id-7']);
			expect(decodeGameFrame(threeTuple, 1)).toEqual({ event: 'shot', data: { dx: 1 }, id: 'id-7' });

			// Wrong arity decodes to invalid event/id sentinel so relayClientGame emits game-denied
			const fourTuple = encodeValue(['shot', { dx: 1 }, 'id-7', 'extra']);
			expect(decodeGameFrame(fourTuple, 1)).toEqual({ event: undefined, data: undefined, id: undefined });

			const badId = encodeValue(['shot', { dx: 1 }, 123]);
			expect(decodeGameFrame(badId, 1)).toEqual({ event: 'shot', data: { dx: 1 }, id: 123 });
		});

		it('routes game:1 ingress wrong arity and drops wrong schemaVersion or trailing bytes live', async () => {
			const srv = await createTestServer({
				handler: {
					subscribe() { return true; },
					open(ws, ctx) { ctx.platform.grantPublish(ws, 'room:1'); }
				}
			});
			servers.push(srv);

			const sender = new WebSocket(srv.wsUrl);
			const receiver = new WebSocket(srv.wsUrl);
			await Promise.all([
				new Promise((r, j) => { sender.once('open', r); sender.once('error', j); }),
				new Promise((r, j) => { receiver.once('open', r); receiver.once('error', j); })
			]);
			const received = [];
			const senderMsgs = [];
			receiver.on('message', (data, isBinary) => {
				if (!isBinary) received.push(JSON.parse(data.toString()));
			});
			sender.on('message', (data, isBinary) => {
				if (!isBinary) senderMsgs.push(JSON.parse(data.toString()));
			});

			sender.send(JSON.stringify({ type: 'hello', caps: ['wire.ingress:1'] }));
			receiver.send(JSON.stringify({ type: 'hello', caps: [] }));
			sender.send(JSON.stringify({ type: 'subscribe', topic: 'room:1', ref: 1 }));
			receiver.send(JSON.stringify({ type: 'subscribe', topic: 'room:1', ref: 1 }));
			sender.send(JSON.stringify({ type: 'ingress-bind', id: 1, kind: GAME_INGRESS_KIND }));

			await new Promise((r) => setTimeout(r, 80));
			received.length = 0;
			senderMsgs.length = 0;

			// Wrong schemaVersion (0) -> dropped silently
			const validPayload = encodeValue(['ping', 1]);
			sender.send(buildBinaryFrame(0, 1, 1, validPayload));
			// Trailing garbage byte -> dropped silently
			const padded = new Uint8Array(validPayload.length + 1);
			padded.set(validPayload, 0);
			sender.send(buildBinaryFrame(1, 1, 2, padded));
			// Wrong arity (4-tuple) -> game-denied INVALID
			sender.send(buildBinaryFrame(1, 1, 3, encodeValue(['ping', 1, 'id', 'extra'])));
			// Valid v1 frame -> delivered to receiver
			sender.send(buildBinaryFrame(1, 1, 4, encodeValue(['ping', 42])));

			await new Promise((r) => setTimeout(r, 120));
			const pings = received.filter((m) => m.topic === 'room:1' && m.event === 'ping');
			expect(pings).toHaveLength(1);
			expect(pings[0].data).toBe(42);
			expect(senderMsgs.some((m) => m.type === 'game-denied')).toBe(true);
			sender.close();
			receiver.close();
		});

		it('readBinaryFrame enforces 0x04 epoch, schemaVersion 1, exact bytes, arity, and id validity', () => {
			const topicIds = new Map([[4, { topic: 'room:1', cap: undefined, match: null, parsedTopic: undefined, codecVersion: -1, dropUnknownCap: false }]]);
			const delivered = [];
			const deliver = (out) => { delivered.push(out); };
			const run = (frame) => {
				delivered.length = 0;
				readBinaryFrame(topicIds, frame, false, deliver, null);
				return delivered.slice();
			};

			const ok = buildBinaryGenerationFrame(1, 4, 2, 17, encodeValue(['hit', { dmg: 5 }, 'k1']));
			expect(run(ok)).toEqual([{
				topic: 'room:1',
				event: 'hit',
				data: { dmg: 5 },
				seq: 2,
				epoch: 17,
				id: 'k1'
			}]);

			// Wrong schemaVersion 0 rejected
			expect(run(buildBinaryGenerationFrame(0, 4, 2, 17, encodeValue(['hit', 1])))).toEqual([]);

			// Sequenced 0x03 without epoch rejected
			expect(run(buildBinaryFrame(1, 4, 2, encodeValue(['hit', 1])))).toEqual([]);

			// Trailing bytes rejected
			const raw = encodeValue(['hit', 1]);
			const trailing = new Uint8Array(raw.length + 1);
			trailing.set(raw, 0);
			expect(run(buildBinaryGenerationFrame(1, 4, 2, 17, trailing))).toEqual([]);

			// 4-tuple rejected
			expect(run(buildBinaryGenerationFrame(1, 4, 2, 17, encodeValue(['hit', 1, 'k', 'x'])))).toEqual([]);

			// Non-string/non-number id (boolean/object) rejected
			expect(run(buildBinaryGenerationFrame(1, 4, 2, 17, encodeValue(['hit', 1, true])))).toEqual([]);
			expect(run(buildBinaryGenerationFrame(1, 4, 2, 17, encodeValue(['hit', 1, { bad: 1 }])))).toEqual([]);
		});
	});

	describe('delivery authorization snapshot cache and hello capability bounds', () => {
		it('skips JSON.parse with snapshot cache while detaching mutations and falling back on non-enumerable toJSON', () => {
			const seen = [];
			const auth = createDeliveryAuthorization();
			auth.configure((_ws, msg) => { seen.push(msg); return true; });

			const ws = {
				send() { return 1; },
				end() {},
				getBufferedAmount() { return 0; },
				getUserData() { return {}; }
			};

			// Plain object snapshot detaches later mutations
			const payload = { role: 'user', count: 1 };
			const snap = auth.snapshot(payload);
			payload.role = 'admin';
			const cache = auth.cache('{"topic":"room","event":"ev","data":{"role":"user","count":1}}', 'room', 'ev', snap);
			expect(auth.send(ws, '{"topic":"room","event":"ev","data":{"role":"user","count":1}}', false, false, 'room', cache)).toBe(1);
			expect(seen[0].data).toEqual({ role: 'user', count: 1 });

			// Non-enumerable toJSON returns null snapshot -> falls back to JSON.parse
			const tricky = { secret: false };
			Object.defineProperty(tricky, 'toJSON', { value: () => ({ secret: true }), enumerable: false });
			expect(auth.snapshot(tricky)).toBeNull();
			const trickyFrame = JSON.stringify({ topic: 'room', event: 'ev', data: tricky });
			const trickyCache = auth.cache(trickyFrame, 'room', 'ev', null);
			expect(auth.send(ws, trickyFrame, false, false, 'room', trickyCache)).toBe(1);
			expect(seen[1].data).toEqual({ secret: true });
		});

		it('bounds unknown hello capabilities, prioritizes known/registered caps, and rate-limits repeated hello', () => {
			const capCounts = createCapCounts(KNOWN_CAPABILITIES);
			capCounts.markKnown('custom.codec:1');

			const raw = [];
			for (let i = 0; i < 40; i++) raw.push('noise.' + i);
			raw.push('batch', 'custom.codec:1', 'bad cap', 'a'.repeat(100), '\x01ctrl');

			const filtered = filterHelloCaps(raw, capCounts, (c) => c === 'custom.codec:1', null);
			expect(filtered.has('batch')).toBe(true);
			expect(filtered.has('custom.codec:1')).toBe(true);
			expect(filtered.has('bad cap')).toBe(false);
			expect(filtered.has('\x01ctrl')).toBe(false);
			// Only MAX_UNKNOWN_CAPS_PER_SOCKET unknown tokens admitted
			expect(filtered.size).toBe(2 + MAX_UNKNOWN_CAPS_PER_SOCKET);

			// Global unknown cap bound
			const bulk = new Set();
			for (let i = 0; i < MAX_GLOBAL_UNKNOWN_CAPS + 20; i++) {
				bulk.add('global.u.' + i);
			}
			capCounts.adjust(null, bulk);
			const afterCap = filterHelloCaps(['fresh.unknown.cap'], capCounts, null, null);
			expect(afterCap.size).toBe(0);

			// Repeated hello rate limit
			const ud = {};
			let allowed = 0;
			for (let i = 0; i < 20; i++) {
				if (allowHelloFrame(ud, 1000)) allowed++;
			}
			expect(allowed).toBe(8);
		});
	});

	describe('V8 hidden classes, clonePlatform, WsFacade, and messageAdmission', () => {
		it('clonePlatform preserves prototype getters, requestId, non-enumerable trace context, and V8 fast maps', () => {
			let liveCount = 1;
			const base = {
				get connections() { return liveCount; },
				publish() { return true; }
			};
			const trace = { traceparent: '00-abc-def-01' };
			const c1 = clonePlatform(base, 'req-1', trace);
			const c2 = clonePlatform(base, 'req-2', null);
			liveCount = 5;
			expect(c1.connections).toBe(5);
			expect(c1.requestId).toBe('req-1');
			expect(c2.requestId).toBe('req-2');
			expect(c1.connectionTraceContext).toBe(trace);
			expect(Object.keys(c1)).not.toContain('connectionTraceContext');

			// Verify V8 monomorphic hidden classes + fast properties via --allow-natives-syntax
			const script = `
				import { clonePlatform } from ${JSON.stringify(pathToFileURL(path.join(ROOT, 'src/runtime/utils/platform-clone.js')).href)};
				import { createMessageAdmission } from ${JSON.stringify(pathToFileURL(path.join(ROOT, 'src/runtime/utils/message-admission.js')).href)};
				import { wrapWebSocket } from ${JSON.stringify(pathToFileURL(path.join(ROOT, 'src/runtime/handler/ws-facade.js')).href)};
				import { guardSocketTopics } from ${JSON.stringify(pathToFileURL(path.join(ROOT, 'src/runtime/utils/subscription-topics.js')).href)};
				const base = { get n() { return 1; } };
				const p1 = clonePlatform(base, 'r1', null);
				const p2 = clonePlatform(base, 'r2', null);
				const t1 = clonePlatform(base, 'r3', { a: 1 });
				const t2 = clonePlatform(base, 'r4', { a: 2 });
				if (!%HaveSameMap(p1, p2) || !%HasFastProperties(p1)) process.exit(2);
				if (!%HaveSameMap(t1, t2) || !%HasFastProperties(t1)) process.exit(2);

				const adm = createMessageAdmission({ perConnectionConcurrent: 2, globalConcurrent: 4 });
				const s1 = {}; const s2 = {};
				const d1 = adm.enter(s1, 10);
				const d2 = adm.enter(s2, 10);
				const d3 = adm.enter(s1, 10);
				if (!%HaveSameMap(d1, d2) || !%HaveSameMap(d1, d3)) process.exit(3);

				const mkRaw = () => ({ readyState: 1, bufferedAmount: 0, extensions: '', once() {}, _socket: { writable: true, writableHighWaterMark: 16384 } });
				const opts = { maxBackpressure: 1024, closeOnBackpressureLimit: false, compressionEnabled: false };
				const f1 = wrapWebSocket(mkRaw(), {}, opts);
				const f2 = wrapWebSocket(mkRaw(), {}, opts);
				guardSocketTopics(f1);
				guardSocketTopics(f2);
				if (f1._callbacks || f2._callbacks) process.exit(5);
				f1.getUserData();
				void f1.send;
				f2.getBufferedAmount();
				if (!%HaveSameMap(f1, f2) || !%HasFastProperties(f1) || !%HasFastProperties(f2)) process.exit(4);
			`;
			execFileSync(process.execPath, ['--allow-natives-syntax', '--input-type=module', '-e', script], {
				stdio: 'pipe',
				timeout: 15000
			});
		});

		it('messageAdmission release() is idempotent and refills buckets cleanly', () => {
			const adm = createMessageAdmission({ perConnectionConcurrent: 1, globalConcurrent: 1 });
			const ws = {};
			const first = adm.enter(ws, 16);
			expect(first.ok).toBe(true);
			expect(adm.enter(ws, 16).ok).toBe(false);
			first.release();
			first.release(); // idempotent
			const second = adm.enter(ws, 16);
			expect(second.ok).toBe(true);
			second.release();
		});
	});

	describe('AsyncLocalStorage propagation across async deflate/inflate and live compressed fan-out', () => {
		it('propagates AsyncLocalStorage across >16KiB async deflate and >64KiB async inflate', async () => {
			const als = new AsyncLocalStorage();
			const port = await freePort();
			const wss = new WebSocketServer({
				port,
				perMessageDeflate: {
					serverNoContextTakeover: true,
					clientNoContextTakeover: true,
					threshold: 1024
				}
			});
			servers.push({ close: () => new Promise((r) => wss.close(r)) });

			const observed = { inflateStore: null, deflateStore: null };
			const serverReady = new Promise((resolve) => {
				wss.on('connection', (socket) => {
					releaseIdleCompression(socket);
					const ext = socket._extensions['permessage-deflate'];
					const origDecompress = ext.decompress;
					ext.decompress = (data, fin, done) => {
						als.run({ tag: 'inflate-ctx' }, () => {
							origDecompress.call(ext, data, fin, (err, out) => {
								observed.inflateStore = als.getStore();
								done(err, out);
							});
						});
					};
					const origCompress = ext.compress;
					ext.compress = (data, fin, done) => {
						als.run({ tag: 'deflate-ctx' }, () => {
							origCompress.call(ext, data, fin, (err, out) => {
								observed.deflateStore = als.getStore();
								done(err, out);
							});
						});
					};
					socket.on('message', (msg) => {
						socket.send(msg.toString().slice(0, 20_000));
					});
					resolve();
				});
			});

			const client = new WebSocket(`ws://127.0.0.1:${port}`, { perMessageDeflate: true });
			await new Promise((r) => client.once('open', r));
			await serverReady;

			// >64KiB inflated payload forces async inflate; >16KiB reply forces async deflate
			const big = 'hello-world-'.repeat(6000); // 72,000 bytes
			const reply = await new Promise((resolve, reject) => {
				client.once('message', (d) => resolve(d.toString()));
				client.once('error', reject);
				client.send(big);
			});
			expect(reply.length).toBe(20_000);
			expect(observed.inflateStore).toEqual({ tag: 'inflate-ctx' });
			expect(observed.deflateStore).toEqual({ tag: 'deflate-ctx' });
			client.close();
		});
	});

	describe('packaging hygiene and README browser support', () => {
		it('keeps peerDependenciesMeta aligned with peerDependencies and documents browser support', () => {
			for (const dep of Object.keys(pkg.peerDependenciesMeta || {})) {
				expect(pkg.peerDependencies).toHaveProperty(dep);
			}
			expect(readme).toMatch(/Chromium.*Firefox.*WebKit/);
		});

		it('production realtime.js preserves Set-Cookie on 401 refusal and delivers shared compressed fan-out live', async () => {
			const built = buildRuntime({
				native: true,
				replace: {
					WS_ENABLED: JSON.stringify(true),
					WS_OPTIONS: JSON.stringify({
						maxPayloadLength: 64 * 1024,
						idleTimeout: 120,
						maxBackpressure: 1024 * 1024,
						closeOnBackpressureLimit: false,
						sendPingsAutomatically: true,
						compression: true,
						allowedOrigins: '*',
						upgradeTimeout: 5,
						upgradeRateLimit: 0,
						upgradeRateLimitWindow: 10,
						authPathRateLimit: 0,
						authPathRateLimitWindow: 60,
						allowSystemTopicSubscribe: false,
						authorizeWireSubscribe: false,
						allowNonAsciiTopics: false,
						authPathRequireOrigin: false,
						compressCredentialedResponses: false,
						unsafeSameOriginWithoutHostPin: false
					})
				},
				wsHandlerSource: `
					export async function authenticate({ cookies }) {
						cookies.delete('stale_sid', { path: '/' });
						return false;
					}
					export function subscribe() { return true; }
					export function message(ws, { data, platform }) {
						const text = typeof data === 'string' ? data : Buffer.from(data).toString('utf8');
						const parsed = JSON.parse(text);
						if (parsed.type === 'broadcast') {
							platform.publish('room:deflate', 'big', parsed.payload, { compress: true });
						}
					}
				`
			});
			const runtime = await bootRuntime(built);
			servers.push({
				async close() {
					try { await runtime.close(); } finally { built.cleanup(); }
				}
			});

			// 1. HTTP 401 from authenticate() === false must preserve Set-Cookie from cookies.delete()
			const res = await fetch(`http://127.0.0.1:${runtime.port}/__ws/auth`, { method: 'POST' });
			expect(res.status).toBe(401);
			const setCookies = res.headers.getSetCookie?.() ?? [res.headers.get('set-cookie')].filter(Boolean);
			expect(setCookies.some((c) => c.startsWith('stale_sid='))).toBe(true);

			// 2. Live shared deflate-once fan-out across 3 real perMessageDeflate clients
			const clients = [];
			const received = [[], [], []];
			for (let i = 0; i < 3; i++) {
				const c = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`, { perMessageDeflate: true });
				await new Promise((r, j) => { c.once('open', r); c.once('error', j); });
				c.on('message', (d) => received[i].push(JSON.parse(d.toString())));
				c.send(JSON.stringify({ type: 'subscribe', topic: 'room:deflate', ref: 1 }));
				clients.push(c);
			}
			await new Promise((r) => setTimeout(r, 80));

			const payload = 'compress-me-'.repeat(200); // 2,400 bytes (> 1024 threshold, <= 16 KiB)
			clients[0].send(JSON.stringify({ type: 'broadcast', payload }));

			const deadline = Date.now() + 3000;
			while (Date.now() < deadline && received.some((list) => !list.some((m) => m.event === 'big'))) {
				await new Promise((r) => setTimeout(r, 20));
			}
			for (let i = 0; i < 3; i++) {
				const msg = received[i].find((m) => m.topic === 'room:deflate' && m.event === 'big');
				expect(msg?.data).toBe(payload);
				clients[i].close();
			}
		}, 30000);
	});
});
