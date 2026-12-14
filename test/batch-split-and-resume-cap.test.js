import { afterEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { createTestServer } from '../src/testing.js';
import { wrapBatchEnvelopes, completeEnvelope } from '../src/runtime/utils/epoch.js';
import { envelopePrefix } from '../src/runtime/handler/envelope-cache.js';
import { BATCH_HOIST_CAP, buildBinaryFrame, buildBinaryGenerationFrame } from '../src/runtime/wire.js';
import { batchEnvelopeFor } from '../src/runtime/handler/batch-envelope.js';
import { MAX_PENDING_RESUMES_PER_CONNECTION } from '../src/runtime/utils/caps.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const MAX_BATCH_BYTES = 1_048_576;

describe('1 MiB batch frame splitting, varint bounds, and concurrent resume cap', () => {
	/** @type {Awaited<ReturnType<typeof createTestServer>> | null} */
	let server = null;
	/** @type {ReturnType<typeof buildRuntime> | null} */
	let built = null;
	/** @type {Awaited<ReturnType<typeof bootRuntime>> | null} */
	let runtime = null;

	afterEach(async () => {
		await server?.close();
		server = null;
		await runtime?.close();
		runtime = null;
		built?.cleanup();
		built = null;
	});

	it('splits plain and hoisted batches exceeding 1 MiB UTF-8 into bounded frames with distinct caches', () => {
		// Multi-byte UTF-8 characters (3 bytes each) verify byte budget rather than UTF-16 length.
		const chunk = '\u2603'.repeat(120_000); // 360,000 UTF-8 bytes per entry
		const prefix = envelopePrefix('room:big', 'tick');
		const events = Array.from({ length: 4 }, (_, i) => ({
			topic: 'room:big',
			event: 'tick',
			env: completeEnvelope(prefix, { i, chunk }, i + 1)
		}));
		const rawEnvs = events.map((e) => e.env);

		const plainFrames = wrapBatchEnvelopes(rawEnvs);
		expect(plainFrames.length).toBeGreaterThan(1);
		const plainRecovered = [];
		for (const frame of plainFrames) {
			expect(Buffer.byteLength(frame, 'utf8')).toBeLessThanOrEqual(MAX_BATCH_BYTES);
			const parsed = JSON.parse(frame);
			expect(parsed.type).toBe('batch');
			for (const entry of parsed.events) plainRecovered.push(entry.data.i);
		}
		expect(plainRecovered).toEqual([0, 1, 2, 3]);

		const hoistedFrames = wrapBatchEnvelopes(rawEnvs, 'room:big', 'tick');
		expect(hoistedFrames.length).toBeGreaterThan(1);
		const hoistedRecovered = [];
		for (const frame of hoistedFrames) {
			expect(Buffer.byteLength(frame, 'utf8')).toBeLessThanOrEqual(MAX_BATCH_BYTES);
			const parsed = JSON.parse(frame);
			expect(parsed.type).toBe('batch');
			expect(parsed.topic).toBe('room:big');
			expect(parsed.event).toBe('tick');
			for (const entry of parsed.events) hoistedRecovered.push(entry.data.i);
		}
		expect(hoistedRecovered).toEqual([0, 1, 2, 3]);

		let cacheId = 0;
		const envelopeFor = batchEnvelopeFor(events, true, () => ({ id: ++cacheId }));
		const plainRes = envelopeFor(new Set(['batch']));
		const hoistRes = envelopeFor(new Set(['batch', BATCH_HOIST_CAP]));
		expect(plainRes.frames.length).toBe(plainFrames.length);
		expect(plainRes.caches.length).toBe(plainRes.frames.length);
		expect(new Set(plainRes.caches).size).toBe(plainRes.frames.length);
		expect(hoistRes.frames.length).toBe(hoistedFrames.length);
		expect(hoistRes.caches.length).toBe(hoistRes.frames.length);
		expect(new Set(hoistRes.caches).size).toBe(hoistRes.frames.length);
	});

	it('rejects non-finite and negative varint arguments in binary frame builders instead of looping', () => {
		const payload = new Uint8Array([1, 2, 3]);
		for (const bad of [Infinity, -Infinity, NaN, -1, Number.MAX_SAFE_INTEGER + 1]) {
			expect(() => buildBinaryFrame(1, bad, 1, payload)).toThrow(RangeError);
			expect(() => buildBinaryFrame(1, 1, bad, payload)).toThrow(RangeError);
			expect(() => buildBinaryGenerationFrame(1, bad, 1, 1, payload)).toThrow(RangeError);
			expect(() => buildBinaryGenerationFrame(1, 1, bad, 1, payload)).toThrow(RangeError);
		}
	});

	it('delivers >1 MiB publishBatched calls as multiple <= 1 MiB batch frames on the test server', async () => {
		server = await createTestServer({
			handler: {
				subscribe: () => true,
				message() {}
			}
		});
		const ws = new WebSocket(server.wsUrl);
		const received = [];
		await new Promise((resolve, reject) => {
			ws.once('open', resolve);
			ws.once('error', reject);
		});
		ws.on('message', (data) => received.push(data.toString()));
		ws.send(JSON.stringify({ type: 'hello', caps: ['batch', BATCH_HOIST_CAP] }));
		ws.send(JSON.stringify({ type: 'subscribe', topic: 'bulk', ref: 's1' }));
		await new Promise((resolve, reject) => {
			const timeout = setTimeout(() => { clearInterval(check); reject(new Error('subscribe timeout')); }, 3000);
			const check = setInterval(() => {
				if (received.some((m) => JSON.parse(m).type === 'subscribed')) {
					clearInterval(check);
					clearTimeout(timeout);
					resolve();
				}
			}, 10);
		});

		const body = 'a'.repeat(400_000);
		server.platform.publishBatched([
			{ topic: 'bulk', event: 'item', data: { idx: 0, body } },
			{ topic: 'bulk', event: 'item', data: { idx: 1, body } },
			{ topic: 'bulk', event: 'item', data: { idx: 2, body } }
		]);

		const batches = await new Promise((resolve, reject) => {
			const timeout = setTimeout(() => { clearInterval(check); reject(new Error('timed out waiting for split batch frames')); }, 3000);
			const check = setInterval(() => {
				const found = received.map((m) => JSON.parse(m)).filter((m) => m.type === 'batch');
				const total = found.reduce((n, b) => n + b.events.length, 0);
				if (total === 3) {
					clearInterval(check);
					clearTimeout(timeout);
					resolve(found);
				}
			}, 10);
		});

		expect(batches.length).toBeGreaterThan(1);
		for (const raw of received.filter((m) => JSON.parse(m).type === 'batch')) {
			expect(Buffer.byteLength(raw, 'utf8')).toBeLessThanOrEqual(MAX_BATCH_BYTES);
		}
		expect(batches.flatMap((b) => b.events.map((m) => m.data.idx))).toEqual([0, 1, 2]);
		ws.close();
	});

	it('closes with 1013 when concurrent whole-session resumes exceed MAX_PENDING_RESUMES_PER_CONNECTION on test server and production runtime', async () => {
		const resolvers = [];
		server = await createTestServer({
			handler: {
				subscribe: () => true,
				async resume() {
					await new Promise((resolve) => resolvers.push(resolve));
				},
				message() {}
			}
		});
		const ws = new WebSocket(server.wsUrl);
		await new Promise((resolve, reject) => {
			ws.once('open', resolve);
			ws.once('error', reject);
		});
		const subscribed = new Promise((resolve) => {
			ws.on('message', (data) => {
				if (JSON.parse(data.toString()).type === 'subscribed') resolve();
			});
		});
		ws.send(JSON.stringify({ type: 'subscribe', topic: 'r1', ref: 'sub1' }));
		await subscribed;

		const closed = new Promise((resolve) => {
			ws.once('close', (code, reason) => resolve({ code, reason: reason.toString() }));
		});
		for (let i = 0; i <= MAX_PENDING_RESUMES_PER_CONNECTION; i++) {
			ws.send(JSON.stringify({
				type: 'resume',
				sessionId: 'sess-1',
				lastSeenSeqs: { r1: i },
				ref: `res-${i}`
			}));
		}
		const result = await closed;
		expect(result.code).toBe(1013);
		expect(result.reason).toBe('Too many concurrent resumes');
		for (const r of resolvers) r();

		// Same cap enforced on the built production runtime.
		built = buildRuntime({
			replace: {
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, authPathRateLimit: 0 })
			},
			wsHandlerSource: `
				export function subscribe() { return true; }
				export function resume() { return new Promise(() => {}); }
				export function message() {}
			`
		});
		runtime = await bootRuntime(built);
		const prodWs = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
		await new Promise((resolve, reject) => {
			prodWs.once('open', resolve);
			prodWs.once('error', reject);
		});
		const prodSub = new Promise((resolve) => {
			prodWs.on('message', (data) => {
				if (JSON.parse(data.toString()).type === 'subscribed') resolve();
			});
		});
		prodWs.send(JSON.stringify({ type: 'subscribe', topic: 'r1', ref: 'sub1' }));
		await prodSub;
		const prodClosed = new Promise((resolve) => {
			prodWs.once('close', (code, reason) => resolve({ code, reason: reason.toString() }));
		});
		for (let i = 0; i <= MAX_PENDING_RESUMES_PER_CONNECTION; i++) {
			prodWs.send(JSON.stringify({
				type: 'resume',
				sessionId: 'sess-prod',
				lastSeenSeqs: { r1: i },
				ref: `res-${i}`
			}));
		}
		const prodResult = await prodClosed;
		expect(prodResult.code).toBe(1013);
		expect(prodResult.reason).toBe('Too many concurrent resumes');
	});
});
