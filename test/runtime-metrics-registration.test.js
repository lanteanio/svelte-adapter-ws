// Runtime metrics registration via `platform.setMetrics(registry)`.
//
// Leaving `websocket.metrics` unset and calling `platform.setMetrics(registry)`
// in `init({ platform })` keeps the app's metrics module strictly inside the
// app's single server graph (zero duplicate bundling, module-level boot side
// effects run exactly once) while binding every adapter instrument - including
// pre-hook upgrade refusals (403 bad_origin, 429 ip_rate_limit, 503
// connection_capacity / over_capacity / deferred_overflow) - onto the app's
// single shared registry.

import { describe, it, expect, afterEach } from 'vitest';
import { existsSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { validateMetricsRegistry, createMetricRegistry, createPreAttachCounter, hasBuiltInUserMetrics } from '../src/runtime/utils/metrics.js';
import { SIGNALS } from '../src/runtime/observability-manifest.js';
import { createTestServer } from '../src/testing.js';
import { createInMemoryApp, createInMemoryUwsHelpers, createScheduler, createFaultEngine, createSeededRng } from '../src/sim.js';
import uws from '../src/vite.js';
import { buildFixtureOnce } from './helpers/fixture-build.js';
import { variantOut } from './fixture/variants.js';
import { hasUWS } from './helpers/real-runtime.js';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const describeUWS = hasUWS ? describe : describe.skip;

function expectReplacedRegistry(held) {
	for (const method of ['counter', 'gauge', 'histogram']) {
		expect(() => held[method]('late_' + method)).toThrow(/read platform\.metrics again/i);
	}
}

function expectReentrantBindRefused(platform, duringBind) {
	const target = createMetricRegistry();
	const registry = {
		...target,
		counter(...args) {
			duringBind();
			return target.counter(...args);
		}
	};
	expect(() => platform.setMetrics(registry)).toThrow(/read platform\.metrics again/i);
}

function makeLabelRegistry() {
	const series = new Map();
	const keyOf = (name, labels) => {
		if (!labels || typeof labels !== 'object') return name;
		const entries = Object.entries(labels).filter(([, v]) => v !== undefined);
		if (entries.length === 0) return name;
		entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
		return `${name}{${entries.map(([k, v]) => `${k}="${String(v)}"`).join(',')}}`;
	};
	return {
		series,
		counter(name) {
			return {
				inc(labelsOrValue, maybeValue) {
					const labels = typeof labelsOrValue === 'object' ? labelsOrValue : undefined;
					const delta = typeof labelsOrValue === 'number'
						? labelsOrValue
						: (typeof maybeValue === 'number' ? maybeValue : 1);
					const k = keyOf(name, labels);
					series.set(k, (series.get(k) || 0) + delta);
				}
			};
		},
		gauge(name) {
			return {
				set(value) { series.set(name, value); },
				remove() { series.delete(name); }
			};
		},
		histogram(name) {
			return {
				observe(labels) {
					const k = keyOf(name + '_count', labels);
					series.set(k, (series.get(k) || 0) + 1);
				}
			};
		},
		get(name, labels) { return series.get(keyOf(name, labels)) ?? 0; }
	};
}

/**
 * Send a raw HTTP/1.1 request and capture its status line.
 * @param {number} port
 * @param {string} rawRequest
 * @returns {Promise<{ status: string, raw: string }>}
 */
function rawHttp(port, rawRequest) {
	return new Promise((resolve, reject) => {
		const socket = net.connect(port, '127.0.0.1', () => socket.write(rawRequest));
		let buf = '';
		let settled = false;
		const finish = () => {
			if (settled) return;
			settled = true;
			const status = (buf.slice(0, buf.indexOf('\r\n')).match(/HTTP\/1\.1 (\d{3})/) || [, '???'])[1];
			socket.destroy();
			resolve({ status, raw: buf });
		};
		socket.on('data', (chunk) => {
			buf += chunk.toString('latin1');
			if (buf.includes('\r\n\r\n')) finish();
		});
		socket.on('end', finish);
		socket.on('error', (err) => {
			if (!settled) {
				settled = true;
				reject(err);
			}
		});
	});
}

/**
 * Send a raw WebSocket upgrade on a specific path and keep the socket open
 * after reading the status line.
 * @param {number} port
 * @param {string} targetPath
 * @param {Record<string, string>} [extraHeaders]
 * @returns {Promise<{ status: string, raw: string, socket: net.Socket }>}
 */
function openRawUpgrade(port, targetPath, extraHeaders = {}) {
	return new Promise((resolve, reject) => {
		const lines = [
			`GET ${targetPath} HTTP/1.1`,
			`Host: 127.0.0.1:${port}`,
			'Connection: Upgrade',
			'Upgrade: websocket',
			'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
			'Sec-WebSocket-Version: 13'
		];
		for (const [name, value] of Object.entries(extraHeaders)) lines.push(`${name}: ${value}`);
		lines.push('', '');
		const socket = net.connect(port, '127.0.0.1', () => socket.write(lines.join('\r\n')));
		let buf = '';
		let settled = false;
		socket.on('data', (chunk) => {
			if (settled) return;
			buf += chunk.toString('latin1');
			if (!buf.includes('\r\n\r\n')) return;
			settled = true;
			const status = (buf.slice(0, buf.indexOf('\r\n')).match(/HTTP\/1\.1 (\d{3})/) || [, '???'])[1];
			resolve({ status, raw: buf, socket });
		});
		socket.on('error', (err) => {
			if (!settled) {
				settled = true;
				reject(err);
			}
		});
	});
}

/**
 * Create a minimal mock IncomingMessage + Duplex socket pair for invoking
 * `realtime.handleUpgrade` directly within the same tick.
 */
function makeDirectUpgrade(opts = {}) {
	const ip = opts.ip ?? '198.51.100.10';
	const headers = {
		host: 'allowed.test',
		upgrade: 'websocket',
		connection: 'Upgrade',
		'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==',
		'sec-websocket-version': '13',
		origin: opts.origin ?? 'http://allowed.test',
		...(opts.headers ?? {})
	};
	const rawHeaders = [];
	for (const [k, v] of Object.entries(headers)) rawHeaders.push(k, v);
	const state = { status: null, written: '' };
	const listeners = new Map();
	const socket = {
		remoteAddress: ip,
		writable: true,
		destroyed: false,
		on(ev, fn) {
			let set = listeners.get(ev);
			if (!set) listeners.set(ev, (set = new Set()));
			set.add(fn);
			return socket;
		},
		once(ev, fn) {
			const wrapped = (...args) => { socket.off(ev, wrapped); fn(...args); };
			return socket.on(ev, wrapped);
		},
		off(ev, fn) { listeners.get(ev)?.delete(fn); return socket; },
		removeListener(ev, fn) { return socket.off(ev, fn); },
		write(chunk) {
			state.written += Buffer.isBuffer(chunk) ? chunk.toString('latin1') : String(chunk);
			const m = state.written.match(/HTTP\/1\.1 (\d{3}[^\r\n]*)/);
			if (m) state.status = m[1];
			return true;
		},
		end(chunk) {
			if (chunk !== undefined) socket.write(chunk);
			return socket.destroy();
		},
		destroy() {
			if (socket.destroyed) return socket;
			socket.destroyed = true;
			for (const fn of [...(listeners.get('close') ?? [])]) fn();
			return socket;
		},
		setTimeout() { return socket; },
		setNoDelay() { return socket; },
		setKeepAlive() { return socket; },
		pause() { return socket; },
		resume() { return socket; }
	};
	const req = {
		httpVersion: '1.1',
		httpVersionMajor: 1,
		httpVersionMinor: 1,
		method: 'GET',
		url: opts.path ?? (opts.query ? `/ws?${opts.query}` : '/ws'),
		headers,
		rawHeaders,
		socket
	};
	return { req, socket, state };
}

describe('metrics registration helpers', () => {
	it('validates plain and callable registries and rejects invalid values', () => {
		const plain = makeLabelRegistry();
		const callable = Object.assign(() => {}, { counter: plain.counter, gauge: plain.gauge });
		expect(() => validateMetricsRegistry(plain)).not.toThrow();
		expect(() => validateMetricsRegistry(callable)).not.toThrow();

		for (const bad of [null, undefined, 42, 'metrics', {}, { counter: () => {} }, { gauge: () => {} }]) {
			expect(() => validateMetricsRegistry(bad), String(bad)).toThrow(TypeError);
		}
	});

	it('aggregates pre-attach counts by label set, caps cardinality, and flushes once', () => {
		const buf = createPreAttachCounter();
		buf.inc({ reason: 'bad_origin' });
		buf.inc({ reason: 'bad_origin' }, 2);
		buf.inc({ reason: 'ip_rate_limit' });
		buf.inc(undefined, 3);
		buf.inc({}, 2);

		const recorded = [];
		buf.flush({
			inc(labels, value) {
				// Mirror strict prom-client registries that reject undefined label objects on bulk inc.
				if (labels === undefined) throw new TypeError('labels must be an object');
				recorded.push({ labels, value });
			}
		});
		expect(recorded).toEqual([
			{ labels: { reason: 'bad_origin' }, value: 3 },
			{ labels: { reason: 'ip_rate_limit' }, value: 1 },
			{ labels: {}, value: 5 }
		]);

		// Second flush is a no-op (already cleared).
		recorded.length = 0;
		buf.flush({ inc(labels, value) { recorded.push({ labels, value }); } });
		expect(recorded).toEqual([]);

		// Cardinality cap prevents unbounded pre-attach growth.
		for (let i = 0; i < 100; i++) buf.inc({ k: String(i) });
		buf.flush({ inc(labels, value) { recorded.push({ labels, value }); } });
		expect(recorded).toHaveLength(64);
	});

	it('reserves _bucket, _count and _sum for every manifest histogram on the built-in registry', () => {
		const builtIn = createMetricRegistry({ builtIn: true });
		const histograms = SIGNALS.filter((s) => s.type === 'histogram');
		expect(histograms.length).toBeGreaterThanOrEqual(4);
		for (const signal of histograms) {
			for (const suffix of ['_bucket', '_count', '_sum']) {
				const sampleName = signal.name + suffix;
				for (const method of ['counter', 'gauge', 'histogram']) {
					expect(() => builtIn[method](sampleName), `${method}(${sampleName})`).toThrow(/reserved/);
				}
			}
		}
		expect(hasBuiltInUserMetrics(builtIn)).toBe(false);
	});
});

describe('createTestServer platform.setMetrics(registry)', () => {
	let server = null;
	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('attaches a runtime registry in init(), replays pre-attach refusals, and enforces conflict rules', async () => {
		const scheduler = createScheduler();
		const app = createInMemoryApp({ scheduler, faultEngine: createFaultEngine({ rng: createSeededRng(1) }) });
		const registry = makeLabelRegistry();
		const other = makeLabelRegistry();

		server = await createTestServer({
			__app: app,
			__uws: createInMemoryUwsHelpers(app),
			protection: 'siege',
			upgradeAdmission: { maxConnections: 1 }
		});
		// A snapshot creates the built-in registry without claiming it for the app.
		const held = server.platform.metrics;
		expect(await server.platform.metricsSnapshot()).toContain('metrics_snapshot_workers_expected 1');
		expect(held.serialize()).toContain('upgrade_deferred_depth');
		const preRefused = app.connect({ headers: {} });
		expect(preRefused.state).toBe('rejected');
		expect(preRefused.rejection?.status).toContain('503');

		// Replace the built-in registry and replay its refusal once.
		expectReentrantBindRefused(server.platform, () => held.counter('during_bind_total').inc());
		expect(server.platform.metrics).toBe(held);
		server.platform.setMetrics(registry);
		expect(server.platform.metrics).toBe(registry);
		expectReplacedRegistry(held);
		expect(registry.get('upgrade_rejected_total', { reason: 'siege' })).toBe(1);

		// Idempotent for the exact same registry reference (no double-replay).
		server.platform.setMetrics(registry);
		expect(registry.get('upgrade_rejected_total', { reason: 'siege' })).toBe(1);

		// Subsequent refusals increment directly on the attached registry.
		const postRefused = app.connect({ headers: {} });
		expect(postRefused.state).toBe('rejected');
		expect(postRefused.rejection?.status).toContain('503');
		expect(registry.get('upgrade_rejected_total', { reason: 'siege' })).toBe(2);

		const snap = await server.platform.metricsSnapshot();
		expect(snap).toContain('upgrade_rejected_total{reason="siege"} 2');

		// Validation and conflict guards.
		expect(() => server.platform.setMetrics(/** @type {any} */ ({}))).toThrow(TypeError);
		expect(() => server.platform.setMetrics(other)).toThrow(/already configured/);
	});

	it('accepts callable registries and rejects overriding an options.metrics registry', async () => {
		const scheduler = createScheduler();
		const app = createInMemoryApp({ scheduler, faultEngine: createFaultEngine({ rng: createSeededRng(2) }) });
		const base = makeLabelRegistry();
		const callable = Object.assign(() => {}, { counter: base.counter, gauge: base.gauge });

		server = await createTestServer({
			__app: app,
			__uws: createInMemoryUwsHelpers(app),
			handler: {
				init({ platform }) {
					platform.setMetrics(callable);
				}
			}
		});
		expect(server.platform.metrics).toBe(callable);
		await server.close();

		const app2 = createInMemoryApp({ scheduler: createScheduler(), faultEngine: createFaultEngine({ rng: createSeededRng(3) }) });
		server = await createTestServer({ __app: app2, __uws: createInMemoryUwsHelpers(app2), metrics: base });
		expect(() => server.platform.setMetrics(base)).not.toThrow();
		expect(() => server.platform.setMetrics(makeLabelRegistry())).toThrow(/already configured/);
	});

	it('rolls back atomically when a registry throws mid-registration, keeping pre-attach counts retryable', async () => {
		const scheduler = createScheduler();
		const app = createInMemoryApp({ scheduler, faultEngine: createFaultEngine({ rng: createSeededRng(4) }) });
		server = await createTestServer({
			__app: app,
			__uws: createInMemoryUwsHelpers(app),
			protection: 'siege',
			upgradeAdmission: { maxConnections: 1 }
		});

		// Record a pre-attach refusal before any registry attaches.
		const preRefused = app.connect({ headers: {} });
		expect(preRefused.state).toBe('rejected');

		// Registry that throws on its 3rd counter registration.
		let calls = 0;
		const broken = {
			counter(name) {
				calls++;
				if (calls === 3) throw new Error(`boom on ${name}`);
				return { inc() {} };
			},
			gauge() { return { set() {}, remove() {} }; }
		};

		expect(() => server.platform.setMetrics(broken)).toThrow(/boom on/);

		// A second pre-attach refusal still lands in the intact pre-attach buffer.
		const preRefused2 = app.connect({ headers: {} });
		expect(preRefused2.state).toBe('rejected');

		// Retrying with a healthy registry succeeds and replays both pre-attach refusals.
		const healthy = makeLabelRegistry();
		server.platform.setMetrics(healthy);
		expect(server.platform.metrics).toBe(healthy);
		expect(healthy.get('upgrade_rejected_total', { reason: 'siege' })).toBe(2);
	});
});

describe('Vite dev platform.setMetrics(registry)', () => {
	it('attaches a live registry on the dev platform and enforces idempotency and conflicts', () => {
		uws();
		const dev = globalThis.__uws_dev_platform;
		const registry = makeLabelRegistry();
		const other = makeLabelRegistry();

		const held = dev.metrics;
		expect(held.serialize()).toBeTypeOf('string');
		dev.setMetrics(registry);
		expect(dev.metrics).toBe(registry);
		expectReplacedRegistry(held);
		expect(() => dev.setMetrics(registry)).not.toThrow();
		expect(() => dev.setMetrics(other)).toThrow(/already configured/);
		expect(() => dev.setMetrics(/** @type {any} */ (null))).toThrow(TypeError);
	});
});

describeUWS('built production handler runtime setMetrics (in-process, zero duplicate bundle)', () => {
	it('evaluates app metrics module ONCE and records 403/429/503 pre-hook refusals on the shared registry', async () => {
		delete /** @type {any} */ (globalThis).__runtimeMetricsModuleEvalCount;
		expect(buildFixtureOnce('runtimemetrics')).toBe(true);

		const builtDir = path.join(ROOT, 'test/fixture', variantOut('runtimemetrics'));
		// Without `websocket.metrics`, no standalone metrics bundle exists.
		expect(existsSync(path.join(builtDir, 'metrics.js'))).toBe(false);

		const handlerMod = await import(pathToFileURL(path.join(builtDir, 'handler.js')).href);
		const { platform } = await import(pathToFileURL(path.join(builtDir, 'handler/platform.js')).href);
		const { wsModule } = await import(pathToFileURL(path.join(builtDir, 'ws-handler-bridge.js')).href);
		const { server: kitServer } = await import(pathToFileURL(path.join(builtDir, '_init.js')).href);
		const metricsUtil = await import(pathToFileURL(path.join(builtDir, 'utils/metrics.js')).href);
		const pressureMod = await import(pathToFileURL(path.join(builtDir, 'handler/pressure.js')).href);

		expect(handlerMod.realtime).not.toBeNull();
		// Before init(), no registry is attached yet.
		expect(metricsUtil.readMetricMirror()).toEqual([]);
		expectReentrantBindRefused(platform, () => platform.metrics.counter('first_bind_total').inc());
		expectReentrantBindRefused(platform, () => platform.metricsSnapshot());
		expectReentrantBindRefused(platform, () => platform.setMetrics(createMetricRegistry()));
		expect(metricsUtil.readMetricMirror()).toEqual([]);

		await new Promise((resolve) => handlerMod.server.listen(0, '127.0.0.1', resolve));
		const port = /** @type {net.AddressInfo} */ (handlerMod.server.address()).port;

		try {
			// 1. Pre-attach boot-window 403 bad_origin refusal: buffered and replayed on setMetrics().
			const preOrigin = makeDirectUpgrade({ origin: 'http://pre-attach.evil', ip: '198.51.100.1' });
			await handlerMod.realtime.handleUpgrade(preOrigin.req, preOrigin.socket, Buffer.alloc(0));
			expect(preOrigin.state.status).toBe('403 Forbidden');

			// 1b. Atomic rollback: a registry that throws during instrument registration
			//     (including the final assertion counter) rolls back mirror registrations
			//     and preserves the buffered pre-attach count.
			let brokenCounterCalls = 0;
			const brokenRegistry = {
				counter(name) {
					brokenCounterCalls++;
					if (name === 'framework_assertion_violations_total') throw new Error('boom on final counter');
					return { inc() {} };
				},
				gauge() { return { set() {}, remove() {} }; },
				histogram() { return { observe() {} }; }
			};
			expect(() => platform.setMetrics(brokenRegistry)).toThrow(/boom on final counter/);
			expect(brokenCounterCalls).toBeGreaterThan(5);
			expect(metricsUtil.readMetricMirror()).toEqual([]);

			// 2. Run handler init({ platform }) (mirroring production boot).
			const heldRegistry = platform.metrics;
			expectReentrantBindRefused(platform, () => heldRegistry.counter('during_bind_total').inc());
			expect(platform.metrics).toBe(heldRegistry);
			await wsModule.init({ platform, workerData: null });
			expectReplacedRegistry(heldRegistry);

			// Verify setOsPressureSources is exported and safely updates the OS sampler on runtime attach.
			expect(typeof pressureMod.setOsPressureSources).toBe('function');
			expect(() => pressureMod.setOsPressureSources({
				psi: true,
				cpuThrottle: false,
				readFile: () => 'some avg10=1.25 avg60=0.50 avg300=0.10 total=100\n'
			})).not.toThrow();
			expect(() => pressureMod.setOsPressureSources(null)).not.toThrow();

			const sharedRegistry = platform.metrics;
			expect(sharedRegistry).not.toBeNull();
			// Pre-attach 403 bad_origin was replayed.
			expect(sharedRegistry.get('upgrade_rejected_total', { reason: 'bad_origin' })).toBe(1);

			// 3. Foreign origin (403 bad_origin) after attach.
			const badOrigin = makeDirectUpgrade({ origin: 'http://evil.test', ip: '198.51.100.2' });
			await handlerMod.realtime.handleUpgrade(badOrigin.req, badOrigin.socket, Buffer.alloc(0));
			expect(badOrigin.state.status).toBe('403 Forbidden');
			expect(sharedRegistry.get('upgrade_rejected_total', { reason: 'bad_origin' })).toBe(2);

			// 4. Rate limit (429 ip_rate_limit): upgradeRateLimit=2 on same IP 198.51.100.2,
			// where the refused origin above did not count. Two accepted upgrades spend
			// it, given up by their client so that neither keeps a place.
			for (let i = 0; i < 2; i++) {
				const accepted = makeDirectUpgrade({ origin: 'http://allowed.test', ip: '198.51.100.2' });
				const handled = handlerMod.realtime.handleUpgrade(accepted.req, accepted.socket, Buffer.alloc(0));
				accepted.socket.destroy();
				await handled;
				expect(accepted.state.status).toBe(null);
			}
			const rate3 = makeDirectUpgrade({ origin: 'http://allowed.test', ip: '198.51.100.2' });
			await handlerMod.realtime.handleUpgrade(rate3.req, rate3.socket, Buffer.alloc(0));
			expect(rate3.state.status).toBe('429 Too Many Requests');
			expect(sharedRegistry.get('upgrade_rejected_total', { reason: 'ip_rate_limit' })).toBe(1);

			// 5. In-flight capacity (503 over_capacity): park one async ?hold=1 upgrade (maxConcurrent=1).
			const heldPromise = openRawUpgrade(port, '/ws?hold=1', { Origin: 'http://allowed.test' });
			await new Promise((r) => setTimeout(r, 50));
			const overCap = makeDirectUpgrade({ origin: 'http://allowed.test', ip: '198.51.100.4' });
			await handlerMod.realtime.handleUpgrade(overCap.req, overCap.socket, Buffer.alloc(0));
			expect(overCap.state.status).toBe('503 Service Unavailable');
			expect(sharedRegistry.get('upgrade_rejected_total', { reason: 'over_capacity' })).toBe(1);

			// Release the held upgrade through the real app SvelteKit route `/runtime-metrics?release=1`.
			const releaseRes = await kitServer.respond(
				new Request('http://allowed.test/runtime-metrics?release=1&bump=1'),
				{ getClientAddress: () => '127.0.0.1', platform }
			);
			expect(releaseRes.status).toBe(200);
			const held = await heldPromise;
			expect(held.status).toBe('101');
			expect(sharedRegistry.get('upgrade_admitted_total')).toBe(1);

			try {
				// 6. Connection capacity (503 connection_capacity): held socket holds the 1 maxConnections permit.
				const connCap = makeDirectUpgrade({ origin: 'http://allowed.test', ip: '198.51.100.5' });
				await handlerMod.realtime.handleUpgrade(connCap.req, connCap.socket, Buffer.alloc(0));
				expect(connCap.state.status).toBe('503 Service Unavailable');
				expect(sharedRegistry.get('upgrade_rejected_total', { reason: 'connection_capacity' })).toBe(1);
			} finally {
				held.socket.destroy();
			}
			await new Promise((r) => setTimeout(r, 100));

			// 7. Deferred overflow (503 deferred_overflow): firstInTick enters admit()
			//    and consumes perTickBudget=1 in this tick (wss declines !readable and
			//    releases its permits immediately); overflow arrives in the same tick
			//    while maxDeferred=0 and hits deferred_overflow.
			const firstInTick = makeDirectUpgrade({ origin: 'http://allowed.test', ip: '198.51.100.6' });
			await handlerMod.realtime.handleUpgrade(firstInTick.req, firstInTick.socket, Buffer.alloc(0));
			const overflow = makeDirectUpgrade({ origin: 'http://allowed.test', ip: '198.51.100.8' });
			await handlerMod.realtime.handleUpgrade(overflow.req, overflow.socket, Buffer.alloc(0));
			expect(overflow.state.status).toBe('503 Service Unavailable');
			expect(sharedRegistry.get('upgrade_rejected_total', { reason: 'deferred_overflow' })).toBe(1);
			expect(sharedRegistry.get('upgrade_deferred_rejected_total')).toBe(1);

			// 8. Query the app's own SvelteKit route importing runtime-metrics-store.js:
			//    - Module-level boot side effect ran exactly once.
			//    - platform.metrics === app-graph runtimeMetrics (single shared instance).
			//    - All 403/429/503 refusal reasons + app probe + metricsSnapshot() agree.
			const finalRes = await kitServer.respond(
				new Request('http://allowed.test/runtime-metrics'),
				{ getClientAddress: () => '127.0.0.1', platform }
			);
			const report = await finalRes.json();
			expect(report.evalCount).toBe(1);
			expect(report.sameInstance).toBe(true);
			expect(report.series['app_runtime_probe_total']).toBe(1);
			expect(report.series['upgrade_rejected_total{reason="bad_origin"}']).toBe(2);
			expect(report.series['upgrade_rejected_total{reason="ip_rate_limit"}']).toBe(1);
			expect(report.series['upgrade_rejected_total{reason="over_capacity"}']).toBe(1);
			expect(report.series['upgrade_rejected_total{reason="connection_capacity"}']).toBe(1);
			expect(report.series['upgrade_rejected_total{reason="deferred_overflow"}']).toBe(1);
			expect(report.snapshotText).toContain('upgrade_rejected_total{reason="bad_origin"} 2');
			expect(report.snapshotText).toContain('upgrade_rejected_total{reason="ip_rate_limit"} 1');
			expect(report.snapshotText).toContain('upgrade_rejected_total{reason="connection_capacity"} 1');
			expect(report.snapshotText).toContain('upgrade_rejected_total{reason="over_capacity"} 1');
			expect(report.snapshotText).toContain('upgrade_rejected_total{reason="deferred_overflow"} 1');
		} finally {
			pressureMod.stopPressureSampler();
			handlerMod.server.closeAllConnections?.();
			await new Promise((resolve) => handlerMod.server.close(resolve));
		}
	}, 400000);

	it('attaches HTTP RED metrics atomically on HTTP-only deployments (WS_ENABLED === false)', async () => {
		expect(buildFixtureOnce('ssrbody')).toBe(true);
		const builtDir = path.join(ROOT, 'test/fixture', variantOut('ssrbody'));
		const handlerMod = await import(pathToFileURL(path.join(builtDir, 'handler.js')).href);
		const { platform } = await import(pathToFileURL(path.join(builtDir, 'handler/platform.js')).href);
		const metricsUtil = await import(pathToFileURL(path.join(builtDir, 'utils/metrics.js')).href);

		expect(handlerMod.realtime).toBeNull();
		expect(metricsUtil.readMetricMirror()).toEqual([]);

		// Throwing registry rolls back cleanly in HTTP-only mode too.
		const broken = {
			counter(name) {
				if (name === 'framework_assertion_violations_total') throw new Error('http boom');
				return { inc() {} };
			},
			gauge() { return { set() {}, remove() {} }; },
			histogram() { return { observe() {} }; }
		};
		expect(() => platform.setMetrics(broken)).toThrow(/http boom/);
		expect(metricsUtil.readMetricMirror()).toEqual([]);

		// Healthy registry attaches only HTTP RED + assertion families (no WS series).
		const registeredNames = [];
		const baseReg = makeLabelRegistry();
		const httpRegistry = {
			counter(name, help, labels) {
				registeredNames.push(name);
				return baseReg.counter(name, help, labels);
			},
			gauge(name, help, labels) {
				registeredNames.push(name);
				return baseReg.gauge(name, help, labels);
			},
			histogram(name, help, opts) {
				registeredNames.push(name);
				return baseReg.histogram(name, help, opts);
			}
		};
		platform.setMetrics(httpRegistry);
		expect(platform.metrics).toBe(httpRegistry);
		expect(registeredNames).toContain('http_requests_total');
		expect(registeredNames).toContain('http_request_duration_seconds');
		expect(registeredNames).toContain('framework_assertion_violations_total');
		expect(registeredNames).not.toContain('upgrade_admitted_total');
		expect(registeredNames).not.toContain('ws_connections');

		// Dispatch a real HTTP request through the server on an ephemeral loopback port.
		await new Promise((resolve) => handlerMod.server.listen(0, '127.0.0.1', resolve));
		const port = /** @type {net.AddressInfo} */ (handlerMod.server.address()).port;
		try {
			const res = await rawHttp(port, `GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n\r\n`);
			expect(res.status).toBe('200');
			// Wait a tick for the response close/finish accounting callback.
			await new Promise((r) => setTimeout(r, 30));
			expect(baseReg.get('http_requests_total', { method: 'get', outcome: 'ok' })).toBe(1);
			expect(baseReg.get('http_request_duration_seconds_count', { method: 'get', outcome: 'ok' })).toBe(1);

			const bad = await rawHttp(port, `GET /foo/bad#frag HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n\r\n`);
			expect(bad.status).toBe('400');
			await new Promise((r) => setTimeout(r, 30));
			expect(baseReg.get('http_requests_total', { method: 'get', outcome: 'client_error' })).toBe(1);
			expect(baseReg.get('http_request_duration_seconds_count', { method: 'get', outcome: 'client_error' })).toBe(1);

			const snap = await platform.metricsSnapshot();
			expect(snap).toContain('http_requests_total{method="get",outcome="client_error"} 1');
		} finally {
			handlerMod.server.closeAllConnections?.();
			await new Promise((resolve) => handlerMod.server.close(resolve));
		}
	}, 400000);
});
