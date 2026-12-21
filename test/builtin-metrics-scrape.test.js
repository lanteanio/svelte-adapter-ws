import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { describe, expect, it } from 'vitest';
import { createMetricRegistry, readBuiltInCustomSamples } from '../src/runtime/utils/metrics.js';
import { mergeSamples } from '../src/runtime/utils/metrics-merge.js';
import { createMetricsCollections } from '../src/runtime/metrics-collector.js';
import { createSmoothAuthority } from '../src/plugins/smooth/server.js';
import { createTestServer } from '../src/testing.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';

function evictCommand(metrics) {
	const authority = createSmoothAuthority({ apply: (s, n) => s + n, queueCap: 1, metrics });
	authority.ensure('p', {}, 0);
	authority.enqueue('p', [{ id: 1, cmd: 1 }, { id: 2, cmd: 2 }]);
	return authority;
}

describe('scraping built-in metrics', () => {
	it('serves application and adapter samples from a real HTTP route', async () => {
		const payload = buildRuntime({
			native: true,
			replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
			wsHandlerSource: `export function init({ platform }) {
				platform.metrics.counter('app_boot_total', 'Completed starts').inc();
				platform.metrics.counter('app_requests_total').inc({ method: 'get', outcome: 'client_error' }, 5);
			}`,
			serverSource: `export class Server {
				async init() {}
				async respond(request, { platform }) {
					if (new URL(request.url).pathname === '/reserved') {
						try { platform.metrics.counter('http_requests_total'); }
						catch (error) { return new Response(error.message); }
						return new Response('accepted');
					}
					if (new URL(request.url).pathname !== '/metrics') return new Response(null, { status: 404 });
					return new Response(await platform.metricsSnapshot(), {
						headers: { 'content-type': 'text/plain; version=0.0.4' }
					});
				}
			}`
		});
		let runtime;
		try {
			runtime = await bootRuntime(payload);
			const relay = await import(pathToFileURL(resolve(payload.dir, 'handler/relay.js')).href);
			relay.setRelayFrameCeiling(1024);
			const oversized = 'x'.repeat(1025);
			relay.batchRelay('room', oversized, false, null, undefined, undefined, undefined, true);
			relay.batchRelayCoalesced('room', 'event', 'key', oversized, true);
			relay.relayBatched([{ topic: 'room', env: oversized, seq: null }], false);
			// A source plugin writes to a registry from the built runtime.
			evictCommand(runtime.handler.platform.metrics);
			const refusal = await fetch(runtime.origin + '/reserved');
			expect(await refusal.text()).toContain('http_requests_total" is reserved by svelte-adapter-ws');
			expect((await fetch(runtime.origin + '/missing')).status).toBe(404);
			const response = await fetch(runtime.origin + '/metrics');
			expect(response.status).toBe(200);
			expect(response.headers.get('content-type')).toContain('text/plain');
			const body = await response.text();
			for (const lane of ['publish', 'batched', 'coalesced']) {
				expect(body).toContain('relay_frame_refused_total{lane="' + lane + '"} 1\n');
			}
			expect(body).toContain('app_boot_total 1\n');
			expect(body).toContain('smooth_commands_evicted_total{queue="client"} 1\n');
			expect(body).toContain('app_requests_total{method="get",outcome="client_error"} 5\n');
			expect(body.split('\n').filter(line => line.startsWith('http_requests_total{method="get",outcome="client_error"}'))).toEqual([
				'http_requests_total{method="get",outcome="client_error"} 1'
			]);
		} finally {
			await runtime?.close();
			payload.cleanup();
		}
	});

	it('preserves application instruments through the Vite dev server', async () => {
		let platform;
		const dev = await bootViteDev({
			handler: { init(ctx) {
				platform = ctx.platform;
				platform.metrics.counter('app_requests_total').inc({ method: 'get', outcome: 'ok' }, 3);
				evictCommand(platform.metrics);
				platform.metrics.counter('app_boot_total', 'Completed starts').inc();
			} },
			app: async (_req, res) => res.end(await platform.metricsSnapshot())
		});
		try {
			await expect.poll(() => platform).toBeDefined();
			const response = await fetch('http://127.0.0.1:' + dev.port + '/metrics');
			const text = await response.text();
			expect(text).toContain('app_boot_total 1\n');
			expect(text).toContain('app_requests_total{method="get",outcome="ok"} 3\n');
			const sample = 'smooth_commands_evicted_total{queue="client"} 1\n';
			expect(platform.metrics.serialize()).toContain(sample);
			expect(text).toContain(sample);
			expect(() => platform.metrics.counter('http_requests_total')).toThrow(/reserved/);
		} finally {
			await dev.close();
		}
	});

	it('stops collecting from replaced and closed Vite registries', async () => {
		const external = createMetricRegistry();
		const closing = Promise.withResolvers();
		const release = Promise.withResolvers();
		let platform;
		const dev = await bootViteDev({
			handler: {
				init(ctx) {
					const stale = ctx.platform.metrics;
					ctx.platform.setMetrics(external);
					expect(() => evictCommand(stale)).toThrow(/read platform\.metrics again/i);
					platform = ctx.platform;
				},
				shutdown() {
					closing.resolve();
					return release.promise;
				}
			}
		});
		const sample = 'smooth_commands_evicted_total{queue="client"}';
		let stopped;
		try {
			await expect.poll(() => platform).toBeDefined();
			expect(await platform.metricsSnapshot()).not.toContain(sample);
			const authority = evictCommand(external);
			expect(await platform.metricsSnapshot()).toContain(sample + ' 1\n');
			stopped = dev.close();
			await closing.promise;
			authority.enqueue('p', [{ id: 3, cmd: 3 }]);
			expect(external.serialize()).toContain(sample + ' 2\n');
			expect(await platform.metricsSnapshot()).toContain(sample + ' 1\n');
		} finally {
			release.resolve();
			await (stopped ?? dev.close());
		}
	});

	it('keeps application samples separate and respects removal at capacity', async () => {
		const server = await createTestServer({});
		try {
			const registry = server.platform.metrics;
			expect(() => registry.gauge('metrics_snapshot_workers_reporting')).toThrow(/reserved/);
			const counter = registry.counter('app_requests_total', 'App requests', ['method', 'status']);
			counter.inc({ method: 'GET', status: '200' }, 5);
			const line = 'app_requests_total{method="GET",status="200"} 5\n';
			expect(registry.serialize()).toContain(line);
			expect(await server.platform.metricsSnapshot()).toContain(line);
			const gauge = registry.gauge('app_waiting');
			gauge.set(8);
			expect(await server.platform.metricsSnapshot()).toContain('app_waiting 8\n');
			gauge.remove();
			for (let i = 0; i < 4096; i++) gauge.set({ worker: String(i) }, 1);
			gauge.set(9); // Refused at capacity, so the removed sample stays absent.
			expect(registry.serialize()).not.toContain('\napp_waiting ');
			gauge.remove({ worker: '0' });
			gauge.set(9);
			expect(registry.serialize()).toContain('app_waiting 9\n');

			// A snapshot shares its series budget across all families.
			for (let i = 1; i < 32; i++) gauge.remove({ worker: String(i) });
			expect(await server.platform.metricsSnapshot()).toContain('app_waiting 9\n');
		} finally {
			await server.close();
		}
	});

	it('reserves plugin counters and counts each eviction once across repeated snapshots', async () => {
		const server = await createTestServer({});
		try {
			const registry = server.platform.metrics;
			const authority = evictCommand(registry);
			authority.enqueue('p', [{ id: 3, cmd: 3 }]);
			expect(() => registry.counter('smooth_commands_evicted_total')).toThrow(/reserved/);
			for (const text of [registry.serialize(), await server.platform.metricsSnapshot(), await server.platform.metricsSnapshot()]) {
				expect(text.split('\n').filter(line => line.startsWith('smooth_commands_evicted_total{'))).toEqual([
					'smooth_commands_evicted_total{queue="client"} 2'
				]);
			}

			const counter = registry.counter('app_evictions_total');
			for (let i = 0; i <= 4096; i++) counter.inc({ queue: 'app' + i });
			authority.inject('p', 1);
			authority.inject('p', 2);
			const snapshot = await server.platform.metricsSnapshot();
			expect(snapshot).toContain('smooth_commands_evicted_total{queue="server"} 1\n');
			expect(snapshot).toContain('smooth_commands_evicted_total{queue="client"} 2\n');
			expect(snapshot).toContain('app_evictions_total{queue="app0"} 1\n');
			expect(snapshot).not.toContain('queue="app4096"');
			expect(registry.serialize().split('\n').filter(line => line.startsWith('app_evictions_total{'))).toHaveLength(4096);
			expect(snapshot).not.toContain('queue="app4095"');
			counter.inc({ queue: 'app0' }, 4);
			expect(await server.platform.metricsSnapshot()).toContain('app_evictions_total{queue="app0"} 5\n');
		} finally {
			await server.close();
		}
	});

	it('collects plugin writes only from the active registry', async () => {
		const server = await createTestServer({});
		const stale = server.platform.metrics;
		const external = createMetricRegistry();
		try {
			server.platform.setMetrics(external);
			expect(() => evictCommand(stale)).toThrow(/read platform\.metrics again/i);
			expect(await server.platform.metricsSnapshot()).not.toContain('smooth_commands_evicted_total{');
			evictCommand(external);
			expect(await server.platform.metricsSnapshot()).toContain('smooth_commands_evicted_total{queue="client"} 1\n');
		} finally {
			await server.close();
		}
	});

	it('keeps the final built-in sample after a detached plugin continues to emit', async () => {
		const server = await createTestServer({});
		const registry = server.platform.metrics;
		let authority;
		try {
			authority = evictCommand(registry);
		} finally {
			await server.close();
		}
		authority.enqueue('p', [{ id: 3, cmd: 3 }, { id: 4, cmd: 4 }]);
		expect(registry.serialize()).toContain('smooth_commands_evicted_total{queue="client"} 3\n');
		expect(await server.platform.metricsSnapshot()).toContain('smooth_commands_evicted_total{queue="client"} 1\n');
	});

	it('keeps label sets distinct when values contain the key separator', async () => {
		const server = await createTestServer({});
		try {
			const registry = server.platform.metrics;
			const c = registry.counter('app_events_total', 'Events', ['a', 'b']);
			c.inc({ a: 'x\0b\0y', b: 'z' }, 3);
			c.inc({ a: 'x', b: 'y\0b\0z' }, 7);
			for (const text of [registry.serialize(), await server.platform.metricsSnapshot()]) {
				expect(text).toContain('app_events_total{a="x\0b\0y",b="z"} 3\n');
				expect(text).toContain('app_events_total{a="x",b="y\0b\0z"} 7\n');
			}

			const collector = createMetricsCollections();
			collector.begin('scrape', 1, [1]);
			collector.note(1, 1, readBuiltInCustomSamples(registry));
			collector.retire(1);
			collector.take();
			const next = createMetricRegistry({ builtIn: true });
			next.counter('app_events_total', 'Events', ['a', 'b']).inc({ b: 'z', a: 'x\0b\0y' }, 5);
			const merged = mergeSamples([
				collector.retiredReport(), { worker: 2, samples: readBuiltInCustomSamples(next) }
			], { expected: 1, reporting: 1 });
			expect(merged.split('\n').filter(line => line.startsWith('app_events_total{')).sort()).toEqual([
				'app_events_total{a="x\0b\0y",b="z"} 8',
				'app_events_total{a="x",b="y\0b\0z"} 7'
			]);
		} finally {
			await server.close();
		}
	});
});
