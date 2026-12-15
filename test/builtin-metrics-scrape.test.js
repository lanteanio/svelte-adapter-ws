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
				platform.metrics.counter('http_requests_total').inc({ method: 'get', outcome: 'client_error' }, 5);
			}`,
			serverSource: `export class Server {
				async init() {}
				async respond(request, { platform }) {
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
			expect((await fetch(runtime.origin + '/missing')).status).toBe(404);
			const response = await fetch(runtime.origin + '/metrics');
			expect(response.status).toBe(200);
			expect(response.headers.get('content-type')).toContain('text/plain');
			const body = await response.text();
			expect(body).toContain('app_boot_total 1\n');
			expect(body.split('\n').filter(line => line.startsWith('http_requests_total{method="get",outcome="client_error"}'))).toEqual([
				'http_requests_total{method="get",outcome="client_error"} 6'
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
				platform.metrics.counter('http_requests_total').inc({ method: 'get', outcome: 'ok' }, 3);
				platform.metrics.counter('app_boot_total', 'Completed starts').inc();
			} },
			app: async (_req, res) => res.end(await platform.metricsSnapshot())
		});
		try {
			await expect.poll(() => platform).toBeDefined();
			const response = await fetch('http://127.0.0.1:' + dev.port + '/metrics');
			const text = await response.text();
			expect(text).toContain('app_boot_total 1\n');
			expect(text).toContain('http_requests_total{method="get",outcome="ok"} 3\n');
		} finally {
			await dev.close();
		}
	});

	it('retains compatible application counters and gauges under adapter names', async () => {
		const server = await createTestServer({});
		try {
			const registry = server.platform.metrics;
			const counter = registry.counter('http_requests_total', 'App requests', ['method', 'status']);
			counter.inc({ method: 'GET', status: '200' }, 5);
			const line = 'http_requests_total{method="GET",status="200"} 5\n';
			expect(registry.serialize()).toContain(line);
			expect(await server.platform.metricsSnapshot()).toContain(line);
			const gauge = registry.gauge('upgrade_deferred_depth');
			gauge.set(8);
			expect(await server.platform.metricsSnapshot()).toContain('upgrade_deferred_depth 8\n');
			gauge.remove();
			for (let i = 0; i < 4096; i++) gauge.set({ worker: String(i) }, 1);
			gauge.set(9); // Refused at capacity, so the removed sample stays absent.
			expect((await server.platform.metricsSnapshot()).includes('\nupgrade_deferred_depth ')).toBe(false);
			gauge.remove({ worker: '0' });
			gauge.set(9);
			expect(await server.platform.metricsSnapshot()).toContain('upgrade_deferred_depth 9\n');
		} finally {
			await server.close();
		}
	});

	it('includes application and plugin writes on the same series once across repeated snapshots', async () => {
		const server = await createTestServer({});
		try {
			const registry = server.platform.metrics;
			const authority = evictCommand(registry);
			authority.enqueue('p', [{ id: 3, cmd: 3 }]);
			const counter = registry.counter('smooth_commands_evicted_total');
			counter.inc({ queue: 'client' }, 5);
			for (const text of [registry.serialize(), await server.platform.metricsSnapshot(), await server.platform.metricsSnapshot()]) {
				expect(text.split('\n').filter(line => line.startsWith('smooth_commands_evicted_total{'))).toEqual([
					'smooth_commands_evicted_total{queue="client"} 7'
				]);
			}

			// A full family must still leave room in the snapshot for a new
			// adapter series, even if the registry could not store that series.
			for (let i = 0; i <= 4096; i++) counter.inc({ queue: 'app' + i });
			authority.inject('p', 1);
			authority.inject('p', 2);
			const snapshot = await server.platform.metricsSnapshot();
			expect(snapshot).toContain('smooth_commands_evicted_total{queue="server"} 1\n');
			expect(snapshot).toContain('smooth_commands_evicted_total{queue="client"} 7\n');
			expect(snapshot).toContain('smooth_commands_evicted_total{queue="app0"} 1\n');
			expect(snapshot).not.toContain('queue="app4096"');
			expect(snapshot.split('\n').filter(line => line.startsWith('smooth_commands_evicted_total{')).length).toBeLessThanOrEqual(4096);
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
			evictCommand(stale);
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
			registry.counter('smooth_commands_evicted_total').inc({ queue: 'client' }, 5);
		} finally {
			await server.close();
		}
		authority.enqueue('p', [{ id: 3, cmd: 3 }, { id: 4, cmd: 4 }]);
		expect(registry.serialize()).toContain('smooth_commands_evicted_total{queue="client"} 8\n');
		expect(await server.platform.metricsSnapshot()).toContain('smooth_commands_evicted_total{queue="client"} 6\n');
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
