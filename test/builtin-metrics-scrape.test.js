import { describe, expect, it } from 'vitest';
import { createMetricRegistry, readBuiltInCustomSamples } from '../src/runtime/utils/metrics.js';
import { mergeSamples } from '../src/runtime/utils/metrics-merge.js';
import { createMetricsCollections } from '../src/runtime/metrics-collector.js';
import { createTestServer } from '../src/testing.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';

describe('scraping built-in metrics', () => {
	it('serves application and adapter samples from a real HTTP route', async () => {
		const payload = buildRuntime({
			native: true,
			replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
			wsHandlerSource: `export function init({ platform }) {
				platform.metrics.counter('app_boot_total', 'Completed starts').inc();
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
			expect(body).toContain('http_requests_total{method="get",outcome="client_error"} 1\n');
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
				platform.metrics.counter('app_boot_total', 'Completed starts').inc();
			} },
			app: async (_req, res) => res.end(await platform.metricsSnapshot())
		});
		try {
			await expect.poll(() => platform).toBeDefined();
			const response = await fetch('http://127.0.0.1:' + dev.port + '/metrics');
			expect(await response.text()).toContain('app_boot_total 1\n');
		} finally {
			await dev.close();
		}
	});

	it('never silently drops an accepted write under an adapter name', async () => {
		const server = await createTestServer({});
		try {
			const registry = server.platform.metrics;
			let counter;
			try {
				counter = registry.counter('http_requests_total', 'App requests', ['method', 'status']);
			} catch (error) {
				expect(error.message).toMatch(/reserved|conflict|already registered/i);
				return;
			}
			counter.inc({ method: 'GET', status: '200' }, 5);
			const line = 'http_requests_total{method="GET",status="200"} 5\n';
			expect(registry.serialize()).toContain(line);
			expect(await server.platform.metricsSnapshot()).toContain(line);
		} finally {
			await server.close();
		}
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
