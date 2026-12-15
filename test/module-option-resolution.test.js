import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { assertBundledHandlerMatches, assertBundledMetricsMatches } from '../src/index.js';
import { kitAliases, resolveAliasedModule } from '../src/module-option.js';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

describe('SvelteKit alias resolution for handler and metrics options', () => {
	const log = () => {
		const warnings = [];
		return { warn: (m) => warnings.push(m), warnings };
	};

	it('resolves $lib and custom kit.alias entries for handler and metrics origin checks', () => {
		const aliases = kitAliases({ files: { lib: 'src/lib' }, alias: { '$server/*': 'src/server/*' } }, false);
		const l = log();
		expect(resolveAliasedModule('$lib/ws.js', aliases)).toBe(path.resolve('src/lib/ws.js'));
		expect(resolveAliasedModule('$server/metrics.js', aliases)).toBe(path.resolve('src/server/metrics.js'));

		expect(() =>
			assertBundledHandlerMatches(
				'$lib/ws.js',
				{ source: 'src/lib/ws.js', absolute: path.resolve(ROOT, 'src/lib/ws.js'), from: 'websocket.handler in SvelteKit config' },
				l,
				aliases
			)
		).not.toThrow();

		expect(() =>
			assertBundledMetricsMatches(
				'$server/metrics.js',
				{ source: 'src/server/metrics.js', absolute: path.resolve(ROOT, 'src/server/metrics.js'), from: 'websocket.metrics in SvelteKit config' },
				l,
				aliases
			)
		).not.toThrow();

		expect(() =>
			assertBundledHandlerMatches(
				'$lib/ws.js',
				{ source: 'src/hooks.ws.js', absolute: path.resolve(ROOT, 'src/hooks.ws.js'), from: 'auto-discovered src/hooks.ws.js' },
				l,
				aliases
			)
		).toThrow(/names a different module than the one that was built/);

		expect(l.warnings).toHaveLength(0);
	});

	it('matches aliased handler via origin.configured when Vite root differs from cwd', () => {
		const l = log();
		expect(() =>
			assertBundledHandlerMatches(
				'$lib/ws.js',
				{ source: 'src/lib/ws.js', absolute: '/other/root/src/lib/ws.js', configured: '$lib/ws.js', from: 'websocket.handler in SvelteKit config' },
				l
			)
		).not.toThrow();
		expect(l.warnings).toHaveLength(0);
	});

	it('resolves $lib handler in the Vite plugin SSR build and records configured specifier', async () => {
		const mod = await import('../src/vite.js');
		const plugin = mod.default();
		await plugin.configResolved({
			root: ROOT,
			build: { ssr: true },
			plugins: [{
				name: 'vite-plugin-sveltekit-setup',
				api: {
					options: {
						kit: {
							files: { lib: 'test' },
							adapter: {
								name: 'adapter-ws',
								websocketHandler: '$lib/vite.test.js'
							}
						}
					}
				}
			}]
		});
		const emitted = [];
		plugin.buildStart.call({
			emitFile: (entry) => emitted.push(entry),
			environment: { name: 'ssr' }
		});
		const chunk = emitted.find((e) => e.fileName === 'ws-handler.js');
		const origin = JSON.parse(emitted.find((e) => e.fileName === 'ws-handler.origin.json').source);
		expect(chunk?.id).toBe(path.resolve(ROOT, 'test/vite.test.js'));
		expect(origin.absolute).toBe(path.resolve(ROOT, 'test/vite.test.js'));
		expect(origin.configured).toBe('$lib/vite.test.js');
	});
});
