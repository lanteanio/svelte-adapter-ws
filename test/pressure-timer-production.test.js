import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, vi } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

it('survives a failing memory read on the timer installed by the built server', async () => {
	const payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', pressure: { sampleIntervalMs: 1327 } })
		},
		wsHandlerSource: 'export function message() {}\n'
	});
	const load = file => import(pathToFileURL(path.join(payload.dir, file)).href);
	let server, diagnostics, runtime;
	try {
		runtime = await load('runtime.js');
		diagnostics = await load('diagnostic.js');
		const events = [];
		diagnostics.setOperationalEventSink(record => events.push(record));
		const callbacks = [];
		runtime.setRuntimeEnv({ timers: {
			setInterval(fn, ms) {
				if (ms === 1327) callbacks.push(fn);
				return setInterval(fn, ms);
			}
		} });
		server = await bootRuntime(payload);
		const { pressureSnapshot } = await load('handler/state.js');
		expect(callbacks).toHaveLength(1);
		const tick = callbacks[0];
		tick();
		const baseline = pressureSnapshot.memoryMB;
		expect(baseline).toBeGreaterThan(0);
		const usage = vi.spyOn(process, 'memoryUsage').mockImplementation(() => {
			throw Object.assign(new Error('fd limit'), { code: 'EMFILE' });
		});
		tick();
		tick();
		expect(pressureSnapshot.memoryMB).toBeGreaterThanOrEqual(baseline);
		expect(pressureSnapshot.stale).toBe(true);
		const errors = events.filter(e => e.event === 'pressure.sample-failed' && e.attributes.phase === 'memory');
		expect(errors).toHaveLength(1);
		expect(errors[0].attributes.error.code).toBe('EMFILE');
		usage.mockRestore();
		tick();
		expect(pressureSnapshot.stale).toBe(false);
	} finally {
		vi.restoreAllMocks();
		diagnostics?.setOperationalEventSink(null);
		await server?.close();
		runtime?.resetRuntimeEnv();
		payload.cleanup();
	}
});
