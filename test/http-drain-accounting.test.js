import { expect, it } from 'vitest';
import { spawnSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { setImmediate } from 'node:timers/promises';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const hooks = `
export async function admin() {
	await globalThis.__renderGate;
	return new Response('ok');
}
`;

// Hold the application after the request reaches it. The exchange can close
// independently of the handler, in either order.
async function hold(path, run) {
	const payload = buildRuntime({
		native: true,
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ adminPath: '/__ops', adminAuthAcknowledged: true, allowedOrigins: '*' })
		},
		wsHandlerSource: hooks
	});
	const entered = Promise.withResolvers();
	const gate = Promise.withResolvers();
	globalThis.__renderGate = { then(resolve) { entered.resolve(); return gate.promise.then(resolve); } };
	const controller = new AbortController();
	let rt;
	try {
		rt = await bootRuntime(payload);
		const { drain } = await import(pathToFileURL(join(payload.dir, 'handler/lifecycle.js')).href);
		const closed = new Promise(resolve => rt.handler.server.once('request', (_, res) => res.once('close', resolve)));
		const request = fetch(rt.origin + path, { signal: controller.signal }).then(r => r.text()).catch(() => null);
		await Promise.race([entered.promise, request.then(() => { throw new Error('request missed its handler'); })]);
		await run({ rt, drain, request, closed, controller, release: gate.resolve });
	} finally {
		gate.resolve();
		controller.abort();
		await rt?.close();
		delete globalThis.__renderGate;
		payload.cleanup();
	}
}

it('shuts down cleanly with an unfinished admin handler', () =>
	hold('/__ops/status', async ({ rt, request }) => {
		expect(await rt.handler.shutdown({ timeoutMs: 1000 })).toBe(true);
		expect(await request).toBeNull();
	}));

it('waits for the renderer after a disconnect, then releases the drain', () =>
	hold('/api/share', async ({ rt, controller, closed, release, drain }) => {
		controller.abort();
		await closed;
		const drained = drain().then(() => true);
		expect(await Promise.race([drained, setImmediate(false)])).toBe(false);
		const shutdown = rt.handler.shutdown({ timeoutMs: 2000 });
		release();
		expect(await drained).toBe(true);
		expect(await shutdown).toBe(true);
	}));

it('still applies the shutdown deadline to a disconnected render', () =>
	hold('/api/share', async ({ rt, controller, closed }) => {
		controller.abort();
		await closed;
		expect(await rt.handler.shutdown({ timeoutMs: 100 })).toBe(false);
	}));

it('keeps an otherwise idle process running until the deadline', () => {
	const payload = buildRuntime({ native: true });
	try {
		const script = join(payload.dir, 'idle.mjs');
		writeFileSync(script, `
			import { connect } from 'node:net';
			const entered = Promise.withResolvers();
			globalThis.__renderGate = { then() { entered.resolve(); } };
			const { start, shutdown, server } = await import('./handler.js');
			await start('127.0.0.1', 0);
			const client = connect(server.address().port, '127.0.0.1', () => client.write('GET /api/share HTTP/1.1\\r\\nHost: x\\r\\n\\r\\n'));
			await entered.promise;
			client.destroy();
			console.log('clean: ' + await shutdown({ timeoutMs: 200 }));
		`);
		const { status, stdout } = spawnSync(process.execPath, [script], { encoding: 'utf8', timeout: 20000 });
		expect(stdout).toContain('clean: false');
		expect(status).toBe(0);
	} finally { payload.cleanup(); }
});
