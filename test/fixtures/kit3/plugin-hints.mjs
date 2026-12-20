import assert from 'node:assert/strict';
import { mkdirSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createServer, preview } from 'vite';

export function assertPluginHint(output) {
	for (const text of [
		"import adapter from 'svelte-adapter-ws';",
		"import { sveltekit } from '@sveltejs/kit/vite';",
		"import uws from 'svelte-adapter-ws/vite';",
		'export default { plugins: [sveltekit({ adapter: adapter({ websocket: true }) }), uws()] };',
		'keep sveltekit() without arguments'
	]) assert.ok(output.includes(text), output);
}

export async function checkPluginHints({ root, app, links, hooks, metrics, build }) {
	// Now give the same app esbuild. Plain modules can use the fallback,
	// but only Vite knows how to provide Kit 3's virtual imports.
	const link = join(app, 'node_modules/esbuild');
	symlinkSync(join(root, 'node_modules/esbuild'), link, 'junction');
	links.push(link);
	const virtual = /SvelteKit 3 virtual imports in server modules require the Vite plugin\. Add uws\(\)/;
	const env = "import { KIT3_MODULE_TOKEN } from '$app/env/private';\n";
	writeFileSync(hooks, env + 'export function open() { return KIT3_MODULE_TOKEN; }');
	const handlerError = build({ websocket: true }, false, virtual);
	assert.match(handlerError, /hooks\.ws\.ts imports \$app\/env\/private/);
	unlinkSync(hooks);
	writeFileSync(join(app, metrics), env + 'export default { token: KIT3_MODULE_TOKEN };');
	const metricsError = build({ websocket: { metrics } }, false, virtual);
	assert.match(metricsError, /metrics\.ts imports \$app\/env\/private/);

	writeFileSync(hooks, 'export function open() {}');
	mkdirSync(join(app, 'src/routes/check'));
	writeFileSync(join(app, 'src/routes/check/+server.js'), `
		export function GET({ platform }) {
			try { return new Response(platform?.requestId ?? 'absent'); }
			catch (error) { return new Response(error.message); }
		}
	`);
	const warning = build({ websocket: true }, false, null);
	assert.match(warning, /share modules between hooks\.ws and the server bundle/);
	assertPluginHint(warning);

	const request = globalThis.fetch;
	const cwd = process.cwd();
	process.chdir(app);
	try {
		const options = { host: '127.0.0.1', port: 0 };
		const dev = await createServer({ server: options, logLevel: 'error' });
		try {
			await dev.listen();
			const hint = await (await request(dev.resolvedUrls.local[0] + 'check')).text();
			assert.match(hint, /WebSocket platform not available in dev/);
			assertPluginHint(hint);
		} finally {
			await dev.close();
		}
		const server = await preview({ preview: options, logLevel: 'error' });
		try {
			assert.equal(await (await request(server.resolvedUrls.local[0] + 'check')).text(), 'absent');
		} finally {
			await server.close();
		}
	} finally {
		process.chdir(cwd);
	}
}
