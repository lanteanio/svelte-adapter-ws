// Test-side mirror of the adapter's runtime emission: copy src/runtime into a
// temp payload dir applying the same placeholder replace map adapt() uses,
// and lay a fixture server/manifest/client tree beside it. Tests then import
// the REAL runtime files and drive them over real sockets - the same code
// path a production build executes, minus the SvelteKit build itself.

import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { pathToFileURL } from 'node:url';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
const runtimeDir = path.join(repoRoot, 'src', 'runtime');

/**
 * Replicates builder.copy's placeholder substitution: word-boundary global
 * replace of each key.
 *
 * @param {string} source
 * @param {Record<string, string>} replace
 * @returns {string}
 */
function substitute(source, replace) {
	let out = source;
	for (const [key, value] of Object.entries(replace)) {
		out = out.replace(new RegExp(`\\b${key}\\b`, 'g'), value);
	}
	// The payload lives outside the repository. Pin its bare imports to
	// this install so a plain Node child can run it without Vite's resolver.
	const adapter = "import.meta.resolve('svelte-adapter-ws/package.json')";
	if (out.includes(adapter)) out = out.replace(adapter, JSON.stringify(import.meta.resolve('svelte-adapter-ws/package.json')));
	for (const name of ['ws', 'parse5']) {
		if (out.includes("from '" + name + "';")) out = out.replace("from '" + name + "';", `from ${JSON.stringify(import.meta.resolve(name))};`);
	}
	return out;
}

/**
 * @param {string} from
 * @param {string} to
 * @param {Record<string, string>} replace
 */
function copyRuntime(from, to, replace) {
	mkdirSync(to, { recursive: true });
	for (const entry of readdirSync(from, { withFileTypes: true })) {
		const src = path.join(from, entry.name);
		const dst = path.join(to, entry.name);
		if (entry.isDirectory()) {
			copyRuntime(src, dst, replace);
		} else {
			writeFileSync(dst, substitute(readFileSync(src, 'utf8'), replace));
		}
	}
}

/**
 * The default fixture SvelteKit "server": routes crafted for the HTTP-half
 * integration suite. Lives inside the payload as server/index.js, exactly
 * where the build would put the bundled app.
 */
const FIXTURE_SERVER = `
export class Server {
	constructor(manifest) {
		this.manifest = manifest;
	}
	async init({ env, read }) {
		this.env = env;
		this.read = read;
	}
	async respond(request, { platform, getClientAddress }) {
		const url = new URL(request.url);
		const p = url.pathname;
		if (p === '/api/echo') {
			let body = null;
			if (request.method !== 'GET' && request.method !== 'HEAD') {
				// Real SvelteKit maps a body-limit stream error to its status;
				// the fixture mirrors that mapping.
				try {
					body = await request.text();
				} catch (err) {
					return new Response(String(err && err.message || err), { status: (err && err.status) || 500 });
				}
			}
			return new Response(JSON.stringify({
				method: request.method,
				url: request.url,
				requestId: platform.requestId,
				isWarmup: platform.isWarmupRequest(request),
				clientAddress: getClientAddress(),
				xff: request.headers.get('x-forwarded-proto') || null,
				body
			}), { headers: { 'content-type': 'application/json' } });
		}
		if (p === '/api/big') {
			return new Response('<html>' + 'x'.repeat(8192) + '</html>', {
				headers: { 'content-type': 'text/html' }
			});
		}
		if (p === '/api/charset') {
			return new Response('<html>' + 'c'.repeat(4096) + '</html>', {
				headers: { 'content-type': 'text/html; charset=utf-8' }
			});
		}
		if (p === '/api/chunked') {
			const enc = new TextEncoder();
			const stream = new ReadableStream({
				async start(controller) {
					for (let i = 0; i < 4; i++) {
						controller.enqueue(enc.encode('chunk-' + i + '-' + 'z'.repeat(2048)));
						await new Promise((r) => setTimeout(r, 5));
					}
					controller.close();
				}
			});
			return new Response(stream, { headers: { 'content-type': 'text/html' } });
		}
		if (p === '/api/share') {
			await globalThis.__renderGate;
			const user = request.headers.get('x-user');
			const policy = request.headers.get('x-policy');
			const headers = new Headers({ 'cache-control': 'public' });
			if (policy === 'cookie') headers.set('set-cookie', 'sid=' + user + '; Path=/');
			else if (policy === 'language') headers.set('vary', 'Accept-Language');
			else if (policy === 'star') headers.set('vary', '*');
			// A request header that shares its name with a response directive.
			else if (policy === 'directive-name') headers.set('vary', 'S-Maxage');
			else if (policy === 'encoding') headers.set('content-encoding', 'identity');
			else if (policy === 'partial') return new Response(user, { headers, status: 206 });
			else if (policy === 'unmarked') headers.delete('cache-control');
			else if (policy === 'late-private') {
				const response = new Response(new ReadableStream({
					pull(controller) {
						response.headers.set('cache-control', 'private');
						controller.enqueue(new TextEncoder().encode(user));
						controller.close();
					}
				}, { highWaterMark: 0 }), { headers });
				return response;
			} else if (policy) headers.set('cache-control', policy);
			return new Response(user, { headers });
		}
		if (p === '/api/tiny') {
			return new Response('ok', { headers: { 'content-type': 'text/html' } });
		}
		if (p === '/api/hold') {
			// A request that stays in flight for ms, announcing both edges on
			// stdout so a test reads "in flight" and "released" off the server's
			// own output rather than assuming them from a delay, and its signal
			// aborting, with the reason.
			const ms = Number(url.searchParams.get('ms') || '1000');
			request.signal.addEventListener('abort', () => {
				console.log('[hold] aborted: ' + (request.signal.reason?.message ?? String(request.signal.reason)));
			}, { once: true });
			console.log('[hold] holding');
			await new Promise((r) => setTimeout(r, ms));
			console.log('[hold] released');
			return new Response('held', { headers: { 'content-type': 'text/plain' } });
		}
		if (p === '/api/cookie') {
			const headers = new Headers({ 'content-type': 'text/html' });
			headers.append('set-cookie', 'a=1; Path=/');
			headers.append('set-cookie', 'b=2; Path=/');
			return new Response('<html>' + 'c'.repeat(4096) + '</html>', { headers });
		}
		if (p === '/api/slow') {
			await new Promise((r) => setTimeout(r, 300));
			return new Response('slow-done', { headers: { 'content-type': 'text/plain' } });
		}
		if (p === '/api/bulk') {
			// One answer larger than the loopback holds while its client is not
			// reading: it ends at once and is still being written for a while.
			return new Response('b'.repeat(32 * 1024 * 1024), { headers: { 'content-type': 'text/plain' } });
		}
		if (p === '/api/counted') {
			globalThis.__renders = (globalThis.__renders || 0) + 1;
			await new Promise((r) => setTimeout(r, 100));
			const json = request.headers.get('accept') === 'application/json';
			return new Response(json ? '{"page":"counted"}' : '<html>' + 'y'.repeat(2048) + '</html>', {
				headers: { 'content-type': json ? 'application/json' : 'text/html', 'cache-control': 'public', vary: 'Accept' }
			});
		}
		if (p === '/api/huge') {
			// A finite body well over the dedup share cap: most of it is
			// produced immediately, the tail only after a pause, so a client
			// that receives the early bulk before the tail exists proves the
			// leader streamed past the cap instead of buffering to the end.
			globalThis.__renders = (globalThis.__renders || 0) + 1;
			const enc = new TextEncoder();
			const block = 'h'.repeat(65536);
			const stream = new ReadableStream({
				async start(controller) {
					for (let i = 0; i < 9; i++) controller.enqueue(enc.encode(block));
					await new Promise((r) => setTimeout(r, 400));
					controller.enqueue(enc.encode('tail'));
					controller.close();
				}
			});
			return new Response(stream, { headers: { 'content-type': 'text/html' } });
		}
		if (p === '/api/read') {
			const stream = this.read('hello.txt');
			return new Response(stream, { headers: { 'content-type': 'text/plain' } });
		}
		if (p === '/api/error') {
			throw new Error('boom');
		}
		if (p === '/api/sse') {
			// Two events, then the stream stays open: the writer streams once it
			// has a second chunk.
			const stream = new ReadableStream({
				async start(controller) {
					controller.enqueue(new TextEncoder().encode('data: 1\\n\\n'));
					await new Promise((resolve) => setTimeout(resolve, 20));
					controller.enqueue(new TextEncoder().encode('data: 2\\n\\n'));
				}
			});
			return new Response(stream, { headers: { 'content-type': 'text/event-stream' } });
		}
		return new Response('SSR:' + p, {
			status: p === '/missing' ? 404 : 200,
			headers: { 'content-type': 'text/html' }
		});
	}
}
`;

/**
 * Build a runnable runtime payload in a temp dir.
 *
 * Every payload has its own path, so Vite transforms all of its modules again,
 * and it does so in the one Vitest main process that serves every worker. On a
 * busy machine that queue alone can outlast a hook. `native` leaves the import
 * to Node (see `server.deps.external` in vitest.config.js); use it for a suite
 * that does not mock modules of the payload.
 *
 * @param {{
 *   replace?: Partial<Record<string, string>>,
 *   serverSource?: string,
 *   manifestSource?: string,
 *   trustTraceparent?: 'always' | 'proxy' | 'never',
 *   metricsRegistrySource?: string,
 *   waitingRoomRendererSource?: string,
 *   files?: Record<string, string | Buffer>,
 *   mtime?: Date,
 *   native?: boolean
 * }} [options]
 * @returns {{ dir: string, importRuntime: () => Promise<any>, cleanup: () => void }}
 */
export function buildRuntime(options = {}) {
	const dir = mkdtempSync(path.join(tmpdir(), options.native ? 'saw-rt-native-' : 'saw-rt-'));
	if (options.native) writeFileSync(path.join(dir, 'package.json'), '{"type":"module"}\n');

	// Defaults mirror adapt()'s production defaults so tests boot what a real
	// build boots; a test that needs a different value overrides per key.
	const replace = {
		MANIFEST: './server/manifest.js',
		KIT_NODE: './server/kit-node.js',
		WS_HANDLER: './server/ws-handler.js',
		METRICS_REGISTRY: './server/metrics-registry.js',
		WAITING_ROOM_RENDERER: './server/waiting-room-renderer.js',
		ENV_PREFIX: JSON.stringify(''),
		PRECOMPRESS: JSON.stringify(true),
		WS_ENABLED: JSON.stringify(false),
		WS_PATH: JSON.stringify('/ws'),
		WS_AUTH_PATH: JSON.stringify('/__ws/auth'),
		WS_OPTIONS: JSON.stringify(null),
		HEALTH_CHECK_PATH: JSON.stringify('/healthz'),
		READINESS_CHECK_PATH: JSON.stringify('/readyz'),
		WARMUP_PATHS: JSON.stringify(['/']),
		BODY_LIMIT_RULES: '[]',
		STATIC_HEADERS: JSON.stringify(null),
		STATIC_CACHE_CONTROL: JSON.stringify(null),
		STATIC_DOTFILES: JSON.stringify(false),
		STATIC_LAST_MODIFIED: JSON.stringify(false),
		PRIMARY_INIT: './server/primary-init.js',
		WORKERS_CONFIG: JSON.stringify({ compute: 0 }),
		...options.replace
	};

	copyRuntime(runtimeDir, dir, /** @type {Record<string, string>} */ (replace));

	// Mirror adapt()'s post-copy fixups: the tracing helper reaches
	// trace-context.js at the payload root, and the provider stub keeps the
	// bridge import resolvable.
	const tracingPath = path.join(dir, 'tracing.js');
	writeFileSync(
		tracingPath,
		readFileSync(tracingPath, 'utf8').replace("from '../trace-context.js';", "from './trace-context.js';")
	);
	writeFileSync(path.join(dir, 'trace-context.js'), readFileSync(path.join(repoRoot, 'src', 'trace-context.js'), 'utf8'));
	writeFileSync(path.join(dir, 'tracing-provider.js'), 'export default null;\n');
	writeFileSync(path.join(dir, 'tracing-bridge.js'),
		"export { default as tracingProvider } from './tracing-provider.js';\n" +
		`export const trustTraceparent = ${JSON.stringify(options.trustTraceparent ?? 'always')};\n`
	);

	mkdirSync(path.join(dir, 'server'), { recursive: true });
	writeFileSync(path.join(dir, 'server', 'index.js'), options.serverSource ?? FIXTURE_SERVER);
	writeFileSync(path.join(dir, 'server', 'ws-handler.js'), options.wsHandlerSource ?? '// No WebSocket handler configured\n');
	// The metrics-registry stub adapt() always writes, WebSocket lane or not:
	// metrics-bridge.js imports the placeholder unconditionally, so an absent
	// module is a hard resolution failure for the whole payload. A test that
	// configures a registry overrides with metricsRegistrySource.
	writeFileSync(
		path.join(dir, 'server', 'metrics-registry.js'),
		options.metricsRegistrySource ?? 'export default null;\n'
	);
	// The waiting-room renderer stub adapt() writes when no renderer module is
	// configured; a test that ships one overrides with waitingRoomRendererSource.
	writeFileSync(
		path.join(dir, 'server', 'waiting-room-renderer.js'),
		options.waitingRoomRendererSource ?? 'export default null;\n'
	);
	// The primaryInit stub adapt() writes when the option is absent; a cluster
	// test overrides with primaryInitSource.
	writeFileSync(path.join(dir, 'server', 'primary-init.js'), options.primaryInitSource ?? 'export default null;\n');
	writeFileSync(
		path.join(dir, 'server', 'manifest.js'),
		options.manifestSource ??
			[
				"import { Server } from './index.js';",
				"export const server = new Server({ appPath: '_app' });",
				"export const appPath = '_app';",
				"export const prerendered = new Set(['/about', '/docs']);",
				"export const base = ''; export const routePatterns = [];"
			].join('\n')
	);
	// The public kit primitives resolve from this repo's own devDependency in
	// tests (resolved here, in repo context, because the temp payload has no
	// node_modules); the real build bundles them into the payload instead.
	const kitNodeUrl = import.meta.resolve('@sveltejs/kit/node');
	writeFileSync(
		path.join(dir, 'server', 'kit-node.js'),
		`export { getRequest, setResponse, createReadableStream } from ${JSON.stringify(kitNodeUrl)};\n`
	);

	for (const [rel, content] of Object.entries(options.files ?? {})) {
		const abs = path.join(dir, rel);
		mkdirSync(path.dirname(abs), { recursive: true });
		writeFileSync(abs, content);
		if (options.mtime) utimesSync(abs, options.mtime, options.mtime);
	}

	return {
		dir,
		importRuntime: () => import(pathToFileURL(path.join(dir, 'handler.js')).href),
		cleanup: () => rmSync(dir, { recursive: true, force: true })
	};
}

/**
 * Boot a built payload's handler on an ephemeral loopback port.
 *
 * @param {{ dir: string, importRuntime: () => Promise<any> }} payload
 * @returns {Promise<{ handler: any, port: number, origin: string, close: () => Promise<void> }>}
 */
export async function bootRuntime(payload) {
	const handler = await payload.importRuntime();
	await handler.start('127.0.0.1', 0);
	const port = handler.server.address().port;
	return {
		handler,
		port,
		origin: `http://127.0.0.1:${port}`,
		close: () => handler.shutdown({ timeoutMs: 2000 })
	};
}
