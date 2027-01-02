// The build half, end to end in-process: adapt() runs against a stub Builder,
// rollup really bundles the server output (kit-node included), the runtime is
// really copied with the production replace map, and the resulting build/
// tree BOOTS and answers - SSR, prerendered, static, probes and a WebSocket
// welcome. This is the lane that keeps the "production needs no
// devDependencies" claim honest: the emitted bundle is scanned for bare
// imports, and only `ws` and node builtins may remain.

import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { copyFileSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync, existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { builtinModules } from 'node:module';
import WebSocket from 'ws';
import { parse } from 'acorn';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
// esbuild captures its service cwd when it loads. Load it before entering
// the temporary app so the next suite can restart it after this app is gone.
import { stop as stopEsbuild } from 'esbuild';
import adapter from '../src/index.js';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

// The fake app must live inside this repo's tree: rollup and the runtime
// resolve @sveltejs/kit and ws by walking up from the build files, and a
// system-temp location has no node_modules above it. test/.tmp-adapt-* is
// gitignored.
const appDir = mkdtempSync(path.join(repoRoot, 'test', '.tmp-adapt-'));
const out = path.join(appDir, 'build');
const originalCwd = process.cwd();

const SERVER_SRC = `
export class Server {
	constructor(manifest) { this.manifest = manifest; }
	async init({ env, read }) { this.read = read; }
	async respond(request, { platform, getClientAddress }) {
		const p = new URL(request.url).pathname;
		if (p === '/api/read') {
			const stream = this.read('app.css');
			if (!(stream instanceof ReadableStream)) {
				return new Response('not a ReadableStream', { status: 500 });
			}
			return new Response(stream, {
				headers: { 'content-type': 'text/css' }
			});
		}
		return new Response('SSR:' + p, {
			status: p === '/missing' ? 404 : 200,
			headers: { 'content-type': 'text/html' }
		});
	}
}
`;

/**
 * builder.copy's placeholder substitution: word-boundary global replace of
 * each key, the same semantics the runtime's test harness mirrors.
 * @param {string} source @param {Record<string, string>} replace
 */
function substitute(source, replace) {
	let result = source;
	for (const [key, value] of Object.entries(replace)) {
		result = result.replace(new RegExp(`\\b${key}\\b`, 'g'), value);
	}
	return result;
}

/** @param {string} from @param {string} to @param {Record<string, string>} replace */
function copyTree(from, to, replace) {
	mkdirSync(to, { recursive: true });
	for (const entry of readdirSync(from, { withFileTypes: true })) {
		const src = path.join(from, entry.name);
		const dst = path.join(to, entry.name);
		if (entry.isDirectory()) copyTree(src, dst, replace);
		else writeFileSync(dst, substitute(readFileSync(src, 'utf8'), replace));
	}
}

/** The `__` server entries the fake build writes, in the order they must load. */
const EXTRA_ENTRIES = ['__a#b', "__it's", '__plain'];

/** @type {string[]} */
const warnings = [];

function makeBuilder() {
	const log = Object.assign((/** @type {string} */ msg) => {}, {
		minor() {},
		info() {},
		success() {},
		warn(/** @type {string} */ msg) { warnings.push(msg); },
		error(/** @type {string} */ msg) { warnings.push(msg); }
	});
	return {
		log,
		rimraf: (/** @type {string} */ p) => rmSync(p, { recursive: true, force: true }),
		mkdirp: (/** @type {string} */ p) => mkdirSync(p, { recursive: true }),
		getBuildDirectory: (/** @type {string} */ name) => path.join(appDir, '.svelte-kit', name),
		config: {
			kit: {
				paths: { base: '' },
				env: { dir: appDir, publicPrefix: 'PUBLIC_', privatePrefix: '' },
				files: { assets: path.join(appDir, 'static') },
				alias: {},
				version: { name: 'test' }
			}
		},
		writeClient(/** @type {string} */ dest) {
			mkdirSync(path.join(dest, '_app', 'immutable'), { recursive: true });
			writeFileSync(path.join(dest, 'app.css'), 'body { margin: 0 }');
			writeFileSync(path.join(dest, '_app', 'immutable', 'entry.js'), 'export const v = 1;');
			return [];
		},
		writePrerendered(/** @type {string} */ dest) {
			mkdirSync(dest, { recursive: true });
			writeFileSync(path.join(dest, 'about.html'), '<html>prerendered about</html>');
			return [];
		},
		writeServer(/** @type {string} */ dest) {
			mkdirSync(dest, { recursive: true });
			writeFileSync(path.join(dest, 'index.js'), SERVER_SRC);
			// Entries a Vite plugin adds to the server build, named the ways that
			// broke a specifier built from the name: Rollup writes `#` as `_`, and
			// an apostrophe ended a single-quoted import.
			for (const name of EXTRA_ENTRIES) {
				writeFileSync(path.join(dest, `${name}.js`), `(globalThis.__extraEntryRan ??= []).push(${JSON.stringify(name)});\n`);
			}
			return [];
		},
		generateManifest: () => "{ appPath: '_app', mimeTypes: {}, assets: new Set([]) }",
		getAppPath: () => '_app',
		prerendered: { paths: ['/about'] },
		compress: async () => {},
		hasServerInstrumentationFile: () => false,
		copy(/** @type {string} */ from, /** @type {string} */ to, /** @type {{ replace: Record<string, string> }} */ opts) {
			copyTree(from, to, opts.replace);
		}
	};
}

/** @type {any} */
let handler = null;
/** @type {number} */
let port = 0;

beforeAll(async () => {
	writeFileSync(path.join(appDir, 'package.json'), JSON.stringify({
		name: 'fake-app', private: true, type: 'module', dependencies: {}
	}));
	// A recording tracing provider: spans land on a global the booted runtime
	// shares with this test process, proving the configured module is bundled,
	// loaded, and armed - not just copied.
	writeFileSync(path.join(appDir, 'tracing-fixture.js'), [
		'export default {',
		'	startSpan(name, options) {',
		'		(globalThis.__traceSpans ??= []).push({ name, kind: options?.kind });',
		"		return { spanContext: () => ({ traceId: 'ab'.repeat(16), spanId: 'cd'.repeat(8), traceFlags: 1 }), end() {} };",
		'	}',
		'};',
		''
	].join('\n'));
	// adapt() reads package.json, the out path and hook candidates from cwd.
	process.chdir(appDir);
	// Exercise the esbuild fallback with a legal env key that cannot be
	// exported as a JS binding, and a comment ending inside WS_OPTIONS.
	writeFileSync('.env.production', 'class=private-fixture\nWS_BUILD_LABEL=fallback-ok\n');
	writeFileSync('hooks.ws.js', [
		"import { WS_BUILD_LABEL } from '$env/static/private';",
		'export function authenticate() { return new Response(WS_BUILD_LABEL); }'
	].join('\n'));
	const template = '<!doctype html><html lang="en" dir="ltr"><head><meta charset="utf-8"><title>Please wait</title>' +
		'<style>/* capacity */\u2028\u2029</style></head><body><main><h1>Please wait</h1>' +
		'<p role="status" aria-live="polite" aria-atomic="true">Waiting</p>' +
		'<form method="get"><button type="submit">Try again</button></form></main></body></html>';
	const websocket = {
		handler: './hooks.ws.js',
		upgradeAdmission: { maxConcurrent: 4, waitingRoom: { template } }
	};
	const instance = adapter({ out, websocket, tracing: './tracing-fixture.js',
		staticHeaders: { ['__proto__']: 'configured', 'x-template': 'text/*/plain' } });
	await instance.adapt(makeBuilder());
	process.chdir(originalCwd);

	process.env.PORT = '0';
	// The default same-origin WebSocket policy refuses to boot without a host
	// pin; a pinned ORIGIN is the production-shaped way to satisfy it.
	process.env.ORIGIN = 'http://127.0.0.1';
	handler = await import(pathToFileURL(path.join(out, 'handler.js')).href);
	await handler.start('127.0.0.1', 0);
	port = handler.server.address().port;
}, 120000);

afterAll(async () => {
	process.chdir(originalCwd);
	if (handler) await handler.shutdown({ timeoutMs: 2000 });
	delete process.env.PORT;
	delete process.env.ORIGIN;
	try {
		await stopEsbuild();
	} catch { /* continue removing the fixture if the service already stopped */ }
	for (let attempt = 0; attempt < 3; attempt++) {
		try {
			rmSync(appDir, { recursive: true, force: true });
			break;
		} catch {
			await new Promise((r) => setTimeout(r, 200));
		}
	}
});

/** @param {string} reqPath */
function get(reqPath) {
	return fetch(`http://127.0.0.1:${port}${reqPath}`);
}

it('warns when the bundled upgrade hook puts a cookie on the handshake', async () => {
	const warned = () => warnings.filter((line) => line.includes('Your upgrade() hook attaches Set-Cookie'));
	expect(warned()).toEqual([]);
	process.chdir(appDir);
	try {
		writeFileSync('hooks.cookie.js', [
			'const upgradeResponse = (userData, headers) => ({ userData, headers });',
			"export function upgrade() { return upgradeResponse({}, { 'x-a': '(', 'Set-Cookie': 'a=b' }); }"
		].join('\n'));
		await adapter({ out: path.join(appDir, 'build-cookie'), websocket: { handler: './hooks.cookie.js' } }).adapt(makeBuilder());
	} finally {
		process.chdir(originalCwd);
	}
	expect(warned()).toHaveLength(1);
	expect(warned()[0]).toMatch(/^\[adapter-ws\] /);
}, 60000);

it('allows optional platform reads while prerendering and previewing without a live plugin', () => {
	const emulator = adapter({ websocket: true }).emulate();
	for (const prerender of [false, true, 'auto']) {
		const platform = emulator.platform({ config: {}, prerender });
		expect(platform?.requestId).toBeUndefined();
		expect(platform).toBeUndefined();
	}
});

it('gives each emulated Kit request its own request ID and the dev platform', () => {
	const saved = globalThis.__uws_dev_platform;
	const shared = { workerId: 2 };
	try {
		globalThis.__uws_dev_platform = shared;
		const emulated = adapter({ websocket: {} }).emulate();
		const a = emulated.platform();
		const b = emulated.platform();
		expect(Object.getPrototypeOf(a)).toBe(shared);
		expect(a.requestId).toBeTruthy();
		expect(a.requestId).not.toBe(b.requestId);
	} finally {
		if (saved === undefined) delete globalThis.__uws_dev_platform;
		else globalThis.__uws_dev_platform = saved;
	}
});

describe('adapter build output', () => {
	it('boots a template containing a CSS comment and serves the private static env fallback', async () => {
		expect(warnings).toContain('[adapter-ws] Skipping reserved environment key "class" in $env/static/private.');
		expect(warnings.join(' ')).not.toContain('private-fixture');
		const response = await fetch(`http://127.0.0.1:${port}/__ws/auth`, {
			method: 'POST',
			headers: { 'x-requested-with': 'XMLHttpRequest', origin: 'http://127.0.0.1' }
		});
		expect(response.status).toBe(200);
		expect(await response.text()).toBe('fallback-ok');
	});

	it('loads standalone runtime dependencies even below an older adapter install', () => {
		const dir = mkdtempSync(path.join(tmpdir(), 'ws-deployed-'));
		try {
			const app = path.join(dir, 'app');
			const modules = path.join(app, 'node_modules');
			mkdirSync(modules, { recursive: true });
			for (const name of ['parse5', 'ws']) {
				symlinkSync(realpathSync(path.join(repoRoot, 'node_modules', name)), path.join(modules, name), 'junction');
			}
			copyFileSync(path.join(out, 'utils/html-parser.js'), path.join(app, 'parser.mjs'));
			copyFileSync(path.join(out, 'handler/ws-transport.js'), path.join(app, 'transport.mjs'));
			const load = () => execFileSync(process.execPath, ['--input-type=module', '--eval', `
				import assert from 'node:assert/strict';
				import { parse, loadHtmlParser } from './parser.mjs';
				import { WebSocket, WebSocketServer } from './transport.mjs';
				await loadHtmlParser();
				assert.equal(parse('<p>ok</p>').nodeName, '#document');
				assert.equal(WebSocket.OPEN, 1);
				new WebSocketServer({ noServer: true }).close();
			`], { cwd: app, stdio: 'pipe' });
			load();

			// Version 0.0.1 exports the adapter but not its package.json.
			const parent = path.join(dir, 'node_modules', 'svelte-adapter-ws');
			mkdirSync(parent, { recursive: true });
			writeFileSync(path.join(parent, 'package.json'), '{"exports":{".":"./src/index.js"}}');
			load();

			writeFileSync(path.join(parent, 'package.json'), '{');
			for (const code of ["(await import('./parser.mjs')).loadHtmlParser()", "import('./transport.mjs')"]) {
				expect(() => execFileSync(process.execPath, ['--input-type=module', '--eval', 'await ' + code], { cwd: app, stdio: 'pipe' }))
					.toThrow(/ERR_INVALID_PACKAGE_CONFIG/);
			}
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('emits the complete server tree', () => {
		for (const rel of [
			'index.js', 'handler.js',
			'server/index.js', 'server/manifest.js', 'server/kit-node.js', 'server/ws-handler.js',
			'meta/svelte-adapter-ws/package.json', 'meta/protocol.schema.json',
			'trace-context.js', 'tracing-provider.js'
		]) {
			expect(existsSync(path.join(out, rel)), `${rel} missing from build output`).toBe(true);
		}
	});

	it('bundles the configured tracing provider and arms it in the booted runtime', async () => {
		// The emitted provider is the BUNDLED user module behind its shape
		// validator, not the null stub.
		const provider = readFileSync(path.join(out, 'server/tracing-provider.js'), 'utf8');
		expect(provider).toContain('startSpan');
		expect(provider).not.toBe('export default null;\n');
		// A served request produces spans through the provider: the recording
		// fixture and this test share one process, so arming is observable.
		const before = (globalThis.__traceSpans ?? []).length;
		const res = await get('/api/echo');
		expect(res.status).toBe(200);
		const spans = globalThis.__traceSpans ?? [];
		expect(spans.length).toBeGreaterThan(before);
		expect(typeof spans[spans.length - 1].name).toBe('string');
	});

	it('imports every __ entry the server build carries, by the file Rollup wrote, in name order', async () => {
		// The startup file opens with one import per entry. Each must name a file
		// that exists - Rollup rewrote `#` - and loading them in that order runs
		// every entry once, sorted the same way on every filesystem.
		const index = readFileSync(path.join(out, 'index.js'), 'utf8');
		const { body } = parse(index, { ecmaVersion: 'latest', sourceType: 'module' });
		const entries = body.filter(node => node.type === 'ImportDeclaration' && node.specifiers.length === 0
			&& node.source.value.startsWith('./server/'));
		expect(entries).toHaveLength(EXTRA_ENTRIES.length);
		expect(body.slice(0, entries.length)).toEqual(entries);
		const specifiers = entries.map(node => node.source.value);
		for (const specifier of specifiers) {
			expect(existsSync(path.join(out, specifier)), specifier).toBe(true);
		}
		delete /** @type {any} */ (globalThis).__extraEntryRan;
		for (const specifier of specifiers) await import(pathToFileURL(path.join(out, specifier)).href);
		expect(/** @type {any} */ (globalThis).__extraEntryRan).toEqual([...EXTRA_ENTRIES].sort());
	});

	it('leaves no placeholder unreplaced in the copied runtime', () => {
		const source = readFileSync(path.join(out, 'handler.js'), 'utf8');
		expect(source).not.toMatch(/from 'MANIFEST'|from 'SERVER'|from 'KIT_NODE'|from 'WS_HANDLER'/);
	});

	it('keeps only literal dependency names and their subpaths external', async () => {
		const dir = path.join(appDir, 'external');
		const runtime = ['lodash.merge', 'lodash.merge/fp', 'a+b', 'a(b/sub', '@scope/pkg', '@scope/pkg/sub'];
		const bundled = ['lodashXmerge', 'aab', '@scope/pkg2'];
		for (const name of bundled) {
			const root = path.join(dir, 'node_modules', name);
			mkdirSync(root, { recursive: true });
			writeFileSync(path.join(root, 'package.json'), JSON.stringify({ name, type: 'module', main: './index.js' }));
			writeFileSync(path.join(root, 'index.js'), 'export default ' + JSON.stringify(name));
		}
		writeFileSync(path.join(dir, 'package.json'), JSON.stringify({
			type: 'module',
			dependencies: { 'lodash.merge': '*', 'a+b': '*', 'a(b': '*', '@scope/pkg': '*', '': '*' }
		}));
		const builder = makeBuilder();
		builder.getBuildDirectory = name => path.join(dir, '.svelte-kit', name);
		builder.writeServer = dest => {
			mkdirSync(dest, { recursive: true });
			const exports = [...runtime, ...bundled].map((name, i) =>
				`export { default as item${i} } from ${JSON.stringify(name)};`
			);
			writeFileSync(path.join(dest, 'index.js'), SERVER_SRC + exports.join('\n'));
			return [];
		};
		const target = path.join(dir, 'build');
		try {
			process.chdir(dir);
			await adapter({ out: target }).adapt(builder);
		} finally {
			process.chdir(originalCwd);
		}
		const output = readFileSync(path.join(target, 'server/index.js'), 'utf8');
		const ast = parse(output, { ecmaVersion: 'latest', sourceType: 'module' });
		const bare = ast.body.filter(node => node.source).map(node => node.source.value);
		expect(bare.sort()).toEqual(runtime.sort());
	}, 60000);

	it('bundles every devDependency: only ws and node builtins stay bare', () => {
		const allowed = new Set(['ws', ...builtinModules]);
		/** @type {string[]} */
		const offenders = [];
		const record = (/** @type {string} */ file, /** @type {unknown} */ spec) => {
			if (typeof spec !== 'string') return;
			if (spec.startsWith('.') || spec.startsWith('node:') || allowed.has(spec)) return;
			offenders.push(`${path.relative(out, file)} -> ${spec}`);
		};
		const scan = (/** @type {string} */ dir) => {
			for (const entry of readdirSync(dir, { withFileTypes: true })) {
				const abs = path.join(dir, entry.name);
				if (entry.isDirectory()) { scan(abs); continue; }
				if (!entry.name.endsWith('.js')) continue;
				// A real parse, not a regex: the bundled kit primitives carry
				// JSDoc type imports that only look like module specifiers.
				const ast = parse(readFileSync(abs, 'utf8'), { ecmaVersion: 'latest', sourceType: 'module' });
				const walk = (/** @type {any} */ node) => {
					if (node === null || typeof node !== 'object') return;
					if (Array.isArray(node)) { for (const item of node) walk(item); return; }
					if (typeof node.type === 'string') {
						if (
							node.type === 'ImportDeclaration' ||
							node.type === 'ExportAllDeclaration' ||
							(node.type === 'ExportNamedDeclaration' && node.source)
						) record(abs, node.source?.value);
						if (node.type === 'ImportExpression' && node.source?.type === 'Literal') {
							record(abs, node.source.value);
						}
					}
					for (const key of Object.keys(node)) {
						if (key !== 'type' && key !== 'loc' && key !== 'range') walk(node[key]);
					}
				};
				walk(/** @type {any} */ (ast).body);
			}
		};
		scan(path.join(out, 'server'));
		// The runtime copy at the build root rides the same production rule.
		const runtimeSource = readFileSync(path.join(out, 'handler.js'), 'utf8');
		expect(runtimeSource).not.toContain("'@sveltejs/kit");
		expect(offenders, offenders.join('\n')).toEqual([]);
	});

	it('boots and serves SSR, prerendered, static, probes and a WebSocket welcome', async () => {
		const health = await get('/healthz');
		expect(health.status).toBe(200);
		expect(await health.text()).toBe('OK');

		const ssr = await get('/some/route');
		expect(await ssr.text()).toBe('SSR:/some/route');

		const prerendered = await get('/about');
		expect(prerendered.status).toBe(200);
		expect(await prerendered.text()).toBe('<html>prerendered about</html>');

		const asset = await get('/app.css');
		expect(asset.status).toBe(200);
		expect(asset.headers.get('__proto__')).toBe('configured');
		expect(asset.headers.get('x-template')).toBe('text/*/plain');
		expect(await asset.text()).toBe('body { margin: 0 }');

		const readAsset = await get('/api/read');
		expect(readAsset.status).toBe(200);
		expect(await readAsset.text()).toBe('body { margin: 0 }');

		const welcome = await new Promise((resolve, reject) => {
			// The same-origin policy compares against the pinned ORIGIN; a
			// non-browser client has to present it explicitly.
			const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`, { origin: 'http://127.0.0.1' });
			ws.once('message', (raw) => { resolve(JSON.parse(raw.toString())); ws.close(); });
			ws.once('error', reject);
		});
		expect(/** @type {any} */ (welcome).type).toBe('welcome');
	});
});
