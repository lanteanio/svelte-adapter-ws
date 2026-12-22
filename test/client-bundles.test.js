// The browser client ships inside every application bundle that imports it,
// so what a bundler keeps from it is part of its contract. These tests bundle
// the package the way an application's production build does - minified ESM
// for the browser, tree-shaken, `svelte` left to the application - and check
// the compressed size of each entry alongside two properties:
//
//   1. that an entry which never opens a connection carries none of it, one
//      which never touches a topic carries none of the topic plane, and no
//      bundle carries the server's observability manifest;
//   2. that every trimmed bundle still works: run as a program, each one
//      opens its connection, speaks the same hello, and delivers what its
//      imports promise - including a sink codec that is the only thing an
//      application imports besides `status`.
//
// The `sideEffects` declaration in package.json is checked here too: every
// module it leaves out must have no top-level code a bundler would keep.

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { brotliCompressSync } from 'node:zlib';
import { parse } from 'acorn';
import { build } from 'esbuild';
import { afterAll, describe, expect, it } from 'vitest';
import { buildBinaryGenerationFrame } from '../src/runtime/wire.js';
import { encodeValue } from '../src/runtime/wire-value.js';

const root = fileURLToPath(new URL('../', import.meta.url));
const pkg = JSON.parse(readFileSync(path.join(root, 'package.json'), 'utf8'));

/**
 * Minify an application entry for the browser with Svelte external.
 * @param {string} contents
 * @param {boolean} [splitting]
 */
async function bundleForBrowser(contents, splitting = false) {
	const result = await build({
		stdin: { contents, resolveDir: root, loader: 'js' },
		bundle: true,
		minify: true,
		format: 'esm',
		platform: 'browser',
		conditions: ['browser'],
		external: ['svelte', 'svelte/*'],
		write: false,
		metafile: true,
		...(splitting ? { splitting, outdir: 'split' } : { outfile: 'entry.js' }),
		absWorkingDir: root,
		logLevel: 'silent'
	});
	const outputs = result.metafile.outputs;
	const entry = Object.keys(outputs).find(file => outputs[file].entryPoint === '<stdin>');
	if (!entry) throw new Error('Missing browser entry');
	// Shared chunks can be reached from both the entry and the lazy renderer.
	// Follow every static import once and compress each download separately.
	const eager = new Set([entry]);
	for (const file of eager) {
		for (const dependency of outputs[file].imports) {
			if (!dependency.external && dependency.kind === 'import-statement') eager.add(dependency.path);
		}
	}
	const files = result.outputFiles.filter(file => eager.has(path.relative(root, file.path).replaceAll('\\', '/')));
	if (files.length !== eager.size) throw new Error('Missing eager browser output');
	/** @type {Record<string, number>} */
	const modules = {};
	const lazy = new Set();
	for (const [chunk, output] of Object.entries(outputs)) {
		for (const [file, { bytesInOutput }] of Object.entries(output.inputs)) {
			if (!bytesInOutput) continue;
			const name = file.replaceAll('\\', '/');
			if (eager.has(chunk)) modules[name] = bytesInOutput;
			else lazy.add(name);
		}
	}
	return {
		text: result.outputFiles[0].text,
		files,
		lazy,
		modules
	};
}

const ENTRIES = {
	status: "import { status } from 'svelte-adapter-ws/client'; globalThis.keep = [status];",
	connect: "import { connect } from 'svelte-adapter-ws/client'; globalThis.keep = [connect];",
	connectCore: "import { connectCore } from 'svelte-adapter-ws/client'; globalThis.keep = [connectCore];",
	on: "import { on } from 'svelte-adapter-ws/client'; globalThis.keep = [on];",
	crud: "import { crud } from 'svelte-adapter-ws/client'; globalThis.keep = [crud];",
	// svelte-realtime's shape: a namespace import whose members are read statically.
	'namespace connect + status': "import * as client from 'svelte-adapter-ws/client'; globalThis.keep = [client.connect, client.status];",
	full: "export * from 'svelte-adapter-ws/client';"
};

// Measured independently with the locked esbuild and Node's default Brotli
// quality. See docs/client.md for the imports and their download costs.
const BROTLI_BYTES = {
	status: 6394,
	connect: 14022,
	connectCore: 8098,
	on: 12369,
	crud: 12980,
	'namespace connect + status': 14202,
	full: 16396,
	'plugins/presence/client': 13339,
	'plugins/replay/client': 13166,
	'plugins/crdt/client': 7329,
	'plugins/crdt/channel': 39050,
	'plugins/cursor/client': 21934,
	'plugins/smooth/client': 31941
};

describe('browser client tree shaking', () => {
	it.each(Object.entries(BROTLI_BYTES))('bounds eager Brotli bytes and excludes server diagnostics for %s', async (name, measured) => {
		const contents = ENTRIES[name] ?? `export * from 'svelte-adapter-ws/${name}';`;
		const cursor = name === 'plugins/cursor/client';
		const { files, modules, lazy } = await bundleForBrowser(contents, cursor);
		const bytes = files.reduce((total, file) => total + brotliCompressSync(file.contents).length, 0);
		const limit = measured + Math.max(256, Math.ceil(measured * 0.02));
		if (process.env.CLIENT_BUNDLE_REPORT === '1') {
			const raw = files.reduce((total, file) => total + file.contents.length, 0);
			console.log(`${name} ${raw} raw / ${bytes} Brotli / ${limit} limit`);
		}
		expect(bytes, `${name} Brotli bytes`).toBeLessThanOrEqual(limit);
		for (const file of [...Object.keys(modules), ...lazy]) {
			expect(file, name).not.toMatch(/runtime\/(observability-manifest|diagnostic-format|transport-metrics)\.js$/);
		}
		if (cursor) {
			expect(Object.keys(modules)).toContain('src/plugins/cursor/codec.js');
			for (const file of ['src/plugins/cursor/canvas-fallback.js', 'src/plugins/cursor/render/webgl2.js',
				'src/plugins/smooth/clock.js', 'src/plugins/smooth/interpolate.js']) {
				expect(Object.keys(modules)).not.toContain(file);
				expect(lazy).toContain(file);
			}
		}
		if (name === 'plugins/smooth/client') expect(Object.keys(modules)).toContain('src/plugins/smooth/cell-decode.js');
	});

	it('keeps the connection out of an entry that never opens one', async () => {
		const bundle = await bundleForBrowser("import { classifyCloseCode, nextReconnectDelay, setTopicManaged } from 'svelte-adapter-ws/client'; globalThis.keep = [classifyCloseCode, nextReconnectDelay, setTopicManaged];");
		expect(bundle.text).not.toContain('WebSocket');
		expect(bundle.text).not.toContain('hello');
	});

	it('carries no topic plane in an entry that never touches a topic', async () => {
		for (const contents of [
			ENTRIES.status,
			"import { ready, failure, denials, overloads, revoked, onRequest, bindIngress } from 'svelte-adapter-ws/client'; globalThis.keep = [ready, failure, denials, overloads, revoked, onRequest, bindIngress];"
		]) {
			const bundle = await bundleForBrowser(contents);
			expect(Object.keys(bundle.modules)).toContain('src/client-connection.js');
			expect(Object.keys(bundle.modules)).not.toContain('src/client-topics.js');
			expect(bundle.text).not.toContain('subscribe-batch');
			// Nor the frame state a plane would start from, nor the source-gap
			// notice check only a receiver runs.
			expect(bundle.text).not.toContain('wire-id');
			expect(bundle.text).not.toContain('__realtime.gap');
			// Nor the `features` record, which only an entry that reads it keeps.
			expect(bundle.text).not.toContain('sourceGap');
			// Nor the `resolveUrl` provider machinery, which only `connect()` wires.
			expect(bundle.text).not.toContain('url-provider');
			expect(bundle.text).not.toContain('resolveUrl');
		}
	});

	it('keeps ingress writers out of common connection and subscription imports', async () => {
		for (const name of ['connect', 'on', 'crud']) {
			const bundle = await bundleForBrowser(ENTRIES[name]);
			expect(Object.keys(bundle.modules), name).not.toContain('src/client-ingress.js');
			expect(bundle.text, name).not.toContain('ingress-bind');
		}
	});

	it('keeps auth, ingress writers and unused clocks out of a status-only bundle', async () => {
		const bundle = await bundleForBrowser(ENTRIES.status);
		expect(Object.keys(bundle.modules)).not.toContain('src/client-ingress.js');
		expect(bundle.text).not.toContain('auth-preflight');
		expect(bundle.text).not.toContain('wallEpoch');
		expect(bundle.text).not.toContain('setImmediate');
	});

	it('keeps the optional shape encoder out of Smooth', async () => {
		const bundle = await bundleForBrowser("export * from 'svelte-adapter-ws/plugins/smooth/client';");
		expect(bundle.text).not.toContain('shapeIntern');
		expect(bundle.text).not.toContain('ShapeTable');
	});

	it('leaves resolveUrl and auth preflight out of entries that never import connect', async () => {
		for (const name of ['status', 'on', 'crud']) {
			const bundle = await bundleForBrowser(ENTRIES[name]);
			expect(bundle.text, name).not.toContain('url-provider');
			expect(bundle.text, name).not.toContain('resolveUrl');
			expect(bundle.text, name).not.toContain('auth-preflight');
		}
	});

	it('links the topic plane through every export that needs it', async () => {
		for (const name of ['connect', 'on', 'crud', 'lookup', 'latest', 'count', 'once', 'onDerived', 'registerWireCodec']) {
			const bundle = await bundleForBrowser(`import { ${name} } from 'svelte-adapter-ws/client'; globalThis.keep = [${name}];`);
			// Only the plane itself sends a subscribe-batch; client-topics.js can
			// be present for makeScan or managedTopics without the plane.
			expect(bundle.text, name).toContain('subscribe-batch');
		}
	});

	it('adds nothing to a bundle that imports the client only for its side effects', async () => {
		const bundle = await bundleForBrowser("import 'svelte-adapter-ws/client';");
		expect(bundle.text.trim()).toBe('');
	});
});

describe('the sideEffects declaration', () => {
	/** @param {string} dir @returns {string[]} */
	function modules(dir) {
		return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
			const file = path.join(dir, entry.name);
			return entry.isDirectory() ? modules(file) : file.endsWith('.js') ? [file] : [];
		});
	}

	/** @param {string} pattern */
	function matcher(pattern) {
		const body = pattern.replace(/^\.\//, '').split('**').map((part) => part.split('*').map((s) => s.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('[^/]*')).join('.*');
		return new RegExp('^' + body + '$');
	}

	const declared = pkg.sideEffects.map(matcher);
	const files = modules(path.join(root, 'src')).map((file) => path.relative(root, file).replaceAll('\\', '/'));
	const undeclared = files.filter((file) => !declared.some((re) => re.test(file)));

	it('declares side effects only for patterns matching existing modules', () => {
		for (const pattern of declared) expect(files.some((file) => pattern.test(file)), pattern.source).toBe(true);
	});

	it('leaves out only modules with no top-level code a bundler keeps', async () => {
		for (const file of undeclared) {
			const absolute = path.join(root, file);
			// Bundle a bare import of the module alone, every import of its own
			// external, and resolve it through a plugin so the package.json
			// declaration under test does not decide the answer.
			const result = await build({
				stdin: { contents: `import ${JSON.stringify(absolute.replaceAll('\\', '/'))};`, resolveDir: root, loader: 'js' },
				bundle: true,
				format: 'esm',
				platform: 'neutral',
				minifySyntax: true,
				write: false,
				logLevel: 'silent',
				plugins: [{
					name: 'isolate',
					setup(b) {
						b.onResolve({ filter: /.*/ }, (args) => args.importer === '<stdin>'
							? { path: absolute, sideEffects: true }
							: { path: args.path, external: true });
					}
				}]
			});
			const { body } = parse(result.outputFiles[0].text, { sourceType: 'module', ecmaVersion: 'latest' });
			const kept = body.filter(node => node.type !== 'ImportDeclaration');
			expect(kept, file).toEqual([]);
		}
	});

	it.each(['crdt', 'cursor', 'presence', 'smooth'])('keeps the %s client codec registration on bare import', async (plugin) => {
		const contents = 'import ' + JSON.stringify(pkg.name + '/plugins/' + plugin + '/client') + ';';
		const bundle = await bundleForBrowser(contents);
		expect(bundle.text).toContain('__' + plugin + ':');
	});
});

describe('trimmed bundles run', () => {
	const dir = mkdtempSync(path.join(tmpdir(), 'client-bundles-'));
	afterAll(() => rmSync(dir, { recursive: true, force: true }));

	// A fake socket and a page: every scenario drives the client exactly as a
	// browser would, through the WebSocket events, and prints what it saw.
	const PRELUDE = `
		const sockets = [];
		globalThis.WebSocket = class FakeSocket {
			static CONNECTING = 0; static OPEN = 1; static CLOSING = 2; static CLOSED = 3;
			constructor(url) { this.url = url; this.readyState = 0; this.sent = []; sockets.push(this); }
			send(data) { this.sent.push(typeof data === 'string' ? data : Array.from(data)); }
			close() { this.readyState = 3; }
		};
		const listeners = { addEventListener() {}, removeEventListener() {} };
		globalThis.window = { ...listeners, location: { protocol: 'http:', host: 'app.test', origin: 'http://app.test' } };
		globalThis.document = { ...listeners, hidden: false };
		const open = (sock) => { sock.readyState = 1; sock.onopen(); sock.onmessage?.({ data: '{"type":"welcome","wireRevision":1,"sessionId":"test"}' }); };
		const frame = (sock, value) => sock.onmessage({ data: JSON.stringify(value) });
		const binary = (sock, bytes) => sock.onmessage({ data: new Uint8Array(bytes).buffer });
		const tick = () => new Promise((resolve) => setTimeout(resolve, 0));
		const hello = (sock) => JSON.parse(sock.sent.find((m) => typeof m === 'string' && m.includes('"hello"'))).caps;
		const report = (value) => { console.log(JSON.stringify(value)); process.exit(0); };
	`;

	/** @param {string} name @param {string} contents */
	async function run(name, contents) {
		const result = await build({
			stdin: { contents: PRELUDE + contents, resolveDir: root, loader: 'js' },
			bundle: true,
			minify: true,
			format: 'esm',
			platform: 'node',
			write: false,
			logLevel: 'silent'
		});
		const file = path.join(dir, name + '.mjs');
		writeFileSync(file, result.outputFiles[0].text);
		const out = execFileSync(process.execPath, [file], { encoding: 'utf8', timeout: 20000 });
		return { report: JSON.parse(out.trim().split('\n').pop()), text: result.outputFiles[0].text };
	}

	const CAPS = ['batch', 'batch.hoist:1', 'lease', 'wire.ingress:1', 'game.fanout:1', 'relay.resync:1', 'liveness:1', 'hello.ok:1', 'wire.id.batch:1', 'wire.noseq:1'];

	it('reports status from a bundle that imports only status, with the full hello', async () => {
		const { report, text } = await run('status', `
			import { status } from 'svelte-adapter-ws/client';
			const seen = [];
			status.subscribe((value) => seen.push(value));
			const sock = sockets[0];
			open(sock);
			// Frames for the topic plane arrive and are dropped without error.
			frame(sock, { topic: 'room', event: 'message', data: 1, seq: 1, epoch: 17 });
			frame(sock, { type: 'batch', events: [{ topic: 'room', event: 'message', data: 2 }] });
			frame(sock, { type: 'lease-ok' });
			frame(sock, { type: 'lease', count: 8, ttlMs: 1000 });
			frame(sock, { type: 'wire-id', topic: 'room', id: 1 });
			binary(sock, [3, 1, 1, 0, 9]);
			sock.readyState = 3;
			sock.onclose({ code: 4401, reason: 'denied' });
			report({ seen, caps: hello(sock), url: sock.url });
		`);
		expect(text).not.toContain('subscribe-batch');
		expect(text).not.toContain('client.message.overloaded');
		expect(text).not.toContain('client.connection.revoked');
		expect(text).not.toContain('client.ingress.available');
		expect(text).not.toContain('permanently closed (code');
		expect(text).not.toContain('svti.me/send-dropped');
		expect(report.caps).toEqual(CAPS);
		expect(report.url).toBe('ws://app.test/ws');
		expect(report.seen).toEqual(['connecting', 'open', 'failed']);
	});

	it.each([true, false])('reports diagnostic events only when an application enables debugging (%s)', async debug => {
		const { report } = await run('debug-client-' + debug, `
			import { connect } from 'svelte-adapter-ws/client';
			const events = [];
			const { log, warn } = console;
			console.log = console.warn = (line, ...args) => {
				if (line.startsWith('[lantean/diagnostic ')) {
					const record = JSON.parse(line.slice(line.indexOf('{')));
					events.push([record.event, record.attributes]);
				} else if (line.startsWith('[ws] permanently closed') || line.startsWith('[ws] send dropped')) {
					events.push([line, ...args]);
				}
			};
			const connection = connect({ debug: ${debug} });
			const socket = sockets[0];
			open(socket);
			frame(socket, { type: 'ingress-ok' });
			frame(socket, { type: 'message-overloaded', scope: 'connection', reason: 'queue_full', retryAfterMs: 200 });
			socket.onclose({ code: 4403, reason: 'removed' });
			connection.send('after close');
			Object.assign(console, { log, warn });
			report(events);
		`);
		expect(report).toEqual(!debug ? [] : [
			['client.ingress.available', null],
			['client.message.overloaded', { scope: 'connection', reason: 'queue_full', retryAfterMs: 200 }],
			['[ws] permanently closed (code 4403)'],
			['client.connection.revoked', { code: 4403, reason: 'removed' }],
			['[ws] send dropped (not connected):', 'after close', 'https://svti.me/send-dropped']
		]);
	});

	it('decodes frames for a sink codec registered next to status, with nothing else imported', async () => {
		const { report } = await run('sink', `
			import { registerWireCodec, status } from 'svelte-adapter-ws/client';
			const applied = [];
			registerWireCodec('__sink:', {
				capability: 'sink.test:1',
				sink: true,
				decode(payload, state, schemaVersion, seq, topic) { applied.push({ topic, seq, schemaVersion, payload: Array.from(payload) }); }
			});
			status.subscribe(() => {});
			const sock = sockets[0];
			open(sock);
			frame(sock, { type: 'wire-id', topic: '__sink:doc', id: 7 });
			binary(sock, [4, 2, 7, 5, 17, 1, 2, 3]);
			report({ applied, caps: hello(sock) });
		`);
		expect(report.caps).toEqual([...CAPS, 'sink.test:1']);
		expect(report.applied).toEqual([{ topic: '__sink:doc', seq: 5, schemaVersion: 2, payload: [1, 2, 3] }]);
	});

	it('subscribes and delivers from a bundle that imports only on', async () => {
		const { report } = await run('on', `
			import { on } from 'svelte-adapter-ws/client';
			const events = [];
			const room = on('room');
			const sock = sockets[0];
			open(sock);
			room.subscribe((value) => { if (value) events.push([value.event, value.data, value.seq ?? null, value.epoch]); });
			await tick();
			frame(sock, { topic: 'room', event: 'message', data: 'a', seq: 1, epoch: 17 });
			frame(sock, { type: 'batch', events: [{ topic: 'room', event: 'message', data: 'b', seq: 2, epoch: 17 }] });
			// The binary game lane: a value-codec [event, data] payload on an announced id.
			frame(sock, { type: 'wire-id', topic: 'room', id: 4 });
			binary(sock, ${JSON.stringify(Array.from(buildBinaryGenerationFrame(1, 4, 3, 17, encodeValue(['message', 'c']))))});
			report({ events, subscribe: sock.sent.filter((m) => typeof m === 'string' && m.includes('"subscribe"')).map((m) => JSON.parse(m)) });
		`);
		expect(report.subscribe).toEqual([{ type: 'subscribe', topic: 'room', ref: 1 }]);
		expect(report.events).toEqual([['message', 'a', 1, 17], ['message', 'b', 2, 17], ['message', 'c', 3, 17]]);
	});

	it('gives connect() the whole connection surface through a namespace import', async () => {
		const { report } = await run('namespace', `
			import * as client from 'svelte-adapter-ws/client';
			const connection = client.connect({ url: 'ws://app.test/live' });
			const surface = ['on', 'subscribe', 'unsubscribe', 'events', 'send', 'sendQueued', 'sendSerialized', 'onRequest', 'close', '_onLeaseDegraded', '_onEvent', '_release']
				.filter((key) => connection[key] === undefined);
			const statuses = [];
			client.status.subscribe((value) => statuses.push(value));
			const sock = sockets[0];
			open(sock);
			const seen = [];
			connection.on('feed').subscribe((value) => { if (value) seen.push(value.data); });
			await tick();
			frame(sock, { topic: 'feed', event: 'item', data: 42 });
			report({ missing: surface, statuses, seen, caps: hello(sock) });
		`);
		expect(report.missing).toEqual([]);
		expect(report.statuses).toEqual(['connecting', 'open']);
		expect(report.seen).toEqual([42]);
		expect(report.caps).toEqual(CAPS);
	});
});
