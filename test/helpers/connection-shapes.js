import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket from 'ws';
import { buildRuntime, bootRuntime } from './build-runtime.js';

// The V8 intrinsics only parse in the child process.
const fast = new Function('value', 'return %HasFastProperties(value)');
const sameMap = new Function('a', 'b', 'return %HaveSameMap(a, b)');

const traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';

function upgrade({ requestId }) {
	return { id: requestId, __adapter_uws_connection_permit__: 'app' };
}

function authenticate({ platform }) {
	globalThis.authPlatform = platform;
	return new Response(platform.requestId);
}

function open(ws, { platform }) {
	globalThis.recordOpen(ws, platform);
}

function close() {
	globalThis.recordClose();
}

async function start(surface, mode) {
	const upgradeAdmission = { maxConnections: 3 };
	const handler = { open, close, message() {} };
	if (mode) handler.upgrade = mode === 'async' ? async ctx => upgrade(ctx) : upgrade;
	if (surface === 'createTestServer') {
		const { createTestServer } = await import('../../src/testing.js');
		return createTestServer({ upgradeAdmission, handler });
	}
	const source = 'export ' + authenticate + '\nexport ' + open + '\nexport ' + close + '\nexport function message() {}\n'
		+ (mode ? 'export ' + (mode === 'async' ? 'async ' : '') + upgrade : '');
	if (surface === 'production') {
		const options = { allowedOrigins: '*', upgradeRateLimit: 0, upgradeAdmission };
		const payload = buildRuntime({
			native: true,
			replace: { WARMUP_PATHS: '[]', WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify(options) },
			serverSource: `export class Server {
				async init() {}
				async respond(request, { platform }) {
					globalThis.ssrPlatform = platform;
					return new Response(platform.requestId);
				}
			}`,
			wsHandlerSource: source,
			files: mode === 'async' ? {
				'tracing-provider.js': readFileSync(new URL('../fixture/src/tracing.hookcrash.js', import.meta.url))
			} : {}
		});
		const runtime = await bootRuntime(payload);
		return {
			platform: runtime.handler.platform,
			wsUrl: 'ws://127.0.0.1:' + runtime.port + '/ws',
			async close() { await runtime.close(); payload.cleanup(); }
		};
	}
	const { createServer } = await import('vite');
	const { default: uws } = await import('../../src/vite.js');
	const root = mkdtempSync(join(tmpdir(), 'ws-upgrade-'));
	writeFileSync(join(root, 'hooks.ws.js'), source);
	const server = await createServer({
		root, configFile: false, appType: 'custom',
		optimizeDeps: { noDiscovery: true },
		server: { hmr: false, watch: null, ws: false },
		plugins: [uws({ handler: './hooks.ws.js', devSkipOriginCheck: true })]
	});
	server.httpServer.listen(0, '127.0.0.1');
	await once(server.httpServer, 'listening');
	return {
		get platform() { return globalThis.__uws_dev_platform; },
		wsUrl: 'ws://127.0.0.1:' + server.httpServer.address().port + '/ws',
		async close() { await server.close(); rmSync(root, { force: true, recursive: true }); }
	};
}

async function request(server, route, id) {
	const auth = route === '/__ws/auth';
	const response = await fetch(new URL(route, server.wsUrl.replace('ws:', 'http:')), {
		method: auth ? 'POST' : 'GET',
		headers: { 'x-requested-with': 'XMLHttpRequest', 'x-request-id': id, connection: 'close' }
	});
	assert.equal(response.status, 200);
	assert.equal(await response.text(), id);
	const platform = auth ? globalThis.authPlatform : globalThis.ssrPlatform;
	assert.equal(Object.getPrototypeOf(platform), server.platform);
	assert.deepEqual(Object.keys(platform), ['requestId']);
	assert.equal(Object.hasOwn(server.platform, 'connectionTraceContext'), false);
	assert.equal(platform.connectionTraceContext, undefined);
	platform.connectionTraceContext = id;
	return platform;
}

const surface = process.argv[2];
let checked = 0;
for (const mode of [null, 'sync', 'async']) {
	const records = [];
	const closed = Promise.withResolvers();
	globalThis.recordOpen = (socket, platform) => {
		const data = socket.getUserData();
		records.push({ socket, data, platform, fast: fast(data) });
	};
	globalThis.recordClose = closed.resolve;
	const server = await start(surface, mode);
	const clients = [];
	try {
		const ssr = surface === 'production' ? await request(server, '/probe', 'render') : null;
		const auth = surface !== 'createTestServer' ? await request(server, '/__ws/auth', 'auth') : null;
		for (let i = 0; i < 4; i++) {
			if (i === 3 && surface !== 'vite') {
				const refused = new WebSocket(server.wsUrl);
				await assert.rejects(once(refused, 'open'), /503/);
				clients[0].close();
				await closed.promise;
			}
			const id = 'probe-' + i;
			const traced = surface === 'production' && mode === 'async';
			const ws = new WebSocket(server.wsUrl, { headers: { 'x-request-id': id, ...(i === 1 && { traceparent }) } });
			clients.push(ws);
			await once(ws, 'message');
			const { socket, data, platform, fast: atOpen } = records[i];
			assert.equal(platform.requestId, id);
			assert.ok(fast(platform), 'fast connection platform');
			assert.equal(Object.getPrototypeOf(platform), server.platform);
			assert.deepEqual(Object.keys(platform), ['requestId']);
			const { value: context, ...flags } = Object.getOwnPropertyDescriptor(platform, 'connectionTraceContext');
			assert.deepEqual(flags, { enumerable: false, configurable: false, writable: false });
			if (traced) assert.equal(context.traceparent.startsWith(traceparent.slice(0, 36)), i === 1);
			else assert.equal(context, null);
			assert.equal(Object.hasOwn(server.platform, 'connectionTraceContext'), false);
			if (surface === 'production') {
				assert.ok(fast(socket), 'fast facade');
				assert.ok(sameMap(socket, records[0].socket), 'one facade shape');
			}
			if (mode) {
				assert.equal(data.id, id);
				assert.equal(data.__adapter_uws_connection_permit__, 'app');
			}
			assert.ok(atOpen, surface + ' slow userData at open (upgrade=' + mode + ')');
			assert.ok(sameMap(data, records[0].data), 'one userData shape for equal application fields');
			assert.ok(sameMap(platform, records[0].platform), 'one platform shape per server');
			assert.ok(!Object.getOwnPropertySymbols(data).some(key => key.description?.includes('.carry.')));
		}
		assert.equal(records.length, 4);
		const connections = surface === 'vite' ? 4 : 3;
		assert.equal(records[0].platform.connections, connections);
		assert.equal(records[0].platform.requestId, 'probe-0');
		// Later sockets leave the trace of an earlier one alone.
		const traces = records.map(({ platform }) => platform.traceContext?.traceparent);
		assert.equal(new Set(traces).size, surface === 'production' && mode === 'async' ? 4 : 1);
		if (ssr) await request(server, '/probe', 'another-render');
		if (auth) await request(server, '/__ws/auth', 'another-auth');
		for (const initial of [ssr, auth]) {
			if (!initial) continue;
			assert.equal(initial.connections, connections);
			assert.equal(initial.requestId, initial === auth ? 'auth' : 'render');
			assert.equal(initial.connectionTraceContext, initial.requestId);
		}
		checked += records.length;
	} finally {
		for (const ws of clients) ws.terminate();
		await server.close();
	}
}

console.log(checked + ' connections checked');
