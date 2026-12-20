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

function upgrade({ requestId, headers }) {
	return { id: requestId, freeze: headers['x-freeze'], __adapter_uws_connection_permit__: 'app' };
}

function attribution(data) {
	if (data.freeze) Object.freeze(data);
	if (data.freeze === 'refuse') throw new Error('refused');
	return null;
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

async function start(surface, handler, source, traced = false, upgradeAdmission = { maxConnections: 3 }) {
	if (surface === 'createTestServer') {
		const { createTestServer } = await import('../../src/testing.js');
		return createTestServer({ upgradeAdmission, handler });
	}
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
			files: traced ? {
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

// Run setup failures in this isolated child. The fixture injects each throw
// at the real allocation while an unrelated connection holds a permit.
async function checkSetupRecovery(surface) {
	const fixture = new URL('../fixture/src/hooks.ws.setup-failure.js', import.meta.url);
	const server = await start(surface, await import(fixture.href), readFileSync(fixture, 'utf8'));
	const peers = [];
	async function healthy() {
		const peer = new WebSocket(server.wsUrl);
		peers.push(peer);
		const frames = [];
		peer.on('message', data => frames.push(JSON.parse(data)));
		await once(peer, 'open');
		while (frames.length < 2) await once(peer, 'message', { signal: AbortSignal.timeout(5000) });
		assert.equal(frames[0].type, 'welcome');
		assert.deepEqual(frames[1].data, { opens: peers.length, closes: 0, connections: peers.length });
	}
	try {
		await healthy();
		for (const failure of ['fixed-id', 'early', 'platform', 'registration']) {
			if (failure === 'fixed-id') Object.defineProperty(server.platform, 'requestId', { value: 'fixed', configurable: true });
			const bad = new WebSocket(server.wsUrl, { headers: { 'x-setup-failure': failure } });
			try {
				const [, [code, reason]] = await Promise.all([
					once(bad, 'open'), once(bad, 'close', { signal: AbortSignal.timeout(5000) })
				]);
				assert.equal(code, 1011, failure);
				assert.equal(String(reason), 'Connection setup failed');
				assert.equal(server.platform.connections, 1, failure);
				assert.equal(peers[0].readyState, WebSocket.OPEN);
			} finally {
				if (failure === 'fixed-id') delete server.platform.requestId;
				bad.terminate();
			}
		}
		await healthy();
		await healthy();
		if (surface !== 'vite') {
			const overflow = new WebSocket(server.wsUrl);
			try {
				await assert.rejects(once(overflow, 'open'), /503/);
			} finally {
				overflow.terminate();
			}
		}
	} finally {
		for (const peer of peers) peer.terminate();
		await server.close();
	}
}

const surface = process.argv[2];
await checkSetupRecovery(surface);
let checked = 0;
for (const mode of [null, 'sync', 'async']) {
	const records = [];
	const closed = Promise.withResolvers();
	globalThis.recordOpen = (socket, platform) => {
		const data = socket.getUserData();
		records.push({ socket, data, platform, fast: fast(data) });
	};
	globalThis.recordClose = closed.resolve;
	const handler = { open, close, attribution, message() {} };
	if (mode) handler.upgrade = mode === 'async' ? async ctx => upgrade(ctx) : upgrade;
	const source = 'export ' + authenticate + '\nexport ' + attribution + '\nexport ' + open + '\nexport ' + close + '\nexport function message() {}\n'
		+ (mode ? 'export ' + (mode === 'async' ? 'async ' : '') + upgrade : '');
	// Exercise worker-only, address-only and combined limits. Frozen refusals
	// and normal closes must restore every reservation before the next dial.
	const limits = mode === 'sync' ? { maxConnectionsPerIp: 3 }
		: mode === 'async' ? { maxConnections: 3, maxConnectionsPerIp: 3 } : undefined;
	const server = await start(surface, handler, source, mode === 'async', limits);
	const clients = [];
	try {
		const ssr = surface === 'production' ? await request(server, '/probe', 'render') : null;
		const auth = surface !== 'createTestServer' ? await request(server, '/__ws/auth', 'auth') : null;
		if (mode) {
			// A resolver can freeze its input before refusing or returning.
			// Rollback must not need a writable property on the frozen object.
			for (const [freeze, expected] of [['refuse', 1008], ['return', 1011]]) {
				const bad = new WebSocket(server.wsUrl, { headers: { 'x-freeze': freeze } });
				const [code] = await once(bad, 'close', { signal: AbortSignal.timeout(5000) });
				assert.equal(code, expected, freeze);
				assert.equal(server.platform.connections, 0);
			}
		}
		for (let i = 0; i < 4; i++) {
			if (i === 3 && surface !== 'vite') {
				const refused = new WebSocket(server.wsUrl);
				await assert.rejects(once(refused, 'open'), mode === 'sync' ? /429/ : /503/);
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
			assert.equal(data[Symbol.for('adapter-uws.ws.connection-permit')], undefined);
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
