import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket from 'ws';
import { buildRuntime, bootRuntime } from './build-runtime.js';

// The V8 intrinsics only parse in the child process.
const fast = new Function('value', 'return %HasFastProperties(value)');
const sameMap = new Function('a', 'b', 'return %HaveSameMap(a, b)');

async function upgrade({ requestId }) {
	return { id: requestId, __adapter_uws_connection_permit__: 'app' };
}

function authenticate({ platform }) {
	globalThis.authPlatform = platform;
	return new Response(platform.requestId);
}

function open(ws, { platform }) {
	globalThis.recordOpen(ws.getUserData(), platform);
}

function close() {
	globalThis.recordClose();
}

async function start(surface, withUpgrade) {
	const upgradeAdmission = { maxConnections: 3 };
	const handler = { open, close, message() {}, ...(withUpgrade && { upgrade }) };
	if (surface === 'createTestServer') {
		const { createTestServer } = await import('../../src/testing.js');
		return createTestServer({ upgradeAdmission, handler });
	}
	const source = 'export ' + authenticate + '\nexport ' + open + '\nexport ' + close + '\nexport function message() {}\n'
		+ (withUpgrade ? 'export ' + upgrade : '');
	if (surface === 'production') {
		const options = { allowedOrigins: '*', upgradeRateLimit: 0, upgradeAdmission };
		const payload = buildRuntime({
			native: true,
			replace: { WARMUP_PATHS: '[]', WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify(options) },
			wsHandlerSource: source
		});
		const runtime = await bootRuntime(payload);
		return {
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
		wsUrl: 'ws://127.0.0.1:' + server.httpServer.address().port + '/ws',
		async close() { await server.close(); rmSync(root, { force: true, recursive: true }); }
	};
}

const surface = process.argv[2];
let checked = 0;
for (const withUpgrade of [false, true]) {
	const records = [];
	const closed = Promise.withResolvers();
	globalThis.recordOpen = (data, platform) => {
		records.push({ data, platform, fast: fast(data) });
	};
	globalThis.recordClose = closed.resolve;
	const server = await start(surface, withUpgrade);
	const clients = [];
	try {
		if (withUpgrade && surface !== 'createTestServer') {
			const endpoint = new URL('/__ws/auth', server.wsUrl.replace('ws:', 'http:'));
			const response = await fetch(endpoint, {
				method: 'POST',
				headers: { 'x-requested-with': 'XMLHttpRequest', 'x-request-id': 'auth', connection: 'close' }
			});
			assert.equal(response.status, 200);
			assert.equal(await response.text(), 'auth');
			assert.equal(globalThis.authPlatform.connectionTraceContext, null);
		}
		for (let i = 0; i < 4; i++) {
			if (i === 3 && surface !== 'vite') {
				const refused = new WebSocket(server.wsUrl);
				await assert.rejects(once(refused, 'open'), /503/);
				clients[0].close();
				await closed.promise;
			}
			const id = 'probe-' + i;
			const ws = new WebSocket(server.wsUrl, { headers: { 'x-request-id': id } });
			clients.push(ws);
			await once(ws, 'message');
			const { data, platform, fast: atOpen } = records[i];
			assert.equal(platform.requestId, id);
			assert.ok(fast(platform), 'fast connection platform');
			assert.equal(platform.connectionTraceContext, null);
			assert.equal(Object.hasOwn(platform, 'connectionTraceContext'), false);
			assert.equal(Object.getOwnPropertyDescriptor(Object.getPrototypeOf(platform), 'connectionTraceContext').enumerable, false);
			if (withUpgrade) {
				assert.equal(data.id, id);
				assert.equal(data.__adapter_uws_connection_permit__, 'app');
			}
			assert.ok(atOpen, surface + ' slow userData at open (upgrade=' + withUpgrade + ')');
			assert.ok(sameMap(data, records[0].data), 'one userData shape for equal application fields');
			assert.ok(sameMap(platform, records[0].platform), 'one platform shape per server');
			assert.ok(!Object.getOwnPropertySymbols(data).some(key => key.description?.includes('.carry.')));
		}
		assert.equal(records.length, 4);
		checked += records.length;
	} finally {
		for (const ws of clients) ws.terminate();
		await server.close();
	}
}

console.log(checked + ' connections checked');
