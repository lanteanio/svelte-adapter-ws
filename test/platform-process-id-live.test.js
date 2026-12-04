import { once } from 'node:events';
import { createServer } from 'node:http';
import WebSocket from 'ws';
import { expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { createTestServer } from '../src/testing.js';
import { runSim } from '../src/sim.js';
import realtime from '../src/vite.js';

const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;

it('keeps production process identity stable across connections', async () => {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: 'export function open(ws, { platform }) { ws.send(platform.processId); }'
	});

	let runtime;
	try {
		runtime = await bootRuntime(payload);
		const id = runtime.handler.platform.processId;
		expect(id).toMatch(uuid);
		for (let i = 0; i < 2; i++) {
			const ws = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
			try {
				const message = new Promise((resolve, reject) => {
					ws.on('message', (data) => {
						const frame = data.toString();
						if (frame.match(uuid)) resolve(frame);
					});
					ws.once('error', reject);
					ws.once('close', () => reject(new Error('Closed before reporting processId')));
				});
				expect(await message).toBe(id);
			} finally {
				ws.terminate();
			}
		}
	} finally {
		try {
			await runtime?.close();
		} finally {
			payload.cleanup();
		}
	}
});

it('gives each test server a distinct stable process identity', async () => {
	const first = await createTestServer();
	let second;
	try {
		second = await createTestServer();
		const id = first.platform.processId;
		expect(id).toMatch(uuid);
		expect(first.platform.processId).toBe(id);
		expect(second.platform.processId).toMatch(uuid);
		expect(second.platform.processId).not.toBe(id);
	} finally {
		await Promise.all([first.close(), second?.close()]);
	}
});

it('uses an injected process identity only when it is a string', async () => {
	const injected = await createTestServer({ __processId: 'proc-origin' });
	const invalid = await createTestServer({ __processId: 42 });
	try {
		expect(injected.platform.processId).toBe('proc-origin');
		expect(invalid.platform.processId).toMatch(uuid);
	} finally {
		await Promise.all([injected.close(), invalid.close()]);
	}
});

it('gives the dev handler a stable process identity', async () => {
	const httpServer = createServer();
	httpServer.listen(0, '127.0.0.1');
	await once(httpServer, 'listening');
	let platform;
	const handler = { init(ctx) { platform = ctx.platform; } };
	let ws;
	try {
		await realtime({ allowedOrigins: '*', handler: '/virtual-ws-handler' }).configureServer({
			httpServer,
			middlewares: { stack: [], use() {} },
			config: { root: process.cwd(), logger: { warn() {}, info() {}, error() {} }, server: {} },
			async ssrLoadModule() { return { default: handler, ...handler }; }
		});
		ws = new WebSocket(`ws://127.0.0.1:${httpServer.address().port}/ws`);
		await once(ws, 'open');
		await expect.poll(() => platform).toBeDefined();
		const id = platform.processId;
		expect(id).toMatch(uuid);
		expect(platform.processId).toBe(id);
	} finally {
		ws?.terminate();
		await new Promise((resolve) => httpServer.close(resolve));
	}
});

it('shares a deterministic process identity between simulated workers', async () => {
	async function identities(seed) {
		const ids = [];
		await runSim({
			seed,
			workers: 2,
			clients: 1,
			handler: { open(_ws, { platform }) { ids.push(platform.processId); } }
		});
		return ids;
	}

	const first = await identities('alpha');
	expect(first).toHaveLength(2);
	expect(first[0]).toMatch(uuid);
	expect(first[1]).toBe(first[0]);
	expect(await identities('alpha')).toEqual(first);
	expect((await identities('beta'))[0]).not.toBe(first[0]);
});
