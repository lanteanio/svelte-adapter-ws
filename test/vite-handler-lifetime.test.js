import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer } from 'vite';
import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import adapter from '../src/index.js';
import uws from '../src/vite.js';

let root;
let server;
let url;

afterEach(async () => {
	await server?.close();
	server = undefined;
	if (root) rmSync(root, { recursive: true, force: true });
});

function write(name, status) {
	writeFileSync(join(root, 'src', name), `
		import { appendFileSync } from 'node:fs';
		const record = phase => appendFileSync(${JSON.stringify(join(root, 'node_modules', 'events'))}, phase + ' ${status}\\n');
		export function init() { record('init'); }
		let release;
		export function shutdown() { record('shutdown'); release?.({}); }
		export function upgrade({ headers }) {
			if (headers['x-probe'] === 'pending') {
				record('pending');
				return new Promise(resolve => { release = resolve; });
			}
			if (headers['x-probe']) return new Response(null, { status: ${status} });
			return {};
		}
	`);
}

const events = () => readFileSync(join(root, 'node_modules', 'events'), 'utf8').trim().split('\n');

async function start(runner, configured = false, watch) {
	root = mkdtempSync(join(tmpdir(), 'ws-watch-'));
	mkdirSync(join(root, 'src'));
	mkdirSync(join(root, 'node_modules'));
	if (configured) write('hooks.ws.js', 409);
	// The flat adapter option selects Vite's runnable SSR environment. Both
	// paths use the real loader, filesystem watcher and WebSocket endpoint.
	server = await createServer({
		configFile: false,
		root,
		appType: 'custom',
		server: { hmr: !configured, watch },
		logLevel: 'silent',
		optimizeDeps: { noDiscovery: true, include: [] },
		plugins: [
			runner && { name: 'flat-options', api: { options: { adapter: adapter() } } },
			uws({ allowedOrigins: '*', authorizeWireSubscribe: false, ...(configured && { handler: './src/hooks.ws.js' }) })
		]
	});
	server.httpServer.listen(0, '127.0.0.1');
	await once(server.httpServer, 'listening');
	url = 'ws://127.0.0.1:' + server.httpServer.address().port + '/ws';
}

function probe(value = '1') {
	return new Promise((resolve, reject) => {
		const client = new WebSocket(url, { headers: { 'x-probe': value } });
		client.once('error', reject);
		client.once('open', () => { client.close(); resolve(101); });
		client.once('unexpected-response', (_, response) => {
			response.resume();
			resolve(response.statusCode);
		});
	});
}

const expectStatus = status => expect.poll(() => probe(), { timeout: 5000 }).toBe(status);

describe.each([false, true])('Vite handler discovery with SSR runner %s', runner => {
	it('keeps module evaluation, init, connection and shutdown on the same owner across shared exports', async () => {
		await start(runner);
		const original = globalThis.__uws_dev_platform;
		const record = [];
		const shared = Symbol.for('ws.test.shared');
		Object.defineProperty(original, shared, { value: record });
		Object.defineProperty(original, 'unread', { get() { throw Error('getter ran during reload'); } });
		writeFileSync(join(root, 'src/shared.js'), `
			const context = globalThis[Symbol.for('svelte-adapter-uws.dev-lifecycle-context')];
			function record(platform, phase) {
				const owner = context?.ownerOf(platform);
				platform[Symbol.for('ws.test.shared')].push({
					phase, owner, current: context?.currentOwner(platform), scoped: context?.scopedOwner(),
					platform, marker: platform.marker, connections: platform.connections,
					publish: platform.publish
				});
			}
			export async function init({ platform }) {
				await Promise.resolve();
				record(platform, 'init');
				platform.marker = 'ready';
				platform.publish = () => 'wrapped';
			}
			export async function shutdown({ platform }) {
				await Promise.resolve();
				record(platform, 'shutdown');
				platform.marker = 'retired';
			}
			export function open(ws, { platform }) { record(platform, 'open'); }
		`);
		const edit = id => writeFileSync(join(root, 'src/hooks.ws.js'), `
			export { init, shutdown, open } from './shared.js';
			const context = globalThis[Symbol.for('svelte-adapter-uws.dev-lifecycle-context')];
			globalThis.__uws_dev_platform[Symbol.for('ws.test.shared')].push({
				phase: 'edit ${id}', scoped: context?.scopedOwner()
			});
		`);
		edit(1);
		const calls = phase => record.filter(call => call.phase === phase);
		await expect.poll(() => calls('init').length, { timeout: 5000 }).toBe(1);
		const first = globalThis.__uws_dev_platform;
		const firstMetrics = first.metrics;
		const peer = new WebSocket(url);
		try {
			await once(peer, 'open');
			const closed = once(peer, 'close');
			edit(2);
			await expect.poll(() => calls('init').length, { timeout: 5000 }).toBe(2);
			expect((await closed)[0]).toBe(1012);
		} finally { peer.terminate(); }
		const second = globalThis.__uws_dev_platform;
		expect(second).not.toBe(first);
		expect(first.marker).toBe('retired');
		expect(second.marker).toBe('ready');
		expect(second.processId).toBe(first.processId);
		expect(second.metrics).not.toBe(firstMetrics);
		expect(calls('init')[1].publish).not.toBe(first.publish);
		expect(calls('init')[1].connections).toBe(0);
		expect(calls('shutdown')[0].connections).toBe(0);
		expect(second[shared]).toBe(record);
		expect(Object.getOwnPropertyDescriptor(second, 'unread').get).toBe(Object.getOwnPropertyDescriptor(first, 'unread').get);
		expect(calls('init').map(call => call.marker)).toEqual([undefined, undefined]);
		expect(calls('init')[0].platform).toBe(first);
		expect(calls('init')[1].platform).toBe(second);
		expect(calls('shutdown')[0].platform).toBe(first);
		expect(calls('open')[0].owner).toBe(calls('init')[0].owner);
		for (const call of [...calls('init'), ...calls('shutdown')]) {
			expect(call.scoped).toBeDefined();
			expect(call.owner).toBe(call.scoped);
			expect(call.current).toBe(call.scoped);
		}
		const [a, b] = calls('init');
		expect(a.owner).toBe(calls('edit 1')[0].scoped);
		expect(b.owner).toBe(calls('edit 2')[0].scoped);
		expect(b.owner.id).toBeGreaterThan(a.owner.id);
		expect(() => first.authorizeWireSubscribe()).toThrow(/retired/);
		expect(() => first.authorizeDelivery(() => true)).toThrow(/retired/);
		expect(() => first.setMetrics({})).toThrow(/retired/);
		await server.close();
		server = undefined;
		await expect.poll(() => calls('shutdown').length, { timeout: 5000 }).toBe(2);
		expect(calls('shutdown')[1].owner).toBe(b.owner);
		expect(calls('shutdown')[1].platform).toBe(second);
	}, 20000);

	it('cleans up a rejected init before an edit can reuse its platform', async () => {
		await start(runner);
		const log = [];
		globalThis.__uws_dev_platform.attempts = log;
		writeFileSync(join(root, 'src/hooks.ws.js'), `
			export async function init({ platform }) {
				platform.attempts.push(platform);
				platform.stale = true;
				throw Error('invalid initialization');
			}
			export function shutdown({ platform }) { platform.attempts.push(platform); }
		`);
		await expectStatus(500);
		expect(log).toHaveLength(2);
		expect(log[0]).toBe(log[1]);
		write('hooks.ws.js', 409);
		await expectStatus(409);
		expect(globalThis.__uws_dev_platform).not.toBe(log[0]);
		expect(globalThis.__uws_dev_platform.stale).toBeUndefined();
		expect(log).toHaveLength(2);
	}, 20000);

	it('activates a new file, retires its connections and imports new code at the same path', async () => {
		await start(runner);
		expect(await probe()).toBe(101);
		write('hooks.ws.js', 409);
		await expectStatus(409);
		const peer = new WebSocket(url);
		await once(peer, 'open');
		const closed = once(peer, 'close');
		try {
			unlinkSync(join(root, 'src/hooks.ws.js'));
			await expectStatus(101);
			expect((await closed)[0]).toBe(1012);
			write('hooks.ws.js', 410);
			await expectStatus(410);
			expect(events()).toEqual(['init 409', 'shutdown 409', 'init 410']);
		} finally {
			peer.terminate();
		}
	}, 20000);

	it('uses build precedence when a candidate appears or is removed', async () => {
		await start(runner);
		write('hooks.ws.mjs', 409);
		await expectStatus(409);
		write('hooks.ws.ts', 410);
		await expectStatus(410);
		write('hooks.ws.js', 411);
		await expectStatus(411);
		unlinkSync(join(root, 'src/hooks.ws.js'));
		await expectStatus(410);
		unlinkSync(join(root, 'src/hooks.ws.ts'));
		await expectStatus(409);
	}, 30000);

	it('rejects a pending upgrade when a replacement retires its handler', async () => {
		await start(runner, false, { atomic: 1000 });
		write('hooks.ws.js', 409);
		await expectStatus(409);
		const upgrading = probe('pending');
		await expect.poll(events, { timeout: 5000 }).toContain('pending 409');
		// The fallback can arrive before Vite reports the original unlink.
		unlinkSync(join(root, 'src/hooks.ws.js'));
		write('hooks.ws.ts', 410);
		await expectStatus(410);
		expect(await upgrading).toBe(503);
		write('hooks.ws.js', 411);
		await expectStatus(411);
	}, 20000);

	it('fails closed until an explicitly named file is restored, even with a fallback', async () => {
		await start(runner, true);
		await expectStatus(409);
		write('hooks.ws.ts', 411);
		unlinkSync(join(root, 'src/hooks.ws.js'));
		await expectStatus(500);
		const auth = await fetch(url.replace('ws:', 'http:').replace('/ws', '/__ws/auth'), { method: 'POST' });
		expect(auth.status).toBe(500);
		await auth.text();
		expect(events()).toEqual(['init 409', 'shutdown 409']);
		write('hooks.ws.js', 410);
		await expectStatus(410);
		expect(events()).toEqual(['init 409', 'shutdown 409', 'init 410']);

		// An editor's atomic save can collapse unlink/add into one change.
		unlinkSync(join(root, 'src/hooks.ws.js'));
		write('hooks.ws.js', 412);
		await expectStatus(412);
	}, 25000);
});
