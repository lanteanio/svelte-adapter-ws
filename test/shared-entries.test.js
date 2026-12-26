import { once } from 'node:events';
import { build } from 'esbuild';
import { expect, it } from 'vitest';
import WebSocket from 'ws';
import { connectCore } from 'svelte-adapter-ws/client/core';
import { METRIC_SOURCE_GROUPS, NATIVE_METRIC_PROFILE, createMetricProfile, SIGNALS, SIGNALS_BY_NAME } from 'svelte-adapter-ws/observability';
import { createRevocation } from 'svelte-adapter-ws/plugins/revocation';
import { createTestServer } from 'svelte-adapter-ws/testing';

it('opens one connection when an application loads topic support later', async () => {
	expect(() => connectCore({ resolveUrl: true })).toThrow(TypeError);
	const core = connectCore();
	try {
		const full = await import('svelte-adapter-ws/client');
		expect(full.connectCore).toBe(connectCore);
		expect(full.connect()).toBe(core);
		expect(full.connect().on).toBeTypeOf('function');
	} finally { core.close(); }
});

it.each([
	['client/core', ['client-topics.js', 'client.js']],
	['plugins/cursor/store', ['cursor/client.js', 'cursor-worker.js', 'canvas-fallback.js', 'cursor/render/']]
])('keeps optional browser modules out of %s', async (entry, omitted) => {
	const result = await build({
		stdin: { contents: "export * from 'svelte-adapter-ws/" + entry + "';", resolveDir: process.cwd() },
		bundle: true, write: false, metafile: true, platform: 'browser', format: 'esm', external: ['svelte/*']
	});
	const files = Object.keys(result.metafile.inputs).map(name => name.replaceAll('\\', '/'));
	expect(files.some(name => name.endsWith('/client-connection.js'))).toBe(true);
	for (const file of omitted) expect(files.filter(name => name.includes('/' + file))).toEqual([]);
});

it('selects canonical signals and requires explicit drop measurement coverage', () => {
	expect(NATIVE_METRIC_PROFILE.signals).toEqual(SIGNALS);
	const profile = createMetricProfile({ sources: ['http', 'websocket'] });
	expect(profile.requiredWorkerSignals.map(signal => signal.name)).toEqual([
		'http_requests_total', 'ws_connections', 'ws_messages_total'
	]);
	for (const signal of profile.signals) expect(signal).toBe(SIGNALS_BY_NAME.get(signal.name));
	expect(Object.isFrozen(METRIC_SOURCE_GROUPS.relay)).toBe(true);
	expect(() => createMetricProfile({ sources: ['http', 'http'] })).toThrow(TypeError);
	expect(() => createMetricProfile({ sources: ['unknown'] })).toThrow(TypeError);
	expect(() => createMetricProfile({ sources: ['drops'] })).toThrow(TypeError);
	const direct = createMetricProfile({ sources: ['drops'], droppedFrameCoverage: 'direct-sends' });
	expect(direct.droppedFrameCoverage).toBe('direct-sends');
});

it('revokes an active peer and admits a new session of the same user', async () => {
	const registry = createRevocation({ key: () => 'account' });
	const server = await createTestServer({ handler: registry.hooks });
	const peers = [];
	try {
		for (let i = 0; i < 2; i++) {
			const peer = new WebSocket(server.wsUrl);
			peers.push(peer);
			const closed = once(peer, 'close');
			await once(peer, 'open');
			if (i === 1) {
				await new Promise((resolve) => setTimeout(resolve, 50));
				expect(peer.readyState).toBe(WebSocket.OPEN);
				break;
			}
			expect(registry.revoke('account', { reason: 'policy' })).toBe(1);
			const [code, reason] = await closed;
			expect(code).toBe(4403);
			expect(reason.toString()).toBe('policy');
		}
	} finally {
		for (const peer of peers) peer.terminate();
		await server.close();
	}
});
