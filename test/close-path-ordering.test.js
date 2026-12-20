import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, onTestFinished } from 'vitest';
import WebSocket from 'ws';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

it('removes a closed socket from the live set before releasing its resources', async () => {
	const payload = buildRuntime({
		native: true,
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeAdmission: { maxConnections: 1 } })
		},
		wsHandlerSource: 'export function open(ws) { ws.subscribe("room"); }'
	});
	onTestFinished(() => payload.cleanup());
	const runtime = await bootRuntime(payload);
	onTestFinished(() => runtime.close());
	const load = file => import(pathToFileURL(join(payload.dir, file)).href);
	const { capCounts, wsConnections } = await load('handler/state.js');
	const { observeSubscriptionRemovals } = await load('utils/ws-symbols.js');
	const client = new WebSocket('ws://127.0.0.1:' + runtime.port + '/ws');
	onTestFinished(() => client.terminate());
	await once(client, 'open');
	expect(wsConnections.size).toBe(1);
	const [peer] = wsConnections;
	const capability = 'position:1';
	client.send(JSON.stringify({ type: 'hello', caps: [capability] }));
	await expect.poll(() => capCounts.count(capability)).toBe(1);

	// Observe the actual releases on this one connection. Checking
	// the final size alone cannot distinguish a removal that came too late.
	const releases = [];
	const attached = [];
	runtime.handler.platform.publishWire('room', 'position', 1, {
		capability, schemaVersion: 1, encode: () => Uint8Array.of(1),
		state: {
			onAttach(ws) { attached.push(ws); return {}; },
			onDetach() { releases.push(['wire', wsConnections.has(peer)]); }
		}
	});
	expect(attached).toHaveLength(1);
	expect(attached[0]).toBe(peer);
	expect(releases).toEqual([]);
	const adjust = capCounts.adjust;
	capCounts.adjust = (prev, next) => {
		if (next == null) releases.push(['caps', wsConnections.has(peer)]);
		return adjust(prev, next);
	};
	observeSubscriptionRemovals(peer, topic => {
		if (topic === null) releases.push(['subscriptions', wsConnections.has(peer)]);
	});
	// The runtime maps each accepted socket to its private permit, which is
	// true when only the worker limit is set.
	const remove = WeakMap.prototype.delete;
	onTestFinished(() => { WeakMap.prototype.delete = remove; });
	WeakMap.prototype.delete = function (key) {
		if (key instanceof WebSocket && this.get(key) === true) releases.push(['permit', wsConnections.has(peer)]);
		return remove.call(this, key);
	};
	client.close();
	await once(client, 'close');
	await expect.poll(() => releases.length).toBe(4);
	expect(capCounts.count(capability)).toBe(0);
	expect(releases).toContainEqual(['caps', false]);
	expect(releases).toContainEqual(['subscriptions', false]);
	expect(releases).toContainEqual(['wire', false]);
	expect(releases).toContainEqual(['permit', false]);
	expect(wsConnections.size).toBe(0);
});
