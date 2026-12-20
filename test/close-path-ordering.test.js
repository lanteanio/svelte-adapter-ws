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
	const { WS_CONNECTION_PERMIT, WS_WIRE_STATE, observeSubscriptionRemovals } = await load('utils/ws-symbols.js');
	const client = new WebSocket('ws://127.0.0.1:' + runtime.port + '/ws');
	onTestFinished(() => client.terminate());
	await once(client, 'open');
	expect(wsConnections.size).toBe(1);
	const [peer] = wsConnections;
	const data = peer.getUserData();
	expect(data[WS_CONNECTION_PERMIT]).toBe(true);
	client.send(JSON.stringify({ type: 'hello', caps: ['batch'] }));
	await expect.poll(() => capCounts.count('batch')).toBe(1);

	// Observe the actual releases on this one connection. Checking
	// the final size alone cannot distinguish a removal that came too late.
	const releases = [];
	const adjust = capCounts.adjust;
	capCounts.adjust = (prev, next) => {
		if (next == null) releases.push(['caps', wsConnections.has(peer)]);
		return adjust(prev, next);
	};
	observeSubscriptionRemovals(peer, topic => {
		if (topic === null) releases.push(['subscriptions', wsConnections.has(peer)]);
	});
	for (const key of [WS_WIRE_STATE, WS_CONNECTION_PERMIT]) {
		let value = data[key];
		Object.defineProperty(data, key, {
			configurable: true,
			get() { return value; },
			set(next) {
				if (next == null) releases.push([key, wsConnections.has(peer)]);
				value = next;
			}
		});
	}
	client.close();
	await once(client, 'close');
	await expect.poll(() => releases.length).toBe(4);
	expect(capCounts.count('batch')).toBe(0);
	expect(releases).toContainEqual(['caps', false]);
	expect(releases).toContainEqual(['subscriptions', false]);
	expect(releases).toContainEqual([WS_WIRE_STATE, false]);
	expect(releases).toContainEqual([WS_CONNECTION_PERMIT, false]);
	expect(wsConnections.size).toBe(0);
});
