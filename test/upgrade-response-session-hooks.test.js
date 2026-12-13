import { once } from 'node:events';
import { join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { WebSocket } from 'ws';
import { expect, it, vi } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { upgradeResponse } from '../src/upgrade-response.js';
import { isUpgradeResponse } from '../src/runtime/utils/upgrade-headers.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

vi.mock('ioredis', () => ({ default: class {} }));

// The extensions recognize the upgradeResponse() wrapper by its registry key
// and write the loaded session into its userData.
const root = fileURLToPath(new URL('..', import.meta.url));
const extensions = process.env.UWS_EXTENSIONS_SRC ||
	resolve(process.env.UWS_SRC || join(root, '..', 'svelte-adapter-uws'), '..', 'svelte-adapter-uws-extensions');
const source = (file) => JSON.stringify(pathToFileURL(join(extensions, 'src', file)).href);

const HOOKS = `
import { upgradeResponse } from ${JSON.stringify(new URL('../src/upgrade-response.js', import.meta.url).href)};
import { createDistributedSession } from ${source('redis/session.js')};
import { mockRedisClient } from ${source('testing/mock-redis.js')};
const sessions = createDistributedSession(mockRedisClient(), { identify: () => token });
const token = await sessions.create({ name: 'Ada' });
const hooks = sessions.withHooks({
	upgrade: () => upgradeResponse({ userId: 7 }, { 'x-session-version': '2' })
});
export const upgrade = hooks.upgrade;
export const close = hooks.close;
export function message(ws) {
	ws.send(JSON.stringify({ session: sessions.of(ws), userId: ws.getUserData().userId, nested: 'userData' in ws.getUserData() }));
}
`;

it('brands the wrapper with the registry key shared by the adapter family', () => {
	const wrapped = upgradeResponse({ userId: 7 });
	const key = Symbol.for('svelte-adapter-uws.upgrade-response');
	expect(Object.getOwnPropertyDescriptor(wrapped, key)).toMatchObject({ value: true, enumerable: false });
	expect(isUpgradeResponse(Object.defineProperty({ userData: {} }, key, { value: true }))).toBe(true);
});

it.each(['createTestServer', 'built runtime'])('%s keeps a session attached to an upgradeResponse result', async (surface) => {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource: HOOKS
	});
	/** @type {{ close(): any } | undefined} */
	let server;
	/** @type {WebSocket | undefined} */
	let client;
	try {
		let url;
		if (surface === 'built runtime') {
			const booted = server = await bootRuntime(payload);
			url = booted.origin.replace('http:', 'ws:') + '/ws';
		} else {
			const handler = await import(/* @vite-ignore */ pathToFileURL(join(payload.dir, 'server', 'ws-handler.js')).href);
			const booted = server = await createTestServer({ handler: { ...handler } });
			url = booted.wsUrl;
		}
		client = new WebSocket(url);
		const upgraded = once(client, 'upgrade');
		const welcome = once(client, 'message');
		const [response] = await upgraded;
		expect(response.headers['x-session-version']).toBe('2');
		await welcome;
		const answer = once(client, 'message');
		client.send('who');
		const [frame] = await answer;
		expect(JSON.parse(frame.toString())).toEqual({ session: { name: 'Ada' }, userId: 7, nested: false });
	} finally {
		client?.terminate();
		await server?.close();
		payload.cleanup();
	}
});
