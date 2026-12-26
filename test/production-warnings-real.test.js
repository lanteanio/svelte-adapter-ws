// Advice the built server prints once about an app that works in a first test
// and fails later: a cookie on the handshake, a secret in the user data and a
// batch frame that is too large.

import { afterAll, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import WebSocket from 'ws';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const wsHandlerSource = `
	import { upgradeResponse } from ${JSON.stringify(new URL('../src/upgrade-response.js', import.meta.url).href)};
	const response = (headers) => upgradeResponse({ id: 1 }, headers);
	export function upgrade({ url }) {
		if (url.includes('cookie')) return response({ 'Set-Cookie': 'a=b; Path=/' });
		if (url.includes('header')) return response({ 'x-region': 'eu' });
		if (url.includes('secret')) return { id: 1, sessionToken: 'never-printed' };
		if (url.includes('mail')) return { id: 1, Email: 'never-printed' };
		return { id: 1 };
	}
	export function subscribe() { return true; }
	export function message(ws, { data, platform }) {
		const size = Number(new TextDecoder().decode(data));
		if (size) platform.publishBatched([{ topic: 'room', event: 'a', data: 'x'.repeat(size) }, { topic: 'room', event: 'b', data: 1 }]);
		if (size) platform.send(ws, 'probe', 'done', null);
	}
`;

/** @type {any} */ let payload;
/** @type {any} */ let runtime;
/** @type {any} */ let warn;

beforeAll(async () => {
	warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource
	});
	runtime = await bootRuntime(payload);
}, 60000);
afterAll(async () => {
	await runtime?.close();
	payload?.cleanup();
	warn?.mockRestore();
});
beforeEach(() => { warn.mockClear(); });

const lines = () => warn.mock.calls.map(([line]) => String(line));

async function open(query = '') {
	const ws = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws?${query}`);
	/** @type {any[]} */
	const frames = [];
	ws.on('message', (data) => { frames.push(JSON.parse(data.toString())); });
	await once(ws, 'open');
	return { ws, frames };
}

it('warns once about a cookie on the handshake answer', async () => {
	for (const query of ['', 'header']) (await open(query)).ws.terminate();
	expect(lines()).toEqual([]);
	for (let i = 0; i < 2; i++) (await open('cookie')).ws.terminate();
	expect(lines()).toEqual([expect.stringContaining('Set-Cookie on the 101 upgrade response is rejected by')]);
});

it('warns once per key of the user data that looks like a secret', async () => {
	(await open()).ws.terminate();
	expect(lines()).toEqual([]);
	for (const query of ['secret', 'secret', 'mail']) (await open(query)).ws.terminate();
	expect(lines()).toEqual(['sessionToken', 'Email'].map((key) => expect.stringContaining(
		`userData key "${key}" may contain sensitive data. userData is accessible to all server-side handlers via ws.getUserData().`)));
	expect(lines().join()).not.toContain('never-printed');
});

it.each([true, false])('warns at most once a minute about a batch frame above 256 KB, read as a batch: %s', async (batch) => {
	const { getRuntimeEnv, setRuntimeEnv, resetRuntimeEnv } = await import(pathToFileURL(join(payload.dir, 'runtime.js')).href);
	let ahead = batch ? 0 : 600_000;
	const clock = getRuntimeEnv().clock;
	setRuntimeEnv({ clock: { ...clock, now: () => Date.now() + ahead } });
	const { ws, frames } = await open();
	const publish = async (size) => {
		const seen = frames.filter((frame) => frame.event === 'done').length;
		ws.send(String(size));
		await expect.poll(() => frames.filter((frame) => frame.event === 'done').length).toBe(seen + 1);
	};
	try {
		ws.send(JSON.stringify({ type: 'hello', caps: batch ? ['batch'] : [] }));
		ws.send(JSON.stringify({ type: 'subscribe', topic: 'room', ref: 1 }));
		await expect.poll(() => frames.some((frame) => frame.type === 'subscribed')).toBe(true);
		await publish(200 * 1024);
		expect(lines()).toEqual([]);
		await publish(300 * 1024);
		await publish(300 * 1024);
		const warning = expect.stringMatching(/publishBatched frame is 30\d{4} bytes \(>262144\)/);
		expect(lines()).toEqual(batch ? [warning] : []);
		ahead += 61_000;
		await publish(300 * 1024);
		expect(lines()).toEqual(batch ? [warning, warning] : []);
	} finally {
		ws.terminate();
		resetRuntimeEnv();
	}
});
