// The size of a request head the built server takes. Node fixes its limit when
// the process starts, so each case is a process of its own.

import { spawn } from 'node:child_process';
import { once } from 'node:events';
import net from 'node:net';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { variantOut } from './fixture/variants.js';
import { buildFixtureOnce } from './helpers/fixture-build.js';
import { freePort } from './helpers/free-port.js';

const entry = fileURLToPath(new URL(`fixture/${variantOut('default')}/index.js`, import.meta.url));
const UPGRADE = 'Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n';

describe('size of a request head', () => {
	/** @type {import('node:child_process').ChildProcess | undefined} */
	let child;
	beforeAll(() => { expect(buildFixtureOnce('default')).toBe(true); }, 400000);
	afterEach(() => { child?.kill('SIGKILL'); });

	/** @param {Record<string, string>} settings */
	async function start(settings) {
		const port = await freePort();
		child = spawn(process.execPath, [entry], { env: { ...process.env, HOST: '127.0.0.1', PORT: String(port), ...settings }, stdio: 'ignore' });
		const ready = () => fetch(`http://127.0.0.1:${port}/readyz`).then((answer) => answer.ok, () => false);
		await expect.poll(ready, { timeout: 30000 }).toBe(true);
		return port;
	}

	/**
	 * The status of an answer to a head of exactly `size` bytes, sent in parts
	 * of `part` bytes.
	 */
	async function status(port, size, { target = '/', headers = 'Connection: close\r\n', part = size } = {}) {
		const begin = `GET ${target} HTTP/1.1\r\nHost: 127.0.0.1\r\n${headers}Cookie: session=`;
		const head = begin + 'x'.repeat(size - begin.length - 4) + '\r\n\r\n';
		const socket = net.connect(port, '127.0.0.1');
		socket.setNoDelay(true);
		socket.setTimeout(5000, () => socket.destroy(new Error('no answer')));
		socket.on('error', () => {});
		const answer = new Promise((resolve, reject) => {
			socket.once('data', (chunk) => resolve(Number(String(chunk).slice(9, 12))));
			socket.once('close', () => reject(new Error('closed without an answer')));
		});
		answer.catch(() => {});
		for (let at = 0; at < head.length && !socket.destroyed; at += part) {
			socket.write(head.slice(at, at + part));
			if (part < size) await new Promise((resolve) => setTimeout(resolve, 5));
		}
		return answer.finally(() => socket.destroy());
	}

	it.each([
		['nothing set', {}, 16384],
		['two workers', { CLUSTER_WORKERS: '2' }, 16384],
		['a limit of the operator', { NODE_OPTIONS: '--max-http-header-size=32768' }, 32768],
		['the variable of uWebSockets.js', { UWS_HTTP_MAX_HEADERS_SIZE: '32768' }, 32768],
		['the variable in two workers, over the flag', { CLUSTER_WORKERS: '2', UWS_HTTP_MAX_HEADERS_SIZE: '20000', NODE_OPTIONS: '--max-http-header-size=32768' }, 20000],
		['two workers and a limit of the operator', { CLUSTER_WORKERS: '2', NODE_OPTIONS: '--max-http-header-size=32768' }, 32768]
	])('with %s', async (_name, settings, limit) => {
		const port = await start(settings);
		expect([await status(port, 4200), await status(port, limit), await status(port, limit + 1)]).toEqual([200, 200, 431]);
		const upgrade = { target: '/ws', headers: UPGRADE };
		expect([await status(port, 4200, upgrade), await status(port, limit, upgrade), await status(port, limit + 1, upgrade)]).toEqual([101, 101, 431]);
	}, 60000);

	it('stops the start for a variable that is no size', async () => {
		child = spawn(process.execPath, [entry], { env: { ...process.env, HOST: '127.0.0.1', PORT: '0', UWS_HTTP_MAX_HEADERS_SIZE: '16k' }, stdio: ['ignore', 'ignore', 'pipe'] });
		let output = '';
		child.stderr.on('data', (chunk) => { output += chunk; });
		const [code] = await once(child, 'exit');
		expect(code).not.toBe(0);
		expect(output).toContain('UWS_HTTP_MAX_HEADERS_SIZE must be a positive whole number of bytes');
	}, 60000);

	it('of a head that arrives in parts', async () => {
		const port = await start({});
		expect([await status(port, 16384, { part: 1000 }), await status(port, 17000, { part: 1000 })]).toEqual([200, 431]);
		expect(await status(port, 16384, { target: '/ws', headers: UPGRADE, part: 1000 })).toBe(101);
		// Cut inside the empty line that ends it.
		for (const part of [4997, 4998, 4999]) expect(await status(port, 5000, { part }), part + ' of 5000 bytes').toBe(200);
	}, 60000);
});
