// A malformed handshake is refused and keeps its connection. An answer to a
// request behind it has the same limits as on a fresh connection.

import { fork } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { freePort } from './helpers/real-runtime.js';
import { buildFixtureOnce } from './helpers/fixture-build.js';

const MB = 1024 * 1024;
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const certificates = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));

describe.runIf(process.platform === 'linux').each([['HTTP', false], ['HTTPS', true]])('behind a refused handshake over %s', (_name, secure) => {
	const children = [];
	let dir;
	beforeAll(() => {
		expect(buildFixtureOnce()).toBe(true);
		dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ws-refused-reader-'));
		fs.writeFileSync(path.join(dir, 'disk'), randomBytes(21 * MB));
	}, 400000);
	afterAll(() => {
		for (const child of children) child.kill('SIGKILL');
		if (dir) fs.rmSync(dir, { recursive: true, force: true });
	});

	/** A server, and a connection to it whose handshakes of version 9 it has refused, that asks for `target`. */
	async function start(target) {
		const port = await freePort();
		const env = { ...process.env, ORIGIN: `http${secure ? 's' : ''}://127.0.0.1:${port}` };
		if (secure) Object.assign(env, { SSL_CERT: path.join(certificates, 'localhost.crt'), SSL_KEY: path.join(certificates, 'localhost.key') });
		const child = fork(fileURLToPath(new URL('./helpers/static-backpressure-child.js', import.meta.url)), [dir, String(port)], {
			stdio: ['ignore', 'ignore', 'inherit', 'ipc'], env
		});
		children.push(child);
		await once(child, 'message');
		const ask = async (op, options) => { const answer = once(child, 'message'); child.send({ id: 1, op, ...options }); return (await answer)[0]; };
		const socket = secure ? tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false }) : net.connect({ port, host: '127.0.0.1' });
		socket.on('error', () => {});
		await once(socket, secure ? 'secureConnect' : 'connect');
		for (let i = 0; i < 2; i++) {
			socket.write('GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 9\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n');
			expect(String((await once(socket, 'data'))[0])).toMatch(/^HTTP\/1\.1 426 /);
		}
		socket.write(`GET ${target} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n`);
		socket.pause();
		await expect.poll(async () => (await ask('inflight')).responses).toBe(1);
		return { child, ask, socket };
	}

	it('a client that reads nothing is closed', async () => {
		const { ask, socket } = await start('/large-static/disk');
		// The server looks at its connections every ten seconds.
		await delay(11000);
		expect((await ask('inflight')).responses).toBe(1);
		await ask('time', { ahead: 70000 });
		await expect.poll(async () => (await ask('inflight')).responses, { timeout: 20000, interval: 500 }).toBe(0);
		socket.destroy();
	}, 60000);

	it('a slow visitor gets the rest of the answer after a stop has begun', async () => {
		const { child, socket } = await start('/big-buffer');
		child.send({ op: 'stop', drain: true });
		await delay(1000);
		let received = 0, head = '';
		socket.on('data', (chunk) => {
			if (!head) { const end = chunk.indexOf('\r\n\r\n'); head = String(chunk.subarray(0, end)); received -= end + 4; }
			received += chunk.length;
			socket.pause();
			setTimeout(() => socket.resume(), 1);
		});
		socket.resume();
		await once(socket, 'close');
		expect(head).toMatch(/^HTTP\/1\.1 200 /);
		expect(received).toBe(32 * MB);
	}, 60000);
});
