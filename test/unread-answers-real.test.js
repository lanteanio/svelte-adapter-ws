// A client that writes requests and reads no answer, on the built runtime. What
// the socket does not take must not pile up: node stops reading the connection
// until the answers ahead are out, so further requests wait at the client. The
// connection itself ends after a minute, see slow-client-real.test.js.

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { once } from 'node:events';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { hasUWS, startRealRuntime } from './helpers/real-runtime.js';

const describeUWS = hasUWS ? describe : describe.skip;

/** Requests that go out at once. From 64 in one turn on, the server can take the client for a flood. */
const AHEAD = 20;

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

describeUWS('requests of a client that reads no answer', () => {
	let server;
	let dir;
	let handled = 0;
	/** @type {import('node:net').Socket | undefined} */
	let connection;
	const count = () => { handled++; };
	const note = (socket) => { connection = socket; };
	let node;
	beforeAll(async () => {
		server = await startRealRuntime({ variant: 'default' });
		dir = fs.mkdtempSync(path.join(os.tmpdir(), 'uws-unread-'));
		fs.writeFileSync(path.join(dir, 'small.bin'), Buffer.alloc(300, 115));
		fs.writeFileSync(path.join(dir, 'chunk.bin'), Buffer.alloc(39000, 115));
		const { cacheDir } = await import('./fixture/build/handler/static-assets.js');
		cacheDir(dir, '/unread', false);
		({ server: node } = await import('./fixture/build/handler.js'));
		node.on('request', count).on('connection', note);
		await (await fetch(server.httpUrl + '/')).arrayBuffer();
	}, 400000);
	afterAll(async () => {
		node?.off('request', count).off('connection', note);
		await server?.stop();
		if (dir) fs.rmSync(dir, { recursive: true, force: true });
	});

	it.skipIf(process.platform !== 'linux').each([
		['a file of 300 bytes', '/unread/small.bin', 100000],
		['a file of 39 KB', '/unread/chunk.bin', 4000],
		['a page', '/', 100000]
	])('are not handled ahead of what the socket takes: %s', async (_name, target, requests) => {
		handled = 0;
		const socket = net.connect({ port: server.port, host: '127.0.0.1' }).pause();
		await once(socket, 'connect');
		const request = `GET ${target} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n`;
		// Send more once all of it is handled, until the server has not read for a second.
		for (let sent = 0, since = performance.now(); sent < requests && (performance.now() - since < 1000 || !connection.isPaused());) {
			if (handled === sent) {
				socket.write(request.repeat(AHEAD));
				sent += AHEAD;
				since = performance.now();
			}
			await new Promise((resolve) => setImmediate(resolve));
		}
		const before = handled;
		socket.write(request.repeat(5000));
		await delay(500);
		expect(connection.destroyed).toBe(false);
		expect(handled).toBe(before);
		expect(handled).toBeLessThan(requests);
		expect(connection.writableLength).toBeLessThan(1024 * 1024);
		expect(connection.isPaused()).toBe(true);
		const after = await fetch(server.httpUrl + target);
		expect(after.status).toBe(200);
		await after.arrayBuffer();
		socket.destroy();
	}, 60000);
});
