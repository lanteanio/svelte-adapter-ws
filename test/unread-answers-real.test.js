// A client that writes requests and reads no answer, on the built runtime. What
// the socket does not take must not pile up: node stops reading the connection
// until the answers ahead are out, so further requests wait at the client. The
// connection itself ends after a minute, see slow-client-real.test.js.

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { hasUWS, startRealRuntime } from './helpers/real-runtime.js';

const describeUWS = hasUWS ? describe : describe.skip;

/** Write `count` requests and read nothing. */
function ask(port, target, count) {
	const request = `GET ${target} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n`;
	const socket = net.connect({ port, host: '127.0.0.1' });
	socket.on('error', () => {});
	socket.on('connect', () => {
		socket.pause();
		let left = count;
		const write = () => {
			while (left > 0 && !socket.destroyed) {
				const n = Math.min(left, 500);
				left -= n;
				if (!socket.write(request.repeat(n))) { socket.once('drain', write); return; }
			}
		};
		write();
	});
	return socket;
}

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
		const socket = ask(server.port, target, requests);
		let before = -1;
		while (handled === 0 || handled !== before) { before = handled; await delay(500); }
		expect(handled).toBeLessThan(requests);
		expect(connection.writableLength).toBeLessThan(1024 * 1024);
		expect(connection.isPaused()).toBe(true);
		const after = await fetch(server.httpUrl + target);
		expect(after.status).toBe(200);
		await after.arrayBuffer();
		socket.destroy();
	}, 60000);
});
