// How long the built server keeps a connection between two requests. A proxy gives an
// idle connection up after some seconds, and the server must not be faster, also not
// when a request that held the event loop made it late.
import { once } from 'node:events';
import net from 'node:net';
import { Worker } from 'node:worker_threads';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { startRealRuntime } from './helpers/real-runtime.js';

const GET = 'GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n';
let payload, runtime;
beforeAll(async () => {
	payload = buildRuntime({ replace: { ENV_PREFIX: JSON.stringify('IDLE_TEST_') } });
	runtime = await bootRuntime(payload);
}, 60000);
afterAll(async () => { await runtime?.close(); payload?.cleanup(); });

it('closes an idle connection after 10 to 11 seconds', async () => {
	const socket = net.connect(runtime.port, '127.0.0.1');
	socket.write(GET);
	await once(socket, 'data');
	const start = performance.now();
	await once(socket, 'close');
	expect(performance.now() - start).toBeGreaterThan(9900);
	expect(performance.now() - start).toBeLessThan(12500);
}, 20000);

it('answers a request that arrived while the event loop was held', async () => {
	const { server } = runtime.handler;
	const { keepAliveTimeout } = server;
	server.keepAliveTimeout = 300;
	// The client needs an event loop of its own.
	const client = new Worker(`
		const { parentPort, workerData } = require('node:worker_threads');
		const sockets = Array.from({ length: 5 }, () => require('node:net').connect(workerData.port, '127.0.0.1'));
		let ready = 0;
		const got = sockets.map(() => '');
		sockets.forEach((socket, i) => {
			socket.on('error', () => {});
			socket.write(workerData.get);
			socket.on('data', (data) => { if (ready < 5) { if (++ready === 5) parentPort.postMessage('ready'); } else got[i] += data; });
		});
		parentPort.once('message', () => {
			setTimeout(() => { for (const socket of sockets) socket.write(workerData.get); }, 200);
			setTimeout(() => { parentPort.postMessage(got.map((text) => text.slice(9, 12))); }, 4000);
		});
	`, { eval: true, workerData: { port: runtime.port, get: GET } });
	try {
		await once(client, 'message');
		client.postMessage('go');
		await new Promise((resolve) => setTimeout(resolve, 100));
		// The timers are what the event loop comes to first after an immediate.
		await new Promise((resolve) => setImmediate(resolve));
		Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 2500);
		expect((await once(client, 'message'))[0]).toEqual(Array(5).fill('200'));
	} finally {
		server.keepAliveTimeout = keepAliveTimeout;
		await client.terminate();
	}
}, 20000);

it('closes a connection at once when the client asks for it, also behind a plain request to the WebSocket path', async () => {
	const waiting = await startRealRuntime({ variant: 'waitingdefault' });
	try {
		const socket = net.connect(waiting.port, '127.0.0.1');
		let answer = '';
		socket.on('data', (data) => { answer += data; });
		socket.write('GET /ws HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n');
		await once(socket, 'close', { signal: AbortSignal.timeout(3000) });
		expect(answer).toMatch(/^HTTP\/1\.1 426 /);
		expect(answer).toMatch(/\r\nconnection: Upgrade, close\r\n/i);
	} finally { await waiting.stop(); }
}, 400000);
