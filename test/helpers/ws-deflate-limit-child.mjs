import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { WebSocket } from 'ws';
import { buildRuntime, bootRuntime } from './build-runtime.js';

const otherConsumer = new WebSocket('ws://127.0.0.1:1', {
	perMessageDeflate: { concurrencyLimit: 1000 }
});
otherConsumer.on('error', () => {});
otherConsumer.terminate();

let open = 0;
let peak = 0;
const zlib = createRequire(import.meta.url)('node:zlib');
const createInflateRaw = zlib.createInflateRaw;
const descriptor = Object.getOwnPropertyDescriptor(zlib, 'createInflateRaw');
Object.defineProperty(zlib, 'createInflateRaw', {
	...descriptor,
	value: (...args) => {
		const stream = createInflateRaw(...args);
		open++;
		peak = Math.max(peak, open);
		stream.once('close', () => { open--; });
		return stream;
	}
});
let openDeflaters = 0;
let peakDeflaters = 0;
const createDeflateRaw = zlib.createDeflateRaw;
const deflateDescriptor = Object.getOwnPropertyDescriptor(zlib, 'createDeflateRaw');
Object.defineProperty(zlib, 'createDeflateRaw', {
	...deflateDescriptor,
	value: (...args) => {
		const pooled = new Error().stack.includes('ws-deflate.js');
		const stream = createDeflateRaw(...args);
		if (pooled) {
			openDeflaters++;
			peakDeflaters = Math.max(peakDeflaters, openDeflaters);
			stream.once('close', () => { openDeflaters--; });
		}
		return stream;
	}
});

const payload = buildRuntime({
	replace: {
		WS_ENABLED: 'true',
		WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, compression: true })
	},
	wsHandlerSource: `export function message() {
	globalThis.__inflatedMessages = (globalThis.__inflatedMessages || 0) + 1;
}`
});
let server;
const clients = [];
try {
	server = await bootRuntime(payload);
	for (let i = 0; i < 40; i++) {
		const client = new WebSocket(server.origin.replace('http:', 'ws:') + '/ws', {
			perMessageDeflate: { threshold: 0 }
		});
		clients.push(client);
		await once(client, 'message');
	}
	const large = 'x'.repeat(200000);
	for (let i = 0; i < clients.length; i++) clients[i].send(large + i);
	const deadline = Date.now() + 20000;
	while ((globalThis.__inflatedMessages || 0) !== clients.length) {
		assert.ok(Date.now() < deadline, 'every compressed message is inflated');
		await new Promise(resolve => setTimeout(resolve, 10));
	}
	assert.ok(peak > 1, 'the asynchronous inflater path ran concurrently');
	assert.ok(peak <= 11, `async inflater peak ${peak} exceeds one inline stream and ten pooled streams`);
	const inflaterPeak = peak;

	const { wss } = await import(pathToFileURL(join(payload.dir, 'handler/realtime.js')).href);
	const received = clients.map(client => once(client, 'message'));
	let index = 0;
	for (const peer of wss.clients) peer.send(large + index++, { compress: true });
	await Promise.all(received);
	assert.ok(peakDeflaters > 1, 'the asynchronous deflater path ran concurrently');
	assert.ok(peakDeflaters <= 10, `async deflater peak ${peakDeflaters} exceeds ten pooled streams`);

	// A publish shares its compressed bytes between sockets. Each of these
	// goes to one reader, so forty compressions want to start at once.
	const { platform } = server.handler;
	const { wsConnections } = await import(pathToFileURL(join(payload.dir, 'handler/state.js')).href);
	index = 0;
	for (const socket of wsConnections) socket.subscribe('room-' + index++);
	const published = clients.map(client => once(client, 'message'));
	for (let i = 0; i < clients.length; i++) platform.publish('room-' + i, 'e', large + i, { compress: true });
	await Promise.all(published);
	assert.ok(peakDeflaters <= 10, `published deflater peak ${peakDeflaters} exceeds ten pooled streams`);
	console.log(`DEFLATE_LIMIT_OK inflatePeak=${inflaterPeak} deflatePeak=${peakDeflaters} messages=${clients.length}`);
} finally {
	for (const client of clients) client.terminate();
	await server?.close();
	payload.cleanup();
	Object.defineProperty(zlib, 'createInflateRaw', descriptor);
	Object.defineProperty(zlib, 'createDeflateRaw', deflateDescriptor);
}
