// The built runtime and createTestServer behind one shape, for suites that put
// the same publish calls to both.

import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { Worker } from 'node:worker_threads';
import { createTestServer } from '../../src/testing.js';
import { buildRuntime, bootRuntime } from './build-runtime.js';
import { connectRealClient } from './real-runtime.js';

/**
 * @param {'production' | 'createTestServer'} surface
 * @param {{ egress?: object }} [options]
 */
export async function startWireSurface(surface, { egress } = {}) {
	let runtime, payload, state, sockets, platform, url;
	if (surface === 'production') {
		payload = buildRuntime({
			replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, egress }) },
			wsHandlerSource: 'export function message() {}',
			native: true
		});
		runtime = await bootRuntime(payload);
		platform = runtime.handler.platform;
		url = 'ws://127.0.0.1:' + runtime.port + '/ws';
		state = await import(pathToFileURL(path.join(payload.dir, 'handler', 'state.js')).href);
		sockets = () => [...state.wsConnections];
	} else {
		runtime = await createTestServer({ egress });
		platform = runtime.platform;
		url = runtime.wsUrl;
		sockets = () => [...runtime.wsConnections];
	}
	const clients = new Set();
	return {
		platform,
		state,
		sockets,
		receiveBatch(frame) {
			if (surface === 'production') runtime.handler.relayPublishBatched(frame.events, frame.compress);
			else platform.__relayReceive(frame);
		},
		async connect(topics, caps = []) {
			const before = new Set(sockets());
			const client = await connectRealClient(url);
			clients.add(client);
			client.binary = [];
			client.ws.on('message', (bytes, binary) => { if (binary) client.binary.push(bytes); });
			if (caps.length) client.send({ type: 'hello', caps });
			topics.forEach((topic, i) => client.send({ type: 'subscribe', topic, ref: i + 1 }));
			if (await client.waitFor((f) => f?.type === 'subscribed' && f.ref === topics.length, 5000) === null) {
				throw new Error('not every subscribe was answered');
			}
			client.socket = sockets().find((socket) => !before.has(socket));
			return client;
		},
		/** Close every client and wait until the server has seen them go. */
		async disconnect() {
			for (const client of clients) client.close();
			clients.clear();
			while (sockets().length > 0) await new Promise((resolve) => setTimeout(resolve, 5));
		},
		async stop() {
			for (const client of clients) client.close();
			await runtime.close();
			payload?.cleanup();
		}
	};
}

/**
 * Run `body` inside a worker thread of a two-worker runtime, where every
 * publish also relays. `body` sees `platform`, `state` and returns a
 * structured-cloneable value.
 *
 * @param {string} body
 */
export async function inRelayingWorker(body) {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: 'export function message() {}',
		native: true
	});
	const href = (file) => JSON.stringify(pathToFileURL(path.join(payload.dir, 'handler', file)).href);
	const frames = [];
	/** @type {Worker | undefined} */
	let worker;
	try {
		const result = await new Promise((resolve, reject) => {
			worker = new Worker(`
				import { parentPort } from 'node:worker_threads';
				import { platform } from ${href('platform.js')};
				import * as state from ${href('state.js')};
				const result = await (async () => { ${body} })();
				await new Promise((resolve) => setTimeout(resolve, 20));
				parentPort.postMessage({ result });
			`, { eval: true, workerData: { totalWorkers: 2, ioWorkers: 2 }, execArgv: ['--input-type=module'] });
			worker.on('message', (message) => {
				if (message && 'result' in message) resolve(message.result); else frames.push(message);
			});
			worker.on('error', reject);
			worker.on('exit', () => reject(new Error('the worker exited without a result')));
		});
		return { result, frames };
	} finally {
		await worker?.terminate();
		payload.cleanup();
	}
}
