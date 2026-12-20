import { expect, it } from 'vitest';
import WebSocket from 'ws';
import { createTestServer } from '../src/testing.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const egress = { windowMs: 60000, topic: { deliveries: 5 } };

function hooks() {
	let sender, reader;
	const lanes = ['single', 'game', 'shared', 'entry', 'state-shared', 'state-entry'];
	const plain = { capability: 'egress-test', schemaVersion: 1, encode: () => null };
	const stateful = { ...plain, state: {} };

	function publish(platform, group, excludeWs) {
		for (const lane of lanes) {
			const topic = group + '.' + lane;
			const wire = lane.startsWith('state-') ? stateful : plain;
			for (let i = 0; i < 10; i++) {
				if (lane === 'single') platform.publishWire(topic, 'tick', i, wire, { excludeWs });
				else if (lane === 'game') platform.publishGame(excludeWs, topic, 'tick', i, i);
				else if (lane.endsWith('shared')) platform.publishWireBatch(topic, 'tick', [{ data: i }], wire, { excludeWs });
				else platform.publishWireBatch(topic, 'tick', [{ data: i, excludeWs }], wire);
			}
		}
	}

	return {
		async open(ws, { platform }) {
			if (!sender) sender = ws;
			else reader = ws;
			for (const lane of lanes) {
				if (ws === sender) await platform.subscribe(ws, 'empty.' + lane);
				await platform.subscribe(ws, 'one.' + lane);
				await platform.subscribe(ws, 'live.' + lane);
			}
			if (reader) publish(platform, 'live', sender);
			ws.send(JSON.stringify({ ready: true }));
		},
		async close(ws, { platform }) {
			if (ws !== sender) return;
			publish(platform, 'empty', ws);
			publish(platform, 'one', ws);
			for (const lane of lanes) {
				const topic = 'empty.' + lane;
				await platform.subscribe(reader, topic);
				for (let i = 0; i < 20; i++) platform.publish(topic, 'tick', i);
			}
			setImmediate(() => reader.send(JSON.stringify({ finished: true })));
		}
	};
}

async function start(production) {
	if (!production) return createTestServer({ handler: hooks(), egress });
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', egress }) },
		wsHandlerSource: `const { open, close } = (${hooks.toString()})(); export { open, close };`,
		native: true
	});
	const runtime = await bootRuntime(payload);
	return {
		wsUrl: 'ws://127.0.0.1:' + runtime.port + '/ws',
		async close() { await runtime.close(); payload.cleanup(); }
	};
}

for (const production of [true, false]) {
	it(`counts only live excluded subscribers on ${production ? 'the built server' : 'createTestServer'}`, async () => {
		const server = await start(production);
		const clients = [];
		const counts = {};
		try {
			const sender = new WebSocket(server.wsUrl);
			clients.push(sender);
			await new Promise((resolve, reject) => {
				sender.on('error', reject);
				sender.on('message', raw => { if (JSON.parse(raw.toString()).ready) resolve(); });
			});
			const reader = new WebSocket(server.wsUrl);
			clients.push(reader);
			await new Promise((resolve, reject) => {
				reader.on('error', reject);
				reader.on('message', raw => {
					const frame = JSON.parse(raw.toString());
					if (frame.ready) sender.close();
					else if (frame.finished) resolve();
					else if (frame.event === 'tick') counts[frame.topic] = (counts[frame.topic] ?? 0) + 1;
				});
			});
			for (const group of ['empty', 'one', 'live']) {
				for (const lane of ['single', 'game', 'shared', 'entry', 'state-shared', 'state-entry']) {
					const topic = group + '.' + lane;
					expect.soft(counts[topic], topic).toBe(5);
				}
			}
		} finally {
			for (const client of clients) client.terminate();
			await server.close();
		}
	});
}
