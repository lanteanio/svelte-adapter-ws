import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import path from 'node:path';
import WebSocket from 'ws';
import { expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

it('measures messages that start after a runtime registry attaches', async () => {
	const payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 })
		},
		wsHandlerSource: `
			export const durations = [];
			export const messageCounts = [];
			const registry = {
				counter(name) {
					return { inc(labels) {
						if (name === 'ws_messages_total') messageCounts.push(labels);
					} };
				},
				gauge() { return { set() {} }; },
				histogram(name) {
					return { observe(labels, seconds) {
						if (name === 'ws_message_duration_seconds') durations.push({ labels, seconds });
					} };
				}
			};
			export function message(ws, { msg, platform }) {
				if (msg?.type === 'attach') platform.setMetrics(registry);
				ws.send(msg.type);
			}
		`
	});

	let runtime;
	let ws;
	try {
		runtime = await bootRuntime(payload);
		const { durations, messageCounts } = await import(
			pathToFileURL(path.join(payload.dir, 'server/ws-handler.js')).href
		);
		ws = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
		await once(ws, 'open');

		async function roundTrip(type) {
			const reply = new Promise((resolve) => {
				function onMessage(data) {
					if (data.toString() !== type) return;
					ws.off('message', onMessage);
					resolve();
				}
				ws.on('message', onMessage);
			});
			ws.send(JSON.stringify({ type }));
			await reply;
		}

		await roundTrip('attach');
		expect(durations).toEqual([]);
		expect(messageCounts).toEqual([]);

		await roundTrip('measure');
		const labels = { kind: 'text', outcome: 'ok' };
		expect(messageCounts).toEqual([labels]);
		expect(durations).toHaveLength(1);
		expect(durations[0].labels).toEqual(labels);
		expect(durations[0].seconds).toBeGreaterThanOrEqual(0);
		expect(durations[0].seconds).toBeLessThan(5);
	} finally {
		ws?.terminate();
		try {
			await runtime?.close();
		} finally {
			payload.cleanup();
		}
	}
});
