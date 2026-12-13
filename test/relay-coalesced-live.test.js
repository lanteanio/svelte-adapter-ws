import { once } from 'node:events';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { decodeRelayFrame, encodePublishCoalescedFrame } from '../src/runtime/relay-ring.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

it('retains the latest coalesced value separately for each relayed topic', async () => {
	const maxBackpressure = 128 * 1024;
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', maxBackpressure }) }
	});
	let runtime;
	let client;
	let socket;
	try {
		runtime = await bootRuntime(payload);
		const { wss } = await import(pathToFileURL(join(payload.dir, 'handler/realtime.js')).href);
		client = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
		const frames = [];
		client.on('message', (raw, binary) => {
			if (!binary) frames.push(JSON.parse(raw.toString()));
		});
		await once(client, 'open');
		const topics = ['relay.alpha', 'relay.beta'];
		client.send(JSON.stringify({ type: 'subscribe-batch', ref: 1, topics }));
		await expect.poll(() => frames.filter(frame => frame.type === 'subscribed').map(frame => frame.topic)).toEqual(topics);

		const [peer] = wss.clients;
		socket = peer._socket;
		socket.cork();
		const { platform, relayPublishCoalesced } = runtime.handler;
		let buffered = false;
		platform.forEachSubscriber(topics[0], (facade) => {
			buffered = facade.send(Buffer.alloc(maxBackpressure), true) === 0;
			platform.sendCoalesced(facade, { key: 'sender', topic: 'local', event: 'position', data: 0 });
		});
		expect(buffered).toBe(true);
		expect(peer.bufferedAmount).toBeGreaterThanOrEqual(maxBackpressure);
		function relay(topic, data) {
			const json = JSON.stringify(data);
			const frame = decodeRelayFrame(encodePublishCoalescedFrame(topic, 'position', 'sender', json));
			expect(frame).toEqual({ type: 'publish-coalesced', topic, event: 'position', key: 'sender', json });
			relayPublishCoalesced(frame.topic, frame.event, frame.key, frame.json);
		}
		const queued = [];
		const sendCoalesced = platform.sendCoalesced;
		platform.sendCoalesced = function (ws, message) {
			queued.push([message.key, message.data]);
			return sendCoalesced.call(this, ws, message);
		};
		relay(topics[0], 1);
		relay(topics[1], 2);
		relay(topics[0], 3);
		expect(queued).toEqual([
			[topics[0] + '\0sender', 1], [topics[1] + '\0sender', 2], [topics[0] + '\0sender', 3]
		]);
		expect(frames.some(frame => frame.event === 'position')).toBe(false);
		socket.uncork();

		await expect.poll(() => frames.filter(frame => frame.event === 'position').map(frame => [frame.topic, frame.data])).toEqual([
			['local', 0], [topics[0], 3], [topics[1], 2]
		]);
	} finally {
		socket?.uncork();
		client?.terminate();
		try { await runtime?.close(); }
		finally { payload.cleanup(); }
	}
});
