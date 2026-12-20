import { once } from 'node:events';
import { MessageChannel } from 'node:worker_threads';
import { expect, it, onTestFinished } from 'vitest';
import { WebSocketServer } from 'ws';
import { connect } from '../src/client.js';
import { attachCursorWorker } from '../src/plugins/cursor/cursor-worker.js';
import { WIRE_REVISION } from '../src/runtime/utils/wire-revision.js';

for (const lane of ['main', 'cursor']) {
	it.each(['extended welcome', 'data event', 'silent peer'])(lane + ' first frame from a real socket: %s', async kind => {
		const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
		onTestFinished(async () => {
			for (const socket of server.clients) socket.terminate();
			await new Promise(resolve => server.close(resolve));
		});
		const sent = [], received = [], mismatches = [];
		const topic = lane === 'cursor' ? '__cursor:room' : 'room';
		const event = { topic, event: 'catalog', data: [{ key: 'player', user: {} }] };
		let opened, firstWrite;
		let closed = false;
		server.on('connection', socket => {
			opened = performance.now();
			socket.once('close', () => { closed = true; });
			socket.on('message', data => {
				firstWrite ??= performance.now();
				sent.push(JSON.parse(data.toString()).type);
			});
			if (kind === 'silent peer') return;
			socket.send(JSON.stringify({
				type: 'welcome', sessionId: 'old', wireRevision: WIRE_REVISION + 1, topic,
				...(kind === 'data event' ? event : {})
			}));
			if (kind === 'extended welcome') socket.send(JSON.stringify(event));
		});
		await once(server, 'listening');
		const url = 'ws://127.0.0.1:' + server.address().port;
		if (lane === 'main') {
			const connection = connect({ url, reconnectInterval: 30000, maxReconnectAttempts: 1 });
			onTestFinished(() => connection.close());
			connection.failure.subscribe(failure => { if (failure?.wireMismatch) mismatches.push(failure.wireMismatch); });
			connection.on(topic).subscribe(frame => { if (frame) received.push(frame.data[0].key); });
			connection.sendQueued({ type: 'queued' });
		} else {
			const { port1, port2 } = new MessageChannel();
			const worker = attachCursorWorker(port1);
			onTestFinished(() => {
				worker.handleMessage({ type: 'destroy' });
				port1.close();
				port2.close();
			});
			port2.on('message', frame => {
				if (frame.type === 'wire-mismatch' && frame.wireMismatch) mismatches.push(frame.wireMismatch);
				if (frame.type === 'roster') for (const [key] of frame.users) received.push(key);
			});
			port2.postMessage({ type: 'init', mountId: 7, topic: 'room', url });
		}
		if (kind === 'extended welcome') {
			await expect.poll(() => mismatches[0], { timeout: 3000 }).toEqual({
				clientRevision: WIRE_REVISION, serverRevision: WIRE_REVISION + 1
			});
			await expect.poll(() => closed).toBe(true);
			expect(sent).toEqual([]);
			expect(received).toEqual([]);
			return;
		}
		await expect.poll(() => sent, { timeout: 4000 }).toContain(lane === 'cursor' ? 'cursor-snapshot' : 'queued');
		if (kind === 'silent peer') expect(firstWrite - opened).toBeGreaterThanOrEqual(900);
		else await expect.poll(() => received).toEqual(['player']);
		expect(mismatches).toEqual([]);
	});
}
