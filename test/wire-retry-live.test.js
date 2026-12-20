import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, onTestFinished } from 'vitest';
import { WebSocketServer } from 'ws';
import { connect } from '../src/client.js';
import { WIRE_REVISION } from '../src/runtime/utils/wire-revision.js';

async function start(accept, options) {
	const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
	onTestFinished(async () => {
		for (const socket of server.clients) socket.terminate();
		await new Promise(resolve => server.close(resolve));
	});
	const peers = [];
	server.on('connection', socket => {
		peers.push(socket);
		accept(socket, peers.length);
	});
	await once(server, 'listening');
	const connection = connect({ url: 'ws://127.0.0.1:' + server.address().port, ...options });
	onTestFinished(() => connection.close());
	const statuses = [], failures = [], received = [];
	connection.status.subscribe(status => statuses.push(status));
	connection.failure.subscribe(failure => failures.push(failure));
	connection.on('news').subscribe(event => { if (event) received.push(event.data); });
	return { connection, peers, statuses, failures, received };
}

it.each([0, 1100])('redials when the network returns after %i ms while the first socket is closing before welcome', async delay => {
	const prior = globalThis.window;
	const events = new EventTarget();
	globalThis.window = events;
	onTestFinished(() => {
		if (prior === undefined) delete globalThis.window;
		else globalThis.window = prior;
	});
	const sent = [];
	let waiting = false;
	const { connection, peers, statuses } = await start((socket, number) => {
		socket.on('message', data => sent.push([number, JSON.parse(data.toString()).type]));
		if (number === 1) {
			// A pong proves the handshake finished. Pausing the peer keeps its
			// close acknowledgement pending through both connectivity events.
			socket.once('pong', () => { socket.pause(); waiting = true; });
			socket.ping();
		} else {
			socket.send(JSON.stringify({ type: 'welcome', sessionId: 'live', wireRevision: WIRE_REVISION }));
		}
	}, { reconnectInterval: 30000, maxReconnectAttempts: 1 });
	connection.sendQueued({ type: 'queued' });
	await expect.poll(() => waiting, { timeout: 3000 }).toBe(true);
	events.dispatchEvent(new Event('offline'));
	expect(statuses.at(-1)).toBe('disconnected');
	if (delay) await sleep(delay);
	expect(statuses).not.toContain('open');
	expect(peers).toHaveLength(1);
	events.dispatchEvent(new Event('online'));
	await expect.poll(() => sent, { timeout: 3000 }).toContainEqual([2, 'queued']);
	expect(peers).toHaveLength(2);
	expect(sent.every(([number]) => number === 2)).toBe(true);
	expect(sent.filter(([, type]) => type === 'queued')).toHaveLength(1);
	const closed = once(peers[0], 'close');
	peers[0].resume();
	await closed;
	expect(statuses.at(-1)).toBe('open');
	expect(connection.send({ type: 'after-close' })).toBe(true);
	await expect.poll(() => sent).toContainEqual([2, 'after-close']);
}, 10000);

it.each([1, 2])('exhausts a retry limit of %i when each incompatible welcome arrives after grace', async limit => {
	const base = 200;
	const delays = [];
	let rejected;
	const { failures, statuses, peers, received } = await start(socket => {
		if (rejected !== undefined) delays.push(performance.now() - rejected);
		// Silence lets the client open. Its first write is our admission signal.
		socket.once('message', () => {
			rejected = performance.now();
			socket.send(JSON.stringify({ type: 'welcome', sessionId: 'old' }));
			socket.send(JSON.stringify({ topic: 'news', event: 'add', data: 1 }));
		});
	}, { reconnectInterval: base, maxReconnectAttempts: limit });
	await expect.poll(() => failures.at(-1)?.class, { timeout: 8500 }).toBe('EXHAUSTED');
	expect(failures.at(-1).wireMismatch).toEqual({ clientRevision: WIRE_REVISION, serverRevision: null });
	expect(statuses.at(-1)).toBe('failed');
	expect(statuses.filter(status => status === 'open')).toHaveLength(1 + limit);
	expect(peers).toHaveLength(1 + limit);
	expect(received).toEqual([]);
	// Retry jitter bottoms out at 75% of each successive 2.2x interval.
	expect(delays).toHaveLength(limit);
	for (const [i, elapsed] of delays.entries()) expect(elapsed).toBeGreaterThanOrEqual(base * 2.2 ** i * 0.75 - 5);
}, 12000);
