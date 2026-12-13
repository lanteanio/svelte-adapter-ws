import { expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { connectRealClient } from './helpers/real-runtime.js';

it('defers coalesced relays and commit callbacks in issue order', async () => {
	const commits = [];
	const relays = [];
	const server = await createTestServer({ __onPublish: frame => relays.push(frame) });
	let peer;
	try {
		peer = await connectRealClient(server.wsUrl);
		peer.send({ type: 'subscribe', topic: 'watch', ref: 1 });
		expect(await peer.waitFor(frame => frame.type === 'subscribed' && frame.ref === 1)).not.toBeNull();
		server.platform.authorizeDelivery((_ws, frame) => {
			if (frame.event !== 'trigger') return true;
			const onCommit = name => ({ relayed }) => commits.push([name, relayed]);
			server.platform.publish('first', 'event', 1, { onCommit: onCommit('first') });
			server.platform.relayCoalesced('second', 'event', 2, 'key', { onCommit: onCommit('second') });
			server.platform.publishBatched([{ topic: 'third', event: 'event', data: 3 }], { onCommit: onCommit('third') });
			commits.push('decided');
			return true;
		});
		server.platform.publish('watch', 'trigger', null, { relay: false });
		expect(commits).toEqual(['decided', ['first', true], ['second', true], ['third', true]]);
		expect(relays.map(frame => frame.topic ?? frame.events[0].topic)).toEqual(['first', 'second', 'third']);
	} finally {
		peer?.close();
		await server.close();
	}
});

it('keeps coalesced relay values separate when two topics share a key', async () => {
	let target;
	const server = await createTestServer({ handler: {
		open(ws) { target = ws; }
	} });
	let peer;
	try {
		peer = await connectRealClient(server.wsUrl);
		for (const topic of ['first', 'second']) {
			peer.send({ type: 'subscribe', topic, ref: topic });
			expect(await peer.waitFor(frame => frame.type === 'subscribed' && frame.ref === topic)).not.toBeNull();
		}
		const send = target.send;
		target.send = () => 2;
		const receive = (topic, value) => server.platform.__relayReceive({
			kind: 'coalesced', topic, key: 'key', event: 'event', json: JSON.stringify(value)
		});
		receive('first', 1);
		receive('second', 2);
		receive('first', 3);
		target.send = send;
		receive('second', 4);
		const first = await peer.waitFor(frame => frame.topic === 'first' && frame.event === 'event');
		const second = await peer.waitFor(frame => frame.topic === 'second' && frame.event === 'event');
		expect(first?.parsed.data).toBe(3);
		expect(second?.parsed.data).toBe(4);
	} finally {
		peer?.close();
		await server.close();
	}
});

it('hands relayed values to a replaced sendCoalesced, as a wrapping library expects', async () => {
	const server = await createTestServer();
	let peer;
	try {
		peer = await connectRealClient(server.wsUrl);
		peer.send({ type: 'subscribe', topic: 'quotes', ref: 1 });
		expect(await peer.waitFor(frame => frame.type === 'subscribed' && frame.ref === 1)).not.toBeNull();
		const calls = [];
		const sendCoalesced = server.platform.sendCoalesced;
		server.platform.sendCoalesced = function (ws, message) {
			calls.push(message);
			return sendCoalesced.call(this, ws, message);
		};
		server.platform.__relayReceive({
			kind: 'coalesced', topic: 'quotes', key: 'AAPL', event: 'set', json: '{"price":215}'
		});
		expect(calls).toEqual([{ key: 'quotes\0AAPL', topic: 'quotes', event: 'set', data: { price: 215 } }]);
		const frame = await peer.waitFor(message => message.topic === 'quotes' && message.event === 'set');
		expect(frame?.parsed.data).toEqual({ price: 215 });
	} finally {
		peer?.close();
		await server.close();
	}
});
