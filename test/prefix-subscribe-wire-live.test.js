import { once } from 'node:events';
import { expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { registerPrefixSubscribeGate } from '../src/subscriptions.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

it('gates and rewrites subscribe-batch topics on the built wire path', async () => {
	const prefix = '@wire-gate/';
	const calls = [];
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: `
			export function subscribeBatch(ws, topics, { platform, wireTopics }) {
				platform.send(ws, 'gate-probe', 'asked', { topics, wireTopics });
				return { 'app-denied': 'FORBIDDEN' };
			}
		`
	});
	let runtime;
	let socket;
	let registered = false;
	try {
		registerPrefixSubscribeGate(prefix, async (_ws, topic, { lane }) => {
			calls.push([topic, lane]);
			if (topic === prefix + 'gate-denied') return { allow: false, reason: 'UNAUTHENTICATED' };
			return topic.slice(prefix.length);
		});
		registered = true;
		runtime = await bootRuntime(payload);
		socket = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
		const frames = [];
		socket.on('message', raw => frames.push(JSON.parse(raw.toString())));
		await once(socket, 'open');
		const topics = [prefix + 'room', prefix + 'gate-denied', prefix + 'app-denied', 'plain'];
		socket.send(JSON.stringify({ type: 'subscribe-batch', ref: 1, topics }));
		const replies = () => frames.filter(frame => frame.ref === 1);
		await expect.poll(() => replies().length).toBe(topics.length);

		expect(calls).toEqual(topics.slice(0, 3).map(topic => [topic, 'wire-batch']));
		expect(frames.filter(frame => frame.event === 'asked').map(frame => frame.data)).toEqual([
			{ topics: ['room', 'app-denied', 'plain'], wireTopics: [topics[0], topics[2], topics[3]] }
		]);
		expect(replies().map(({ type, topic, reason }) => [type, topic, reason])).toEqual([
			['subscribed', topics[0], undefined],
			['subscribe-denied', topics[1], 'UNAUTHENTICATED'],
			['subscribe-denied', topics[2], 'FORBIDDEN'],
			['subscribed', topics[3], undefined]
		]);
		const { platform } = runtime.handler;
		for (const topic of [topics[1], topics[2], 'room']) {
			expect(platform.subscribers(topic)).toBe(0);
			expect(platform.publish(topic, 'sample', topic)).toBe(false);
		}
		for (const topic of [topics[0], topics[3]]) {
			expect(platform.publish(topic, 'sample', topic)).toBe(true);
		}
		await expect.poll(() => frames.filter(frame => frame.event === 'sample').map(frame => frame.topic)).toEqual([
			topics[0], topics[3]
		]);
	} finally {
		socket?.terminate();
		if (registered) globalThis[Symbol.for('adapter-uws.prefix-subscribe-gates')]?.delete(prefix);
		try { await runtime?.close(); }
		finally { payload.cleanup(); }
	}
});
