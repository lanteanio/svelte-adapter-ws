import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { hasUWS, startRealRuntime, connectRealClient } from './helpers/real-runtime.js';
import {
	WS_PENDING_RESUMES,
	WS_SUBSCRIPTIONS,
	isSettledSubscriptionRegistry,
	pendingSubscribeTotal,
	registerPrefixSubscribeGate
} from '../src/runtime/utils/ws-symbols.js';
import { variantOut } from './fixture/variants.js';

const STATE = Symbol.for('fixture.disconnect-recovery.state');
const SELECT_BATCH = Symbol.for('fixture.disconnect-recovery.select-batch');
const topicPrefix = '@disconnect/';
let nextTopic = 0;
let server;
let runtimeState;

registerPrefixSubscribeGate(topicPrefix, (_ws, _topic, { lane }) => {
	const state = globalThis[STATE];
	if (state) {
		state.gates.push(lane);
		globalThis[SELECT_BATCH](lane === 'wire-batch' && state.batchHook);
	}
	return true;
});

function arm(type, step, { batchHook = false, live = false } = {}) {
	const state = {
		type,
		step,
		batchHook,
		live,
		topic: topicPrefix + 'room-' + ++nextTopic,
		gate: Promise.withResolvers(),
		entered: Promise.withResolvers(),
		released: Promise.withResolvers(),
		closed: Promise.withResolvers(),
		events: [],
		gates: [],
		lateSends: [],
		lateSubscribes: [],
		ud: null,
		instrumented: false,
		closedSeen: false
	};
	globalThis[STATE] = state;
	return state;
}

function request(state) {
	if (state.type === 'subscribe') {
		return { type: state.type, ref: 1, topic: state.topic, recover: { offset: 0 } };
	}
	return { type: state.type, ref: 1, topics: [state.topic], recover: { [state.topic]: { offset: 0 } } };
}

async function closeAndRelease(state, client) {
	await state.entered.promise;
	client.close();
	await state.closed.promise;
	expect(isSettledSubscriptionRegistry(state.ud[WS_SUBSCRIPTIONS])).toBe(true);
	if (state.step === 'resume') expect(runtimeState.resumeBuffers.get(state.topic)?.size).toBe(1);
	state.gate.resolve();
	await state.released.promise;
	await new Promise((resolve) => setImmediate(resolve));
}

function expectNoLateWork(state, events) {
	expect(state.events).toEqual(events);
	expect(state.gates).toEqual([state.type === 'subscribe-batch' ? 'wire-batch' : 'wire']);
	expect(pendingSubscribeTotal(state.ud)).toBe(0);
	expect(state.ud[WS_SUBSCRIPTIONS].has(state.topic)).toBe(false);
	expect(server.handler.platform.subscribers(state.topic)).toBe(0);
	expect(state.lateSubscribes).toEqual([]);
	expect(state.lateSends).toEqual([]);
	expect(runtimeState.resumeBuffers.get(state.topic)?.size ?? 0).toBe(0);
}

async function cleanup(state, client) {
	state.gate.resolve();
	client.close();
	if (globalThis[STATE] === state) delete globalThis[STATE];
}

(hasUWS ? describe : describe.skip)('built recovery stops after disconnect', () => {
	beforeAll(async () => {
		server = await startRealRuntime({ variant: 'disconnectrecovery' });
		runtimeState = await import(new URL('./fixture/' + variantOut('disconnectrecovery') + '/handler/state.js', import.meta.url).href);
	}, 400000);

	afterAll(async () => {
		await server?.stop();
		delete globalThis[STATE];
		delete globalThis[SELECT_BATCH];
	});

	it.each([
		['subscribe', 'subscribe', false],
		['subscribe', 'resume', false],
		['subscribe-batch', 'subscribe', false],
		['subscribe-batch', 'subscribeBatch', true],
		['subscribe-batch', 'resume', true]
	])('stops %s after the %s hook returns to a closed socket', async (type, step, batchHook) => {
		const state = arm(type, step, { batchHook });
		const client = await connectRealClient(server.wsUrl);
		try {
			client.send(request(state));
			await closeAndRelease(state, client);
			const firstHook = batchHook ? 'subscribeBatch' : 'subscribe';
			expectNoLateWork(state, step === 'resume' ? [firstHook, 'resume', 'close'] : [step, 'close']);
		} finally {
			await cleanup(state, client);
		}
	});

	it('does not acknowledge a whole-session resume after disconnect', async () => {
		const state = arm('whole-session', 'resume');
		const client = await connectRealClient(server.wsUrl);
		try {
			client.send({ type: 'subscribe', ref: 1, topic: state.topic });
			expect(await client.waitFor((frame) => frame?.type === 'subscribed' && frame.ref === 1, 3000)).not.toBeNull();
			client.send({ type: 'resume', ref: 2, sessionId: 'disconnect-whole', lastSeenSeqs: { [state.topic]: 0 } });
			await state.entered.promise;
			client.close();
			await state.closed.promise;
			expect(isSettledSubscriptionRegistry(state.ud[WS_SUBSCRIPTIONS])).toBe(true);
			expect(state.ud[WS_PENDING_RESUMES]).toBe(1);
			state.gate.resolve();
			await state.released.promise;
			await new Promise((resolve) => setImmediate(resolve));
			expect(state.events).toEqual(['subscribe', 'resume', 'close']);
			expect(state.gates).toEqual(['wire']);
			expect(pendingSubscribeTotal(state.ud)).toBe(0);
			expect(state.ud[WS_PENDING_RESUMES] ?? 0).toBe(0);
			expect(server.handler.platform.subscribers(state.topic)).toBe(0);
			expect(state.lateSubscribes).toEqual([]);
			expect(state.lateSends).toEqual([]);
		} finally {
			await cleanup(state, client);
		}
	});

	it('keeps live recovery, buffered history and acknowledgement working', async () => {
		const state = arm('subscribe', 'resume', { live: true });
		const client = await connectRealClient(server.wsUrl);
		try {
			client.send(request(state));
			await state.entered.promise;
			expect(pendingSubscribeTotal(state.ud)).toBe(1);
			expect(runtimeState.resumeBuffers.get(state.topic)?.size).toBe(1);
			server.handler.platform.publish(state.topic, 'buffered', { value: 'during-resume' });
			state.gate.resolve();
			await state.released.promise;
			expect(await client.waitFor((frame) => frame?.event === 'history' && frame.data?.topics?.includes(state.topic), 3000)).not.toBeNull();
			expect(await client.waitFor((frame) => frame?.event === 'buffered' && frame.data?.value === 'during-resume', 3000)).not.toBeNull();
			expect(await client.waitFor((frame) => frame?.type === 'subscribed' && frame.ref === 1, 3000)).not.toBeNull();
			const frames = client.frames.map((raw) => JSON.parse(raw));
			const history = frames.findIndex((frame) => frame.event === 'history');
			const buffered = frames.findIndex((frame) => frame.event === 'buffered');
			const ack = frames.findIndex((frame) => frame.type === 'subscribed' && frame.ref === 1);
			expect(buffered).toBeGreaterThan(history);
			expect(ack).toBeGreaterThan(buffered);
			expect(state.events).toEqual(['subscribe', 'resume']);
			expect(state.gates).toEqual(['wire']);
			expect(pendingSubscribeTotal(state.ud)).toBe(0);
			expect(state.ud[WS_SUBSCRIPTIONS].has(state.topic)).toBe(true);
			expect(server.handler.platform.subscribers(state.topic)).toBe(1);
			expect(state.lateSubscribes).toEqual([]);
			expect(state.lateSends).toEqual([]);
			expect(runtimeState.resumeBuffers.get(state.topic)?.size ?? 0).toBe(0);
		} finally {
			await cleanup(state, client);
		}
	});
});
