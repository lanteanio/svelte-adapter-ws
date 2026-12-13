// Compare the watermarks the convergence reporter actually sees, including on
// workers with no subscribers. A successful publish or a quiet comparison
// alone cannot tell whether the topic reached the registry.
import { pathToFileURL } from 'node:url';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

let fixture, platform, relayPublish, relayPublishBatched, state;
const wire = {
	capability: 'wire.fast:1', schemaVersion: 1,
	state: { onAttach: () => ({}) }, encode: () => new Uint8Array([1])
};
const seen = topic => state.maxSeenSeq.get(topic);
const message = (topic, seq) => ({ topic, event: 'update', data: 1, options: { seq, relay: false } });
const relay = (topic, seq, ord) => ({
	topic, env: JSON.stringify({ topic, event: 'update', data: 1, seq }),
	seq, origin: 2, ord, birth: 1, generation: 1
});

beforeAll(async () => {
	fixture = buildRuntime({ replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ maxTopicSeqEntries: 4 }) } });
	const load = file => import(pathToFileURL(fixture.dir + '/handler/' + file).href);
	({ platform, relayPublish, relayPublishBatched } = await load('platform.js'));
	state = await load('state.js');
	platform.registerWireCodec(wire);
});

afterAll(() => fixture?.cleanup());

it.each(['publish', 'publishWire'])('%s records the maximum across local and external authorities', lane => {
	const publish = seq => {
		const options = { seq, relay: false };
		if (lane === 'publish') platform.publish(lane, 'update', 1, options);
		else platform.publishWire(lane, 'update', 1, wire, options);
	};
	publish(false);
	expect(seen(lane)).toBeUndefined();
	publish(true);
	expect(seen(lane)).toBe(1);
	publish(80n);
	publish(40);
	publish(true);
	expect(seen(lane)).toBe(80);
});

it('records the highest counter in a stateful wire batch, even when the last entry has no sequence', () => {
	platform.publishWireBatch('counter', 'update', [
		{ data: 1 }, { data: 2 }, { data: 3, seq: false }
	], wire);
	expect(seen('counter')).toBe(2);
});

it('keeps the largest sequence in a wire batch with mixed authorities', () => {
	platform.publishWireBatch('mixed', 'update', [
		{ data: 1, seq: 83 }, { data: 2 }, { data: 3, seq: 31 }
	], wire, { relay: false });
	expect(seen('mixed')).toBe(83);
});

it('records each sequenced topic in a message batch independently', () => {
	platform.publishBatched([
		message('a', true), message('b', 91n), message('c', false), message('a', true), message('b', 32)
	]);
	expect(seen('a')).toBe(2);
	expect(seen('b')).toBe(91);
	expect(seen('c')).toBeUndefined();
});

it('records the sequence returned by the game lane', () => {
	const { seq } = platform.publishGame({}, 'game', 'update', { x: 1 }, 'sender');
	expect(seq).toBe(1);
	expect(seen('game')).toBe(seq);
});

it.each([false, true])('records relay maxima without subscribers with stream tracking set to %s', enabled => {
	state.streamTracking.enabled = enabled;
	const first = relay('single-' + enabled, 42, 1);
	const second = relay('batch-' + enabled, 81, 1);
	relayPublish(first.topic, first.env, false, first.seq, null, null, null, first.origin, first.ord, first.birth, first.generation);
	expect(seen(first.topic)).toBe(42);
	expect(state.originStreams.has(first.topic)).toBe(enabled);
	relayPublishBatched([relay(first.topic, 37, 2), second], false);
	expect(seen(first.topic)).toBe(42);
	expect(seen(second.topic)).toBe(81);
	expect(state.originStreams.has(second.topic)).toBe(enabled);
	if (enabled) {
		expect(state.originStreams.get(first.topic).get(first.origin).w).toBe(2);
		expect(state.originStreams.get(second.topic).get(second.origin).w).toBe(1);
	}
});

it('rejects malformed relay frames before recording any part of them', () => {
	const log = vi.spyOn(console, 'error').mockImplementation(() => {});
	try {
		expect(() => relayPublish('empty', '', false, 84)).toThrow('relay.envelope-type');
		expect(() => relayPublishBatched([relay('valid', 72, 1), null], false)).toThrow('relay.batched-topic-type');
		expect(seen('empty')).toBeUndefined();
		expect(seen('valid')).toBeUndefined();
	} finally {
		log.mockRestore();
	}
});

it('evicts from the same observed map the reporter reads, including topics without local counters', () => {
	for (let i = 1; i <= 5; i++) relayPublishBatched([relay('bounded-' + i, i, 1)], false);
	expect([...state.maxSeenSeq]).toEqual([
		['bounded-2', 2], ['bounded-3', 3], ['bounded-4', 4], ['bounded-5', 5]
	]);
});
