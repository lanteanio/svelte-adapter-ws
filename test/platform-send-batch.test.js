import { afterAll, beforeAll, expect, it } from 'vitest';
import { pathToFileURL } from 'node:url';
import { buildRuntime } from './helpers/build-runtime.js';

let payload;
let platform;
let state;

beforeAll(async () => {
	payload = buildRuntime({ replace: { WS_ENABLED: 'true', WS_OPTIONS: '{}' } });
	const root = pathToFileURL(payload.dir).href;
	({ platform } = await import(root + '/handler/platform.js'));
	state = await import(root + '/handler/state.js');
}, 30000);

afterAll(() => payload?.cleanup());

it.each(['delete', 'clear'])('forgets a recent send receiver after %s', operation => {
	let reads = 0;
	const receiver = { get send() { reads++; return () => 1; } };
	state.wsConnections.add(receiver);
	try {
		expect(platform.send(receiver, 'a', 'first')).toBe(1);
		expect(platform.send(receiver, 'a', 'second')).toBe(1);
		expect(reads).toBe(2);
		if (operation === 'delete') state.wsConnections.delete(receiver);
		else state.wsConnections.clear();
		Object.defineProperty(receiver, 'send', { value: null });
		const abortsBefore = state.counters.closedWsAborts;
		let serialized = false;
		expect(platform.send(receiver, 'a', 'third', { toJSON() { serialized = true; return 0; } })).toBe(2);
		expect(serialized).toBe(false);
		expect(state.counters.closedWsAborts).toBe(abortsBefore);
		expect(reads).toBe(2);
	} finally {
		state.wsConnections.delete(receiver);
	}
});

it('pins all names before reading options and keeps the original entry through reentrant publication', () => {
	const reads = [];
	const commits = [];
	const laterOptions = { seq: 42, relay: false };
	const later = {
		get topic() { reads.push('topic'); return 'second'; },
		get event() { reads.push('event'); return 'next'; },
		get options() { reads.push('options'); return laterOptions; },
		get data() { reads.push('data'); return 'original'; }
	};
	const entries = [{
		topic: 'first', event: 'start',
		get options() {
			reads.push('first options');
			entries[1] = { topic: 'changed', event: 'changed', data: null };
			return { seq: 41, relay: false };
		},
		get data() {
			reads.push('first data');
			laterOptions.seq = 500;
			platform.batch([{ topic: 'nested', event: 'inside', data: true }]);
			return 'before';
		}
	}, later];
	expect(platform.batch(entries, { onCommit: entry => commits.push(entry) })).toEqual([false, false]);
	expect(reads).toEqual(['topic', 'event', 'first options', 'options', 'first data', 'data']);
	expect(commits).toEqual([
		{ index: 0, topic: 'first', event: 'start', data: 'before', seq: 41, relayed: false },
		{ index: 1, topic: 'second', event: 'next', data: 'original', seq: 42, relayed: false }
	]);
});

it('reports the first missing entry for a large sparse array', () => {
	const sparse = [];
	sparse.length = 2 ** 30;
	expect(() => platform.batch(sparse)).toThrow(/messages\[0\]/);
});
