// What each publish lane returns, for every way a frame can miss its readers.
// An application reads these values, so every adapter in the family must
// return the same ones:
// `publish` and every lane that takes its path say whether the topic had a
// subscriber, a lane that commits an encoded frame says so whoever was there.

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { startWireSurface, inRelayingWorker } from './helpers/wire-lanes.js';

const capability = 'out.come:1';
const encode = () => Uint8Array.of(7);
const base = { capability, schemaVersion: 1, encode };
const state = { onAttach: () => ({}) };
const CODECS = {
	stateless: base,
	'stateless declining': { ...base, encode: () => null },
	shared: { ...base, shared: true },
	stateful: { ...base, state },
	'stateful declining': { ...base, state, canEncode: () => false, encode: () => null }
};

const LANES = { publish: (p, t) => p.publish(t, 'e', 1), batch: (p, t) => p.batch([{ topic: t, event: 'e', data: 1 }])[0] };
LANES.deliverReceived = (p, t) => p.deliverReceived(t, 'e', 1, { seq: 1 });
for (const [name, wire] of Object.entries(CODECS)) {
	LANES['publishWire ' + name] = (p, t, o) => p.publishWire(t, 'e', 1, wire, o);
	LANES['publishWireBatch ' + name] = (p, t, o) => p.publishWireBatch(t, 'e', [{ data: 1 }, { data: 2 }], wire, o);
	LANES['deliverReceived ' + name] = (p, t) => p.deliverReceived(t, 'e', 1, { seq: 1, wire });
}

// A column per situation. y and n hold on both surfaces. p holds in production
// and not in createTestServer, whose per-connection walk answers with the
// connections it reached.
//   1 empty topic, nobody on the server decodes the codec
//   2 empty topic, a capable connection elsewhere
//   3 JSON readers, nobody capable
//   4 JSON readers, a capable connection elsewhere
//   5 a capable reader
//   6 the excluded sender is the only reader and reads JSON
//   7 the excluded sender is the only reader and is capable
//   8 every reader is past its backpressure limit
const SITUATIONS = {
	'empty topic': async () => ({}),
	'empty topic, capable connection elsewhere': async (s) => { await s.connect(['elsewhere'], [capability]); },
	'JSON readers': async (s, topics) => { await s.connect(topics); },
	'JSON readers, capable connection elsewhere': async (s, topics) => {
		await s.connect(topics);
		await s.connect(['elsewhere'], [capability]);
	},
	'capable reader': async (s, topics) => { await s.connect(topics, [capability]); },
	'only the excluded JSON sender': async (s, topics) => ({ excludeWs: (await s.connect(topics)).socket }),
	'only the excluded capable sender': async (s, topics) => ({ excludeWs: (await s.connect(topics, [capability])).socket }),
	'readers past their backpressure limit': async (s, topics) => {
		const { socket } = await s.connect(topics, [capability]);
		const send = socket.send;
		socket.send = function (frame, binary, compress) {
			return typeof frame === 'string' && frame.startsWith('{"type"') ? send.call(this, frame, binary, compress) : 2;
		};
	}
};
const EXPECTED = {
	//                                      12345678
	publish:                               'nnyyyyyy',
	batch:                                 'nnyyyyyy',
	deliverReceived:                       'nnyyyyyy',
	'publishWire stateless':               'npyyyppy',
	'publishWire stateless declining':     'nnyyynny',
	'publishWire shared':                  'nnyyyppy',
	'publishWire stateful':                'npyyyppy',
	'publishWire stateful declining':      'nnyyynny',
	'publishWireBatch stateless':          'npyyyppy',
	'publishWireBatch stateless declining': 'nnyyynny',
	'publishWireBatch shared':             'nnyyyppy',
	'publishWireBatch stateful':           'ypyyyppy',
	'publishWireBatch stateful declining': 'yyyyyppy',
	'deliverReceived stateless':           'nnyyyyyy',
	'deliverReceived stateless declining': 'nnyyyyyy',
	'deliverReceived shared':              'nnyyyyyy',
	'deliverReceived stateful':            'nnyyyyyy',
	'deliverReceived stateful declining':  'nnyyyyyy'
};

for (const surface of ['production', 'createTestServer']) {
	describe('publish outcomes on ' + surface, () => {
		let server;
		let serial = 0;
		const egress = { windowMs: 600000, topic: { messages: 2 } };
		beforeAll(async () => { server = await startWireSurface(surface, { egress }); });
		afterAll(() => server?.stop());
		const freshTopics = () => Object.fromEntries(Object.keys(LANES).map((lane) => [lane, 'outcome-' + ++serial]));

		it.each(Object.keys(SITUATIONS).map((name, column) => [name, column]))('%s', async (name, column) => {
			const got = {};
			const wanted = {};
			const topics = freshTopics();
			const options = await SITUATIONS[name](server, Object.values(topics));
			for (const [lane, call] of Object.entries(LANES)) {
				got[lane] = call(server.platform, topics[lane], options);
				const cell = EXPECTED[lane][column];
				wanted[lane] = cell === 'y' || (cell === 'p' && surface === 'production');
			}
			await server.disconnect();
			expect(got).toEqual(wanted);
		});

		it('answers false to a publish a ceiling refuses, and ignores the ceiling for received frames', async () => {
			const topics = freshTopics();
			await server.connect(Object.values(topics), [capability]);
			for (const [lane, call] of Object.entries(LANES)) {
				server.platform.publish(topics[lane], 'fill', 1);
				server.platform.publish(topics[lane], 'fill', 2);
				expect(call(server.platform, topics[lane]), lane).toBe(lane.startsWith('deliverReceived'));
			}
			await server.disconnect();
		});

		it('counts a reader the delivery policy refuses as reached', async () => {
			const refusedTopics = new Set();
			server.platform.authorizeDelivery((ws, delivery) => {
				if (delivery.topic?.endsWith('-refused')) {
					refusedTopics.add(delivery.topic);
					return false;
				}
				return true;
			});
			const topics = freshTopics();
			await server.connect(Object.values(topics), [capability]);
			const expectedTopics = [];
			for (const [lane, call] of Object.entries(LANES)) {
				// A refused reader is closed, so every lane needs its own.
				const topic = topics[lane] + '-refused';
				expectedTopics.push(topic);
				await server.connect([topic], [capability]);
				expect(call(server.platform, topic), lane).toBe(true);
			}
			expect([...refusedTopics].sort()).toEqual(expectedTopics.sort());
			await server.disconnect();
		});
	});
}

it('answers true when only the relay to other workers takes the frame', async () => {
	const { result } = await inRelayingWorker(`
		const encode = () => Uint8Array.of(7);
		const base = { capability: 'out.come:1', schemaVersion: 1, encode };
		const state = { onAttach: () => ({}) };
		const codecs = [base, { ...base, encode: () => null }, { ...base, shared: true }, { ...base, state }, { ...base, state, canEncode: () => false, encode: () => null }];
		const out = [];
		for (const relay of [true, false]) {
			const options = { seq: false, relay };
			out.push([platform.publish('t', 'e', 1, options), platform.batch([{ topic: 't', event: 'e', data: 1, options }])[0],
				...codecs.map((wire) => platform.publishWire('t', 'e', 1, wire, options)),
				...codecs.map((wire) => platform.publishWireBatch('t', 'e', [{ data: 1 }], wire, options))]);
		}
		return out;
	`);
	expect(result).toEqual([
		new Array(12).fill(true),
		// Without the relay: the empty-topic column, where only the stateful batch commits.
		[false, false, false, false, false, false, false, false, false, false, true, true]
	]);
});
