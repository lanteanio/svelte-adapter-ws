import assert from 'node:assert/strict';
import { once, on } from 'node:events';
import { parentPort, workerData } from 'node:worker_threads';
import WebSocket from 'ws';

const load = name => import(new URL(name, workerData.runtime).href);
const runtime = await load('handler/platform.js');
const { platform, relayPublishWire } = runtime;
const { topicSeqs, maxSeenSeq } = await load('handler/state.js');
const { configureEgress } = await load('handler/egress-budget.js');
const { registerWireCodec } = await load('handler/codec-registry.js');
const policy = await load('handler/cluster-sequence-policy.js');
const { BATCH_ENTRY_SEQUENCE_ERROR, BATCH_SEQUENCE_ERROR, CLUSTER_SEQUENCE_ERROR } = policy;
const { parseBinaryFrame } = await load('wire.js');

const wire = { capability: 'position:1', schemaVersion: 1, encode: (_, data) => Uint8Array.of(data) };
const event = 'position';
const topic = 'game';
const commits = [];
const onCommit = entry => commits.push(entry.seq);

// Read accessors inherited from a prototype count too. The checked
// sequence must be the same value that reaches the subscriber.
function checkReads(publish, fields, seq, expected) {
	const reads = [];
	const values = { seq, relay: false, compress: true, excludeWs: null, jitterMs: 0 };
	const options = Object.create({ onCommit });
	for (const field of fields) {
		Object.defineProperty(options, field, {
			get() {
				reads.push(field);
				return values[field];
			}
		});
	}
	commits.length = 0;
	publish(options);
	assert.deepEqual(reads.sort(), fields.sort());
	assert.deepEqual(commits, expected);
}

const publish = options => platform.publish(topic, event, 1, options);
const send = options => platform.publishWire(topic, event, 1, wire, options);
const batch = options => platform.publishBatched([{ topic, event, data: 1, options }]);
for (const call of [publish, send, batch]) {
	assert.throws(() => call({ seq: true }), { message: CLUSTER_SEQUENCE_ERROR });
	assert.throws(() => call({ seq: 1541815603606036481n, relay: false }), /exceeds the wire/i);
}

// An options key or a caller-supplied argument must never stand in for
// the private relay token and bypass the origin's sequence check.
const marker = Symbol.for('adapter-ws.relay-receive');
const forged = { seq: true, _isRelay: true, _relaySeq: 11, [marker]: 11 };
for (const token of [marker, ...Object.values(runtime), ...Object.values(policy)]) {
	if (typeof token !== 'symbol') continue;
	assert.throws(() => platform.publishWire(topic, event, 1, wire, forged, token, 11),
		{ message: CLUSTER_SEQUENCE_ERROR });
}

const first = { topic, event, data: 1, options: { seq: 5, relay: false, onCommit } };
for (const seq of [true, 1541815603606036481n]) {
	assert.throws(() => platform.publishBatched([first, { ...first, options: { seq, relay: false } }]),
		seq === true ? { message: CLUSTER_SEQUENCE_ERROR } : /exceeds the wire/i);
	assert.deepEqual(commits, []);
	assert.equal(maxSeenSeq.has(topic), false);
}

const entries = [{ data: 1, seq: 7 }, { data: 2, seq: 8 }];
const codecs = [wire, { ...wire, state: { onAttach: () => ({}), onDetach() {} } }];
for (const codec of codecs) {
	const sendBatch = (items, options) => platform.publishWireBatch(topic, event, items, codec, options);
	for (const items of [[], entries.slice(0, 1), entries]) {
		assert.throws(() => sendBatch(items, Object.create({ seq: 9, relay: false })),
			{ message: BATCH_SEQUENCE_ERROR });
	}
	for (const seq of [8, true]) {
		const input = [{ data: 1 }, { data: 2, seq }];
		assert.throws(() => sendBatch(input, { seq: false, onCommit }),
			{ message: seq === true ? CLUSTER_SEQUENCE_ERROR : BATCH_ENTRY_SEQUENCE_ERROR });
		assert.deepEqual(commits, []);
		assert.equal(topicSeqs.has(topic), false);
	}
}
checkReads(publish, ['seq', 'relay', 'compress', 'jitterMs'], 4, [4]);
checkReads(send, ['seq', 'relay', 'compress', 'excludeWs'], 5, [5]);
checkReads(batch, ['seq', 'relay', 'jitterMs'], 6, [6]);
for (const codec of codecs) {
	checkReads(options => platform.publishWireBatch(topic, event, entries, codec, options),
		['seq', 'relay', 'compress', 'excludeWs'], false, [7, 8]);
}

// An invalid value is a programming error even when an armed budget would
// otherwise answer false before the stamp. Both origin lanes throw before the
// exhausted account can admit or refuse the call.
for (const call of [publish, send]) {
	configureEgress({ windowMs: 60000, topic: { messages: 1 } }, null);
	commits.length = 0;
	assert.equal(call({ seq: false, relay: false, onCommit }), false);
	assert.deepEqual(commits, [null]);
	assert.equal(call({ seq: false, relay: false, onCommit }), false);
	assert.deepEqual(commits, [null]);
	assert.throws(() => call({ seq: 1541815603606036481n, relay: false, onCommit }), /exceeds the wire/i);
	assert.deepEqual(commits, [null]);
}
configureEgress(undefined, null);
commits.length = 0;

// Exercise the receiving worker's production encoder with a subscribed peer.
// The parent also sees any accidental publish back to the cluster.
registerWireCodec(wire);
const handler = await load('handler.js');
await handler.start('127.0.0.1', 0);
const client = new WebSocket('ws://127.0.0.1:' + handler.server.address().port + '/ws');
const messages = on(client, 'message', { signal: AbortSignal.timeout(10000) });
try {
	await once(client, 'open');
	client.send(JSON.stringify({ type: 'hello', caps: [wire.capability] }));
	client.send(JSON.stringify({ type: 'subscribe', topic, ref: 1 }));
	for (;;) {
		const { value: [data] } = await messages.next();
		if (JSON.parse(data).type === 'subscribed') break;
	}

	// Delivery authorization defers nested publishes until the outer fan-out
	// finishes. Validation still belongs to the synchronous call, before that
	// queue can capture an invalid sequence on either origin lane.
	const deferred = [];
	platform.authorizeDelivery((_ws, delivery) => {
		if (delivery.topic !== topic || delivery.event !== 'validate-before-defer') return true;
		for (const [lane, call] of [['publish', publish], ['publishWire', send]]) {
			try {
				call({ seq: 1541815603606036481n, relay: false, onCommit });
				deferred.push({ lane, error: null });
			} catch (error) {
				deferred.push({ lane, error });
			}
		}
		return true;
	});
	commits.length = 0;
	assert.equal(platform.publish(topic, 'validate-before-defer', 0, { seq: false, relay: false }), true);
	assert.deepEqual(deferred.map(entry => entry.lane), ['publish', 'publishWire']);
	for (const { error } of deferred) {
		assert.equal(error?.name, 'TypeError');
		assert.match(error?.message, /exceeds the wire/i);
	}
	assert.deepEqual(commits, []);

	for (const seq of [41, undefined, '42']) {
		assert.equal(relayPublishWire(topic, event, 3, wire.capability, seq, false), true);
		for (;;) {
			const { value: [data, binary] } = await messages.next();
			if (!binary) continue;
			assert.equal(parseBinaryFrame(data).seq, typeof seq === 'number' ? seq : 0);
			break;
		}
	}
} finally {
	await messages.return();
	client.terminate();
	await handler.shutdown({ timeoutMs: 2000 });
}
parentPort.postMessage({ type: 'checked' });
parentPort.close();
