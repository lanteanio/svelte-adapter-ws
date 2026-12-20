import { completeEnvelope, resolveReceivedSeq, topicEpochValue, wrapBatchEnvelopes } from '../utils/epoch.js';
import { readPublishEpoch, resolvePublishEpoch } from '../replay-generation.js';
import { collapseByCoalesceKey } from '../utils/backpressure.js';
import { esc } from '../utils/topic.js';
import { BATCH_HOIST_CAP } from '../wire.js';

// Capture the destinations and data references before any serializer runs.
// Use these same records for admission, sequence assignment and callbacks.
export function snapshotBatchedEvents(messages) {
	const entries = new Array(messages.length);
	for (let i = 0; i < entries.length; i++) {
		const { topic, event, data } = messages[i];
		entries[i] = { topic, event, data, env: '', seq: null, epoch: null };
	}
	return entries;
}

// Compute each representation at most once per operation. Authorization
// caches belong to exact payloads, including the two forms of topic hoist.
// Every representation is split at the 1 MiB wire budget so no batch frame
// exceeds the default maxPayloadLength.
export function batchEnvelopeFor(events, sameTopic, createCache) {
	const cached = [];
	const first = events[0];
	return (caps, topics = null) => {
		// A serializer or another recipient's policy can change membership
		// after admission. Reuse the stamped envelopes for a partial audience.
		if (topics !== null) {
			let matches = 0;
			if (sameTopic) matches = topics.has(first.topic) ? events.length : 0;
			else for (const entry of events) if (topics.has(entry.topic)) matches++;
			if (matches === 0) return null;
			if (matches !== events.length || !caps?.has('batch')) {
				const frames = [];
				for (const entry of events) if (topics.has(entry.topic)) frames.push(entry.env);
				return { frames, caches: frames.map(() => createCache()) };
			}
		}
		const hoist = sameTopic && caps?.has(BATCH_HOIST_CAP);
		const index = hoist ? 1 : 0;
		if (cached[index]) return cached[index];
		const slice = new Array(events.length);
		let event = hoist && typeof first.event === 'string' ? first.event : null;
		for (let i = 0; i < events.length; i++) {
			const entry = events[i];
			if (entry.event !== event) event = null;
			slice[i] = entry.env;
		}
		const frames = hoist
			? wrapBatchEnvelopes(slice, first.topic, event)
			: wrapBatchEnvelopes(slice);
		return cached[index] = { frames, caches: frames.map(() => createCache()) };
	};
}

function receivedPrefix(topic, event) {
	return '{"topic":' + esc(topic) + ',"event":' + esc(event) + ',"data":';
}

// Build the entire batch before advancing watermarks, capturing resume frames
// or delivering anything. A serializer can edit the caller's array, and a
// policy can defer delivery until after the caller has reused those objects.
export function prepareReceivedBatch(platform, messages, options, prefix = receivedPrefix) {
	if (!Array.isArray(messages) || messages.length === 0) return;
	const compress = options?.compress === true;
	const entries = new Array(messages.length);
	for (let i = 0; i < entries.length; i++) {
		const message = messages[i];
		const topic = message?.topic;
		const event = message?.event;
		if (typeof message !== 'object' || typeof topic !== 'string' || typeof event !== 'string') {
			throw new TypeError('Topic/event names must be strings.');
		}
		entries[i] = { topic, event, coalesceKey: message.coalesceKey, message };
	}
	const events = collapseByCoalesceKey(entries);
	for (let i = 0; i < events.length; i++) {
		const { topic, event, message } = events[i];
		const opts = message.options;
		const seq = resolveReceivedSeq(opts?.seq);
		const epoch = resolvePublishEpoch(opts?.epoch);
		const override = opts?.compress;
		events[i] = {
			topic, event, seq, data: message.data, env: '',
			epoch: seq === null ? null : epoch ?? readPublishEpoch(platform, topic, topicEpochValue),
			compress: override === undefined ? compress : override === true,
			jitterMs: opts?.jitterMs
		};
	}
	for (const entry of events) {
		entry.env = completeEnvelope(prefix(entry.topic, entry.event), entry.data, entry.seq, entry.jitterMs, entry.epoch);
		entry.data = null;
	}
	return events;
}
