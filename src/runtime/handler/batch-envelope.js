import { wrapBatchEnvelopes } from '../utils/epoch.js';
import { BATCH_HOIST_CAP } from '../wire.js';

// Capture the destinations before any serializer runs.
// Use these same records for admission, sequence assignment and callbacks.
export function snapshotBatchedEvents(messages, compress = false) {
	const entries = new Array(messages.length);
	for (let i = 0; i < entries.length; i++) {
		const { topic, event } = messages[i];
		entries[i] = { topic, event, env: '', seq: null, epoch: null, compress };
	}
	return entries;
}

// Compute each representation at most once per operation. Authorization
// caches belong to exact payloads, including the two forms of topic hoist.
// Every representation is split at the 1 MiB wire budget so no batch frame
// exceeds the default maxPayloadLength.
export function batchEnvelopeFor(events, sameTopic, createCache, checkFrame) {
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
				const own = events.filter((entry) => topics.has(entry.topic));
				return { frames: own.map((entry) => entry.env), caches: own.map(() => createCache()), parts: own.map((entry) => [entry]) };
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
		/** @type {number[]} */
		const ends = [];
		const frames = wrapBatchEnvelopes(slice, hoist ? first.topic : null, event, ends);
		if (checkFrame) for (const frame of frames) checkFrame(frame);
		// `parts` are the events of each frame: a reader that leaves one of their
		// topics gets the others, and an observer is told which of them went out.
		return cached[index] = { frames, caches: frames.map(() => createCache()), parts: frames.map((_frame, i) => events.slice(i && ends[i - 1], ends[i])) };
	};
}
