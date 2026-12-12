import { wrapBatchEnvelope } from '../utils/epoch.js';
import { BATCH_HOIST_CAP, wrapHoistedBatchEnvelope } from '../wire.js';
import { REPLAY_GENERATION_CAP, withEnvelopeEpoch } from '../replay-generation.js';

// Compute each representation at most once per operation. Authorization
// caches belong to exact payloads, including the two forms of topic hoist.
export function batchEnvelopeFor(events, sameTopic, authorization) {
	const frames = [];
	const first = events[0];
	const hasEpoch = events.some(entry => entry.epoch != null);
	return (caps) => {
		const hoist = sameTopic && caps?.has(BATCH_HOIST_CAP);
		const epoch = hasEpoch && caps?.has(REPLAY_GENERATION_CAP);
		const index = (hoist ? 1 : 0) | (epoch ? 2 : 0);
		if (frames[index]) return frames[index];
		const slice = new Array(events.length);
		let event = hoist && typeof first.event === 'string' ? first.event : null;
		for (let i = 0; i < events.length; i++) {
			const entry = events[i];
			if (entry.event !== event) event = null;
			slice[i] = epoch && entry.epoch != null ? withEnvelopeEpoch(entry.env, entry.epoch) : entry.env;
		}
		const frame = hoist ? wrapHoistedBatchEnvelope(slice, first.topic, event) : wrapBatchEnvelope(slice);
		return frames[index] = { frame, cache: authorization.cache() };
	};
}
