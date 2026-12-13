import { wrapBatchEnvelope } from '../utils/epoch.js';
import { BATCH_HOIST_CAP, wrapHoistedBatchEnvelope } from '../wire.js';
import { wireEnvelope } from './wire-envelope.js';

// Compute each representation at most once per operation. Authorization
// caches belong to exact payloads, including the two forms of topic hoist.
export function batchEnvelopeFor(events, sameTopic, createCache) {
	const frames = [];
	const first = events[0];
	return (caps) => {
		const hoist = sameTopic && caps?.has(BATCH_HOIST_CAP);
		const index = hoist ? 1 : 0;
		if (frames[index]) return frames[index];
		const slice = new Array(events.length);
		let event = hoist && typeof first.event === 'string' ? first.event : null;
		for (let i = 0; i < events.length; i++) {
			const entry = events[i];
			if (entry.event !== event) event = null;
			slice[i] = wireEnvelope(entry.env, entry.epoch);
		}
		const frame = hoist ? wrapHoistedBatchEnvelope(slice, first.topic, event) : wrapBatchEnvelope(slice);
		return frames[index] = { frame, cache: createCache() };
	};
}
