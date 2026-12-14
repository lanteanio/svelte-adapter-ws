import { wrapBatchEnvelopes } from '../utils/epoch.js';
import { BATCH_HOIST_CAP } from '../wire.js';

// Compute each representation at most once per operation. Authorization
// caches belong to exact payloads, including the two forms of topic hoist.
// Every representation is split at the 1 MiB wire budget so no batch frame
// exceeds the default maxPayloadLength.
export function batchEnvelopeFor(events, sameTopic, createCache) {
	const cached = [];
	const first = events[0];
	return (caps) => {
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
