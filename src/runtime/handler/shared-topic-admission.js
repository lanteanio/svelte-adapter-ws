import { sharedTopicAvailable } from './shared-wire-id.js';

/** Only new admissions may rotate the registry. */
export function admitSharedTopic(topics, topic, subscribers, refs, reportFull, capability) {
	const entry = topics.get(topic);
	if (entry) return entry.capability === capability;
	if (subscribers.numSubscribers(topic) === 0) return false;
	if (sharedTopicAvailable(topics, topic, subscribers, refs)) return true;
	reportFull(topics.size);
	return false;
}
