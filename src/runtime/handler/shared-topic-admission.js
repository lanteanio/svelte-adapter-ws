import { MAX_SHARED_TOPICS, sharedTopicAvailable } from './shared-wire-id.js';

/** Check a new cohort before enrollment. Under pressure, keep occupied topics at the tail. */
export function admitSharedTopic(topics, topic, subscribers, refs, reportFull) {
	const capability = topics.get(topic);
	if (capability !== undefined) {
		if (topics.size >= MAX_SHARED_TOPICS && (refs(topic) > 0 || subscribers.numSubscribers(topic) > 0)) {
			topics.delete(topic);
			topics.set(topic, capability);
		}
		return true;
	}
	if (subscribers.numSubscribers(topic) === 0) return false;
	if (sharedTopicAvailable(topics, topic, subscribers, refs)) return true;
	reportFull(topics.size);
	return false;
}
