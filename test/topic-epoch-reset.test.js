// resetTopicEpochs() must return the read authority to the process
// generation for every topic, including topics whose override was dropped at
// the map cap. A dropped override advances a bucket in the evicted table, and
// a table that survived the reset would keep answering a derived generation,
// so a later server or test in the same process would start with resumes
// already mismatched.

import { describe, it, expect, afterEach } from 'vitest';
import {
	processEpoch,
	topicEpochValue,
	overrideTopicEpoch,
	resetTopicEpochs
} from '../src/runtime/utils/epoch.js';

afterEach(() => resetTopicEpochs());

describe('topic epoch reset', () => {
	it('forgets dropped overrides along with live ones', () => {
		overrideTopicEpoch('dropped', 77);
		for (let i = 0; i < 4096; i++) overrideTopicEpoch('fill-' + i, i);
		const before = topicEpochValue('dropped');
		expect(before, 'the dropped override no longer answers').not.toBe(77);
		expect(before, 'a dropped override never falls back to the process generation').not.toBe(processEpoch());

		resetTopicEpochs();

		expect(topicEpochValue('dropped')).toBe(processEpoch());
		expect(topicEpochValue('fill-0')).toBe(processEpoch());
		expect(topicEpochValue('fill-4095')).toBe(processEpoch());
	});
});
