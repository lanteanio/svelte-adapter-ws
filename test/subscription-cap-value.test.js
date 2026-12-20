import { describe, expect, it } from 'vitest';
import { MAX_SUBSCRIPTIONS_PER_CONNECTION } from '../src/runtime/utils/caps.js';
import { exceedsSubscriptionCap } from '../src/runtime/utils/subscribe-policy.js';

describe('the subscriptions-per-connection ceiling', () => {
	it('is 65,536 across adapters', () => {
		expect(MAX_SUBSCRIPTIONS_PER_CONNECTION).toBe(65_536);
	});

	it('admits the 65,536th subscription and refuses the 65,537th, with nothing held lost', () => {
		const max = MAX_SUBSCRIPTIONS_PER_CONNECTION;
		// A new topic on a connection one short of the cap lands; one at the
		// cap is refused; a topic the connection already holds is never
		// counted against it.
		expect(exceedsSubscriptionCap({ held: false, size: max - 1, max })).toBe(false);
		expect(exceedsSubscriptionCap({ held: false, size: max, max })).toBe(true);
		expect(exceedsSubscriptionCap({ held: true, size: max, max })).toBe(false);
	});
});
