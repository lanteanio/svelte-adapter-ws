// The cooldown queue holds one entry per topic. A publish that replaces the
// topic's state from inside its own send must keep its entry, and a value
// stored while the leading send fails must still go out.

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { throttle } from '../src/plugins/throttle/server.js';

beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });

describe('throttle reentrant publish', () => {
	it('keeps the cooldown of a topic cancelled and published again inside its trailing send', () => {
		const lim = throttle(20);
		const sent = [];
		const platform = {
			publish(topic, event, data) {
				sent.push(data);
				if (data !== 'trailing') return;
				lim.cancel(topic);
				lim.publish(platform, topic, event, 'fresh');
			}
		};
		lim.publish(platform, 't', 'e', 'leading');
		lim.publish(platform, 't', 'e', 'trailing');
		vi.advanceTimersByTime(20);
		expect(sent).toEqual(['leading', 'trailing', 'fresh']);
		lim.publish(platform, 't', 'e', 'last');
		vi.advanceTimersByTime(20);
		expect(sent).toEqual(['leading', 'trailing', 'fresh', 'last']);
	});

	it('sends a value stored while the leading send throws', () => {
		const lim = throttle(20);
		const sent = [];
		const platform = {
			publish(topic, event, data) {
				sent.push(data);
				if (data !== 'leading') return;
				lim.publish(platform, topic, event, 'stored');
				throw new Error('send failed');
			}
		};
		expect(() => lim.publish(platform, 't', 'e', 'leading')).toThrow('send failed');
		vi.advanceTimersByTime(20);
		expect(sent).toEqual(['leading', 'stored']);
	});
});
