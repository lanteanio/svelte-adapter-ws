import { describe, expect, it } from 'vitest';
import { completeSerializedEnvelope } from '../src/runtime/utils/epoch.js';

describe('completeSerializedEnvelope', () => {
	it('preserves immediate, positive, and bounded jitter windows with and without a sequence', () => {
		const cases = [
			[undefined, '}'],
			[null, '}'],
			[0, '}'],
			[-1, '}'],
			[Number.NaN, '}'],
			['5', '}'],
			[false, '}'],
			[0.5, ',"j":0.5}'],
			[12.5, ',"j":12.5}'],
			[60000, ',"j":60000}'],
			[60001, ',"j":60000}'],
			[Number.POSITIVE_INFINITY, ',"j":60000}']
		];
		for (const [jitter, tail] of cases) {
			expect(completeSerializedEnvelope('{"data":1', null, jitter), String(jitter))
				.toBe('{"data":1' + tail);
			expect(completeSerializedEnvelope('{"data":1', 9, jitter), String(jitter))
				.toBe('{"data":1,"seq":9' + tail);
		}
	});
});
