import { describe, expect, it } from 'vitest';
import { decodePresence, encodePresence } from '../src/plugins/presence/codec.js';

describe('presence field updates preserve JSON text', () => {
	it.each(['\ud83d', '\udd2c'])('falls back for a split surrogate in a field or key (%j)', half => {
		for (const fields of [{ name: half }, { nested: [{ [half]: 1, '\ufffd': 2 }] }]) {
			const data = { joins: { b: { id: 'b' } }, leaves: {}, updates: { a: fields } };
			expect(encodePresence('diff', data)).toBeNull();
		}
	});

	it.runIf(typeof JSON.rawJSON === 'function')('recognizes escaped uppercase surrogate code units in raw JSON', () => {
		const updates = { a: { label: JSON.rawJSON('"\\uD83D"') } };
		expect(encodePresence('diff', { joins: {}, leaves: {}, updates })).toBeNull();
	});

	it('preserves complete pairs, replacement characters and literal escapes on the binary lane', () => {
		const fields = { '\ud83d\udd2c': 1, '\ufffd': 2, label: '\\ud83d' };
		const data = { joins: {}, leaves: {}, updates: { a: fields } };
		const payload = encodePresence('diff', data);
		expect(payload).not.toBeNull();
		expect(decodePresence(payload)).toEqual({ event: 'diff', data });
	});
});
