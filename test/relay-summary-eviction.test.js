import { expect, it } from 'vitest';
import { createRelayCodecReporter } from '../src/runtime/utils/relay-codec-report.js';

it('reports pending failures even after a codec leaves the lookup table', () => {
	const timers = [];
	const events = [];
	const report = createRelayCodecReporter({
		monotonicNow: () => 0,
		setTimer: fn => timers.push(fn),
		emit: event => events.push(event)
	});
	for (let i = 0; i < 1025; i++) {
		const capability = 'codec:' + i;
		report(capability, 'encode-threw', 'room', () => 1);
		report(capability, 'encode-threw', 'room', () => 1);
	}
	for (const fire of timers.splice(0)) fire();
	expect(events).toHaveLength(2050);
	expect(events.filter(event => event.capability === 'codec:0').map(event => event.repeated)).toEqual([0, 1]);
	report.dispose();
});
