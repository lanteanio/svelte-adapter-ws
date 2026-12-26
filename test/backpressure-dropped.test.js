import { readFileSync } from 'node:fs';
import * as acorn from 'acorn';
import { describe, expect, it } from 'vitest';
import {
	recordBackpressureDrop,
	takeBackpressureDropWindow
} from '../src/runtime/utils/backpressure.js';
import { SIGNALS_BY_NAME } from '../src/observability.js';

function walk(node, visit) {
	if (node === null || typeof node !== 'object') return;
	visit(node);
	for (const value of Object.values(node)) {
		if (Array.isArray(value)) {
			for (const child of value) walk(child, visit);
		} else {
			walk(value, visit);
		}
	}
}

function propertyName(property) {
	if (property.type !== 'Property') return null;
	if (property.computed) return null;
	if (property.key.type === 'Identifier') return property.key.name;
	if (property.key.type === 'Literal') return property.key.value;
	return null;
}

const statements = (source, block) => block.body.map(({ start, end }) => source.slice(start, end));

describe('exact native backpressure drop telemetry', () => {
	it('counts every callback and payload byte, then resets the window atomically', () => {
		const window = { droppedFramesWindow: 0, droppedBytesWindow: 0 };
		recordBackpressureDrop(window, new ArrayBuffer(7));
		recordBackpressureDrop(window, new ArrayBuffer(19));
		recordBackpressureDrop(window, new ArrayBuffer(0));

		expect(takeBackpressureDropWindow(window)).toEqual({
			droppedFrames: 3,
			droppedBytes: 26
		});
		expect(window).toEqual({ droppedFramesWindow: 0, droppedBytesWindow: 0 });
		expect(takeBackpressureDropWindow(window)).toEqual({
			droppedFrames: 0,
			droppedBytes: 0
		});
	});

	it('declares cumulative worker-summed frame and byte counters', () => {
		expect(SIGNALS_BY_NAME.get('ws_dropped_frames_total')).toMatchObject({
			type: 'counter', labels: [], unit: null, scope: 'worker', aggregate: 'sum'
		});
		expect(SIGNALS_BY_NAME.get('ws_dropped_bytes_total')).toMatchObject({
			type: 'counter', labels: [], unit: 'bytes', scope: 'worker', aggregate: 'sum'
		});
	});
});
