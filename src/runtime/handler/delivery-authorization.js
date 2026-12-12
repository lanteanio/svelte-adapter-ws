/* global WS_OPTIONS */
import { createDeliveryAuthorization } from '../utils/delivery-authorization.js';
import { recordBackpressureDrop } from '../utils/backpressure.js';
import { counters } from './state.js';

/** Prepare one worker's outbound delivery boundary with that worker's socket limits. */
export function createWorkerDeliveryBoundary(options, onArmedChange) {
	const boundary = createDeliveryAuthorization({
		maxPendingBytes: options?.maxBackpressure,
		closeOnOverflow: options?.closeOnBackpressureLimit === true,
		onDrop(_ws, bytes) {
			counters.droppedFrames++;
			counters.droppedBytes += bytes;
			recordBackpressureDrop(counters, { byteLength: bytes });
		}
	});
	if (!onArmedChange) return boundary;
	// Cache the worker's flag for direct fan-out without changing the
	// shared queue. Only a successful configuration reaches the callback.
	return Object.freeze(Object.create(boundary, {
		configure: { value(callback, options) {
			boundary.configure(callback, options);
			onArmedChange(boundary.armed);
		} },
		reset: { value() {
			boundary.reset();
			onArmedChange(boundary.armed);
		} }
	}));
}

export let deliveryAuthorizationArmed = false;
export const deliveryAuthorization = createWorkerDeliveryBoundary(
	typeof WS_OPTIONS === 'undefined' ? null : WS_OPTIONS,
	(armed) => { deliveryAuthorizationArmed = armed; }
);
