/* global WS_OPTIONS */
import { createDeliveryAuthorization } from '../utils/delivery-authorization.js';
import { recordBackpressureDrop } from '../utils/backpressure.js';
import { counters } from './state.js';

/** Prepare one worker's outbound delivery boundary with that worker's socket limits. */
export function createWorkerDeliveryBoundary(options, onArmedChange) {
	return createDeliveryAuthorization({
		maxPendingBytes: options?.maxBackpressure,
		closeOnOverflow: options?.closeOnBackpressureLimit === true,
		onArmedChange,
		onDrop(_ws, bytes) {
			counters.droppedFrames++;
			counters.droppedBytes += bytes;
			recordBackpressureDrop(counters, { byteLength: bytes });
		}
	});
}

export let deliveryAuthorizationArmed = false;
export const deliveryAuthorization = createWorkerDeliveryBoundary(
	typeof WS_OPTIONS === 'undefined' ? null : WS_OPTIONS,
	(armed) => { deliveryAuthorizationArmed = armed; }
);
