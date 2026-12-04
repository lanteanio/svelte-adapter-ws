/* global WS_OPTIONS */
import { createDeliveryAuthorization } from '../utils/delivery-authorization.js';
import { recordBackpressureDrop } from '../utils/backpressure.js';
import { counters } from './state.js';

/** Prepare one worker's outbound delivery boundary with that worker's socket limits. */
export function createWorkerDeliveryBoundary(options) {
	return createDeliveryAuthorization({
		maxPendingBytes: options?.maxBackpressure,
		closeOnOverflow: options?.closeOnBackpressureLimit === true,
		onDrop(_ws, bytes) {
			counters.droppedFrames++;
			counters.droppedBytes += bytes;
			recordBackpressureDrop(counters, { byteLength: bytes });
		}
	});
}

export const deliveryAuthorization = createWorkerDeliveryBoundary(typeof WS_OPTIONS === 'undefined' ? null : WS_OPTIONS);
