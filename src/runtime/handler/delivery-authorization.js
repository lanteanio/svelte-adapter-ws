/* global WS_OPTIONS */
import { createDeliveryAuthorization } from '../utils/delivery-authorization.js';
import { recordBackpressureDrop } from '../utils/backpressure.js';
import { counters } from './state.js';
import { openUserData } from '../utils/socket-receiver.js';
import { createSkippedEvents } from '../utils/skipped-events.js';

/** Prepare one worker's outbound delivery boundary with that worker's socket limits. */
export function createWorkerDeliveryBoundary(options, onArmedChange, onLost) {
	const boundary = createDeliveryAuthorization({
		maxPendingBytes: options?.maxBackpressure,
		closeOnOverflow: options?.closeOnBackpressureLimit === true,
		onDrop(ws, bytes) {
			counters.droppedFrames++;
			counters.droppedBytes += bytes;
			recordBackpressureDrop(counters, { byteLength: bytes });
			onLost?.(ws);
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
	(armed) => { deliveryAuthorizationArmed = armed; },
	(ws) => skippedEvents.lost(ws, openUserData(ws))
);

/** Tells a connection that lost events to a full send buffer which topics it has to load again. */
export const skippedEvents = createSkippedEvents((ws, frame) => deliveryAuthorization.control(ws, frame));
