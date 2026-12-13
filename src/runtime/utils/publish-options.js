import { isProxy } from 'node:util/types';
import { assertStampableSeq, readCommitHook } from './epoch.js';
import { resolvePublishEpoch } from '../replay-generation.js';

/** Check unregistered receivers without running a send getter ahead of delivery. */
export function assertSendSocket(ws) {
	if (ws !== null && (typeof ws === 'object' || typeof ws === 'function')) {
		for (let source = ws; source !== null; source = Object.getPrototypeOf(source)) {
			// A proxy may synthesize send or be revoked after a close.
			if (isProxy(source)) return;
			const send = Object.getOwnPropertyDescriptor(source, 'send');
			if (!send) continue;
			// A getter can throw for a closed socket. Leave it to the guarded write.
			if (typeof send.value === 'function' || typeof send.get === 'function') return;
			break;
		}
	}
	throw new TypeError('platform.send requires ws to be a WebSocket with a send method. Pass the socket received by your open or message hook.');
}

export function assertSendFilter(filter) {
	if (typeof filter !== 'function') {
		throw new TypeError('platform.sendTo requires filter to be a synchronous function. Pass a function that returns true for each userData value that should receive the message.');
	}
}

function snapshotOptions(o, method, assertAuthority) {
	const snap = o == null
		? o
		: { seq: o.seq, epoch: resolvePublishEpoch(o.epoch), relay: o.relay, compress: o.compress, jitterMs: o.jitterMs, onCommit: readCommitHook(o, method) };
	assertAuthority?.(snap);
	assertStampableSeq(snap?.seq);
	return snap;
}

/**
 * Check every destination before publishing a prefix. Read the array and names
 * once, but leave data on the original entry for the delivery loop so an
 * invalid sequence still rejects the batch before reading any payload.
 * @param {any[]} messages
 * @param {any} options
 * @param {Function} [assertAuthority]
 */
export function snapshotBatchSlots(messages, options, assertAuthority) {
	if (!Array.isArray(messages)) {
		throw new TypeError('platform.batch requires messages to be an array. Wrap even one message in [{ topic, event, data }].');
	}
	const length = messages.length;
	// Four adjacent slots per message hold the pinned destination, original
	// payload owner and options. Validate every name before reading options.
	// A sparse array can have a legitimate length that cannot be quadrupled.
	// Grow on demand in that case so a hole still names its message index.
	const slots = length <= 0x3fffffff ? new Array(length * 4) : [];
	for (let i = 0, at = 0; i < length; i++, at += 4) {
		const message = messages[i];
		const topic = message?.topic;
		const event = message?.event;
		if (typeof topic !== 'string' || typeof event !== 'string') {
			throw new TypeError('platform.batch requires messages[' + i + '] to have string topic and event fields. Pass an object such as { topic, event, data } at that index.');
		}
		slots[at] = topic;
		slots[at + 1] = event;
		slots[at + 2] = message;
	}
	const onCommit = readCommitHook(options, 'batch');
	for (let at = 0; at < slots.length; at += 4) {
		slots[at + 3] = snapshotOptions(slots[at + 2].options, 'batch', assertAuthority);
	}
	return { slots, onCommit };
}

/** The development and test surfaces consume the same snapshot as records. */
export function snapshotBatchEntries(messages, options, assertAuthority) {
	const { slots, onCommit } = snapshotBatchSlots(messages, options, assertAuthority);
	const entries = new Array(slots.length / 4);
	for (let i = 0, at = 0; i < entries.length; i++, at += 4) {
		entries[i] = { topic: slots[at], event: slots[at + 1], message: slots[at + 2], options: slots[at + 3] };
	}
	return { entries, onCommit };
}

/**
 * Capture each entry's options before serialization, policy callbacks or delivery
 * can change a later entry. Read inherited option getters exactly once.
 * @param {Array<{ options?: { seq?: any, epoch?: number | null, relay?: boolean, compress?: boolean, jitterMs?: number, onCommit?: Function } }>} messages
 */
export function snapshotBatchOptions(messages, method = 'batch') {
	const snapshots = new Array(messages.length);
	for (let i = 0; i < messages.length; i++) {
		snapshots[i] = snapshotOptions(messages[i].options, method, undefined);
	}
	return snapshots;
}
