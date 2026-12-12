import { isUtf8 } from 'node:buffer';

// Buffer.from(view) converts elements rather than bytes on wider typed arrays
// and silently drops a DataView. Preserve the exact visible byte range.
export function socketPayload(message) {
	if (typeof message === 'string') return message;
	if (message instanceof Uint8Array) return Buffer.from(message);
	if (ArrayBuffer.isView(message)) {
		return Buffer.from(new Uint8Array(message.buffer, message.byteOffset, message.byteLength));
	}
	return Buffer.from(message);
}

// Stored topics are strings. Compare their UTF-8 bytes exactly, including a
// leading BOM. Invalid bytes cannot match even a literal replacement character.
const topicDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export function socketTopic(topic) {
	if (typeof topic === 'string') return topic;
	try {
		return topicDecoder.decode(topic);
	} catch {
		return undefined;
	}
}

export function pingPayload(message = '') {
	if (sizeOf(message) > 125) throw new RangeError('A WebSocket ping can carry at most 125 bytes');
	return socketPayload(message);
}

function sizeOf(message) {
	return typeof message === 'string' ? Buffer.byteLength(message) : message.byteLength;
}

// Keep unfinished messages separate from platform publishes. Sending fin:false
// directly would turn the next independent ws.send into a continuation frame.
// Allocate only on first use and grow geometrically, with a byte ceiling even
// for an application sending an unbounded stream of tiny fragments.
const partial = new WeakMap();

export function beginFragments(socket, message, binary, compress, limit) {
	partial.delete(socket);
	const state = { binary, compress, limit, data: Buffer.alloc(0), length: 0 };
	partial.set(socket, state);
	return append(socket, message, false);
}

function append(socket, message, last) {
	const state = partial.get(socket);
	if (!state) throw new TypeError('Call sendFirstFragment before sending a continuation');
	const { data, limit, length } = state;
	if (last) partial.delete(socket);
	if (data === null) return 2;
	const bytes = typeof message === 'string' ? message : ArrayBuffer.isView(message)
		? new Uint8Array(message.buffer, message.byteOffset, message.byteLength)
		: new Uint8Array(message);
	const end = length + sizeOf(bytes);
	if (socket.getBufferedAmount() >= limit || end > limit) {
		state.data = null;
		return 2;
	}
	if (end > data.length) {
		state.data = Buffer.alloc(Math.min(limit, Math.max(end, 64, data.length * 2)));
		data.copy(state.data, 0, 0, length);
	}
	if (typeof bytes === 'string') state.data.write(bytes, length);
	else state.data.set(bytes, length);
	state.length = end;
	if (!last) return 1;
	const payload = state.data.subarray(0, end);
	if (!state.binary && !isUtf8(payload)) throw new TypeError('A text message must contain valid UTF-8');
	return socket.send(payload, state.binary, state.compress);
}

export function sendFragment(message) {
	return append(this, message, false);
}

export function sendLastFragment(message) {
	return append(this, message, true);
}
