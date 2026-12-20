import { expect, it } from 'vitest';
import { ENVELOPE_CACHE_MAX, clearEnvelopePrefixCache, envelopePrefix } from '../src/runtime/handler/envelope-cache.js';
import { batchRelay, closeRelayRingWriter, setRelayRingWriter } from '../src/runtime/handler/relay.js';
import {
	RingReader, RingWriter, WRITE_IDX, appendRelayTrace, createRelayRingBuffer, decodeRelayFrame,
	encodePublishBatchedFrame, encodePublishCoalescedFrame, encodePublishFrame
} from '../src/runtime/relay-ring.js';

it('keeps a full trace separate from payload bytes in each frame type', () => {
	const traceContext = {
		traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
		tracestate: 'a=' + 'x'.repeat(256) + ',b=' + 'y'.repeat(251)
	};
	const data = 'z'.repeat(65300);
	const envelope = JSON.stringify({ data });
	for (const plain of [
		encodePublishFrame('t', envelope, true, 9, 'v1', 'e', data, 3, 5, 100, 2, 4),
		encodePublishBatchedFrame([{ topic: 't', env: envelope }], false),
		encodePublishCoalescedFrame('t', 'e', 'k', envelope)
	]) {
		const frame = appendRelayTrace(plain, traceContext);
		expect(frame.length).toBe(plain.length + 567);
		expect(new DataView(frame.buffer, frame.byteOffset).getUint32(0, true)).toBe(frame.length - 4);
		expect(Buffer.from(frame.subarray(4, plain.length)).equals(plain.subarray(4))).toBe(true);
		expect(decodeRelayFrame(plain)).not.toHaveProperty('traceContext');
		expect(decodeRelayFrame(frame)).toEqual({ ...decodeRelayFrame(plain), traceContext });
		const long = { ...traceContext, tracestate: traceContext.tracestate + 'x' };
		expect(decodeRelayFrame(appendRelayTrace(plain, long))).not.toHaveProperty('traceContext');
	}
});

it.each([0, 0xffffffff])('keeps replay epoch %i distinct from the stream generation', (epoch) => {
	const frame = encodePublishFrame('feed', '{}', false, 5, 'cap', 'tick', 3, 11, 12, 13, 14, epoch);
	expect(frame[5] & 0xc0).toBe(0xc0);
	expect(decodeRelayFrame(frame)).toMatchObject({
		type: 'publish', topic: 'feed', seq: 5, origin: 11, ord: 12, birth: 13,
		generation: 14, epoch, capability: 'cap', event: 'tick', data: 3
	});
});

it('carries one wire value across many refills even when its prefix was never cached', async () => {
	const sab = createRelayRingBuffer(16 * 1024);
	const received = [];
	const partials = new Set();
	let refills = 0;
	const reader = new RingReader(sab, (frame) => {
		received.push({ message: decodeRelayFrame(frame), buffer: frame.buffer, bytes: frame.byteLength });
	}, {
		onDrainEnd() {
			if (reader._partial) {
				partials.add(reader._partial.buffer);
				refills++;
			}
		}
	});
	clearEnvelopePrefixCache();
	setRelayRingWriter(new RingWriter(sab));
	reader.start();
	try {
		for (let i = 0; i < ENVELOPE_CACHE_MAX; i++) envelopePrefix('room:' + i, 'move');
		const value = 'a'.repeat(512 * 1024) + ':end';
		let calls = 0;
		const data = { toJSON() { calls++; return value; } };
		const text = envelopePrefix('room', 'move') + JSON.stringify(data) + ',"seq":1}';
		expect(batchRelay('room', text, false, 1, 'demo:1', 'move', data, true)).toBe(true);
		// A caller supplying a separate value must still retain it across the spill.
		expect(batchRelay('room', '{}', false, 2, 'demo:1', 'move', { raw: true }, true)).toBe(true);
		await expect.poll(() => received.length).toBe(2);

		expect(calls).toBe(1);
		const [first, second] = received;
		expect(first.message.data).toBe(value);
		expect(first.bytes).toBeLessThan(Buffer.byteLength(text) + 128);
		expect(refills).toBeGreaterThan(30);
		expect(partials.size).toBe(1);
		expect(partials.has(first.buffer)).toBe(true);
		expect(first.buffer.byteLength).toBe(first.bytes);
		expect(second.message.data).toEqual({ raw: true });
	} finally {
		closeRelayRingWriter();
		setRelayRingWriter(null);
		reader.close();
		clearEnvelopePrefixCache();
	}
});

it('forwards a complete run with one wake and leaves an active peer alone', async () => {
	const up = createRelayRingBuffer(8192);
	const down = createRelayRingBuffer(8192);
	const source = new RingWriter(up);
	const target = new RingWriter(down);
	const wakes = [];
	const seen = [];
	const forward = new RingReader(up, (frames) => {
		target.writeFrames(frames);
		wakes.push(target.flushNotify());
	}, { batchFrames: true });
	const peer = new RingReader(down, (frame) => {
		seen.push(decodeRelayFrame(frame).seq);
		if (seen.length !== 1) return;
		// Observe the write word while the peer drains. An unconditional
		// notify would wake this waiter even though the peer is active.
		const i32 = new Int32Array(down);
		Atomics.waitAsync(i32, WRITE_IDX, Atomics.load(i32, WRITE_IDX), 2000);
		target.write(encodePublishFrame('room', '{}', false, 20));
		wakes.push(target.flushNotify(), Atomics.notify(i32, WRITE_IDX));
	});
	peer.start();
	forward.start();
	try {
		for (let i = 0; i < 20; i++) source.write(encodePublishFrame('room', '{}', false, i));
		source.notify();
		await expect.poll(() => seen.length).toBe(21);
		expect(seen).toEqual(Array.from({ length: 21 }, (_, i) => i));
		expect(wakes).toEqual([1, 0, 1]);
	} finally {
		peer.close();
		forward.close();
		target.close();
		source.close();
	}
});
