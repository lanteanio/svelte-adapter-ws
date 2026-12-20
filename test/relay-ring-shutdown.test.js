import { once } from 'node:events';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { Worker } from 'node:worker_threads';
import { beforeAll, expect, it, vi } from 'vitest';
import { READ_IDX, createRelayRingBuffer, decodeRelayFrame, RingReader, RingWriter } from '../src/runtime/relay-ring.js';
import { buildRuntime } from './helpers/build-runtime.js';

/** @type {ReturnType<typeof buildRuntime>} */
let built;
beforeAll(() => {
	built = buildRuntime({
		native: true,
		serverSource: `
			import { parentPort } from 'node:worker_threads';
			import { relayBatched } from '../handler/relay.js';
			import { fatal } from '../utils/assertions.js';
			export class Server {
				init() {
					process.on('sveltekit:shutdown', () => {
						const accepted = relayBatched([{ topic: 't', env: '{}' }], false);
						parentPort.postMessage({ type: 'cleanup', accepted });
					});
					parentPort.on('message', msg => {
						if (msg.type === 'fatal') fatal(false, 'worker.relay');
					});
				}
			}
		`
	});
	return built.cleanup;
});

it('flushes once per turn and cancels pending and late writes when the relay closes', async () => {
	const runtime = await import(pathToFileURL(path.join(built.dir, 'runtime.js')).href);
	const relay = await import(pathToFileURL(path.join(built.dir, 'handler/relay.js')).href);
	const timers = { set: vi.fn(setTimeout), setImmediate: vi.fn(setImmediate), clearImmediate: vi.fn(clearImmediate) };
	const up = createRelayRingBuffer(4096);
	const writer = new RingWriter(up);
	const close = vi.spyOn(writer, 'close');
	const write = vi.spyOn(writer, 'write');
	const seen = [];
	const reader = new RingReader(up, frame => seen.push(decodeRelayFrame(frame)));
	const events = [{ topic: 't', env: '{"data":3}' }];
	try {
		runtime.setRuntimeEnv({ timers });
		reader.start();
		relay.setRelayRingWriter(writer);
		expect(relay.batchRelay('t', '{"data":1}')).toBe(true);
		expect(relay.batchRelayCoalesced('t', 'e', 'k', '2')).toBe(true);
		expect(timers.setImmediate).toHaveBeenCalledTimes(1);
		expect(timers.set).not.toHaveBeenCalled();
		await expect.poll(() => seen).toMatchObject([
			{ type: 'publish', envelope: '{"data":1}' },
			{ type: 'publish-coalesced', json: '2' }
		]);

		expect(relay.batchRelay('t', 'pending')).toBe(true);
		expect(timers.setImmediate).toHaveBeenCalledTimes(2);
		relay.closeRelayRingWriter();
		relay.closeRelayRingWriter();
		expect(close).toHaveBeenCalledTimes(1);
		expect(writer.closed).toBe(true);
		expect(timers.clearImmediate).toHaveBeenCalledWith(timers.setImmediate.mock.results[1].value);
		expect(relay.relayBatched(events, false)).toBe(false);
		for (const commit of [false, true]) {
			expect(relay.batchRelay('t', 'late', false, 1, undefined, undefined, undefined, commit)).toBe(false);
			expect(relay.batchRelayCoalesced('t', 'e', 'k', '4', commit)).toBe(false);
		}
		expect(timers.setImmediate).toHaveBeenCalledTimes(2);
		expect(write).toHaveBeenCalledTimes(2);

		relay.setRelayRingWriter(new RingWriter(up));
		expect(relay.relayBatched(events, false)).toBe(true);
		expect(relay.batchRelay('t', '{"data":4}')).toBe(true);
		await expect.poll(() => seen.slice(2)).toMatchObject([
			{ type: 'publish-batched', events },
			{ type: 'publish', envelope: '{"data":4}' }
		]);
	} finally {
		relay.closeRelayRingWriter();
		reader.close();
		runtime.resetRuntimeEnv();
	}
});

it.each([['shutdown', 0], ['terminate', 17], ['fatal', 78]])(
	'wakes the upstream ring writer on worker %s',
	async (type, code) => {
		const up = createRelayRingBuffer(4096);
		const worker = new Worker(path.join(built.dir, 'index.js'), {
			workerData: { role: 'compute', relayRing: { up, down: createRelayRingBuffer(4096) } },
			env: { NODE_ENV: 'production' }, execArgv: [], stdout: true, stderr: true
		});
		try {
			let wake, acceptedDuringCleanup;
			worker.on('message', msg => {
				if (msg.type === 'cleanup') acceptedDuringCleanup = msg.accepted;
				if (msg.type !== 'relay-attached') return;
				// No reader drains this ring. Only RingWriter.close() wakes a
				// waiter parked at the read position (READ_IDX in relay-ring.js).
				wake = Atomics.waitAsync(new Int32Array(up), READ_IDX, 0, 5000).value;
				worker.postMessage({ type, code });
			});
			const [exit] = await once(worker, 'exit', { signal: AbortSignal.timeout(10000) });
			expect(exit).toBe(code);
			if (type === 'shutdown') expect(acceptedDuringCleanup).toBe(true);
			expect(await wake).toBe('ok');
		} finally {
			await worker.terminate();
		}
	}, 20000
);
