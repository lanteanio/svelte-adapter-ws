// The egress account charges what subscribers receive. A numbered JSON frame
// carries its topic generation, so those bytes belong to the charge on every
// lane, and before the next admission reads the window.

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { createTestServer } from '../src/testing.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

const capability = 'meter.epoch:1';
const epoch = 123456;
const wire = { capability, schemaVersion: 1, encode: () => Uint8Array.of(42) };
const declining = { ...wire, encode: () => null };
const shared = { ...wire, shared: true };
const stateful = { ...wire, state: { onAttach: () => ({}) } };
const refusing = { ...stateful, canEncode: () => false, encode: () => null };

// Outside ASCII, so a charge in UTF-16 units does not pass for bytes.
const data = { text: 'gr\u00fc\u00dfe' };
const stamped = { epoch, relay: false };
const two = [{ data }, { data }];

const LANES = {
	publish: (p, t) => p.publish(t, 'e', data, stamped),
	'publish with jitter': (p, t) => p.publish(t, 'e', data, { ...stamped, jitterMs: 5 }),
	'publish without a seq': (p, t) => p.publish(t, 'e', data, { relay: false, seq: false }),
	batch: (p, t) => p.batch([{ topic: t, event: 'e', data, options: stamped }, { topic: t, event: 'e', data, options: stamped }]),
	'publishBatched per event': (p, t) => p.publishBatched([{ topic: t, event: 'e', data, options: stamped }, { topic: t, event: 'e', data, options: stamped }]),
	game: (p, t) => p.publishGame(null, t, 'e', data),
	'publishWire without a capable reader': (p, t) => p.publishWire(t, 'e', data, { ...wire, capability: 'meter.nobody:1' }, stamped),
	'publishWire declined': (p, t) => p.publishWire(t, 'e', data, declining, stamped),
	'publishWire stateful': (p, t) => p.publishWire(t, 'e', data, stateful, stamped),
	'publishWire stateful declined': (p, t) => p.publishWire(t, 'e', data, refusing, stamped),
	'publishWireBatch stateless': (p, t) => p.publishWireBatch(t, 'e', two, declining, stamped),
	'publishWireBatch stateful': (p, t) => p.publishWireBatch(t, 'e', two, stateful, stamped),
	'publishWireBatch stateful declined': (p, t) => p.publishWireBatch(t, 'e', two, refusing, stamped)
};

for (const surface of ['production', 'createTestServer']) {
	describe('numbered JSON egress on ' + surface, () => {
		let platform, url, runtime, payload, charged;
		let serial = 0;
		const clients = [];
		const egress = { windowMs: 600000, topic: { bytes: 400 } };
		beforeAll(async () => {
			if (surface === 'production') {
				payload = buildRuntime({
					replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, egress }) },
					wsHandlerSource: 'export function message() {}',
					native: true
				});
				runtime = await bootRuntime(payload);
				platform = runtime.handler.platform;
				url = 'ws://127.0.0.1:' + runtime.port + '/ws';
				const { counters } = await import(pathToFileURL(path.join(payload.dir, 'handler', 'state.js')).href);
				charged = () => counters.egressBytesWindow;
			} else {
				runtime = await createTestServer({ egress });
				platform = runtime.platform;
				url = runtime.wsUrl;
				charged = () => platform.pressure.egress.bytes;
			}
		});
		afterAll(async () => {
			for (const client of clients) client.close();
			await runtime?.close();
			payload?.cleanup();
		});

		async function subscribe(topic, caps = []) {
			const client = await connectRealClient(url);
			clients.push(client);
			client.binary = [];
			client.ws.on('message', (bytes, binary) => { if (binary) client.binary.push(bytes); });
			if (caps.length) client.send({ type: 'hello', caps });
			client.send({ type: 'subscribe', topic, ref: 1 });
			expect(await client.waitFor((f) => f?.type === 'subscribed' && f.ref === 1, 2000)).not.toBeNull();
			return client;
		}

		/** Run one publish call and return what it charged. */
		function charge(call) {
			const before = charged();
			call();
			return charged() - before;
		}

		/** Every JSON topic frame the client received so far, once they arrived. */
		async function received(client, count) {
			const read = () => client.frames.filter((raw) => raw.startsWith('{"topic":') && raw.includes('"event":"e"'));
			await expect.poll(() => read().length).toBe(count);
			return read();
		}

		function policySuite() {
			it.each(Object.keys(LANES))('%s charges the bytes its readers receive', async (lane) => {
				const topic = 'lane-' + ++serial;
				const readers = [await subscribe(topic), await subscribe(topic)];
				// Somebody on the server decodes the codec, so the wire lanes leave
				// their plain JSON path. Not on this topic: every reader here is JSON.
				if (/declined|stateful/.test(lane)) await subscribe('elsewhere', [capability]);
				const bytes = charge(() => LANES[lane](platform, topic));
				const count = /batch/i.test(lane) ? 2 : 1;
				let wireBytes = 0;
				for (const reader of readers) {
					for (const raw of await received(reader, count)) {
						const frame = JSON.parse(raw);
						if (lane === 'publish without a seq') expect(frame).not.toHaveProperty('epoch');
						else expect(frame.epoch).toBe(lane === 'game' ? platform.topicEpoch(topic) : epoch);
						expect(raw.split('"epoch"')).toHaveLength(lane === 'publish without a seq' ? 1 : 2);
						wireBytes += Buffer.byteLength(raw);
					}
				}
				expect(bytes).toBe(wireBytes);
			});

			it('publishBatched in one frame charges each event without the shared wrapper', async () => {
				const topic = 'lane-' + ++serial;
				const reader = await subscribe(topic, ['batch']);
				const entry = { topic, event: 'e', data, options: stamped };
				const bytes = charge(() => platform.publishBatched([entry, entry]));
				const frame = await reader.waitFor((f) => f?.type === 'batch', 2000);
				expect(frame.parsed.events.map((e) => e.epoch)).toEqual([epoch, epoch]);
				expect(bytes).toBe(Buffer.byteLength(frame.raw) - '{"type":"batch","events":[,]}'.length);
			});

			it('a shared topic charges the binary cohort its frame and the JSON cohort its envelope', async () => {
				const topic = 'lane-' + ++serial;
				const json = await subscribe(topic);
				const binary = await subscribe(topic, [capability]);
				const bytes = charge(() => platform.publishWire(topic, 'e', data, shared, stamped));
				const [raw] = await received(json, 1);
				await expect.poll(() => binary.binary.length).toBe(1);
				expect(JSON.parse(raw).epoch).toBe(epoch);
				expect(bytes).toBe(Buffer.byteLength(raw) + binary.binary[0].length);
			});

			it('a received frame carries its generation and charges nothing', async () => {
				const topic = 'lane-' + ++serial;
				const reader = await subscribe(topic);
				expect(charge(() => platform.deliverReceived(topic, 'e', data, { seq: 9, epoch }))).toBe(0);
				expect(charge(() => platform.deliverReceived(topic, 'e', data, { seq: 10, epoch, wire: declining }))).toBe(0);
				const frames = (await received(reader, 2)).map((raw) => JSON.parse(raw));
				expect(frames).toEqual([9, 10].map((seq) => ({ topic, event: 'e', data, seq, epoch })));
			});
		}

		it('refuses the publish after the one whose generation crossed the ceiling', async () => {
			const topic = 'ceiling';
			const reader = await subscribe(topic);
			const size = (epochOption) => Buffer.byteLength(JSON.stringify({ topic, event: 'e', data: '', seq: 1, epoch: epochOption }));
			// Short of the ceiling by less than the generation's own bytes.
			const fill = 'x'.repeat(400 - size(epoch));
			expect(platform.publish(topic, 'e', fill, stamped)).toBe(true);
			expect(platform.publish(topic, 'e', 1, stamped)).toBe(false);
			expect((await received(reader, 1))[0]).toHaveLength(400);
		});

		describe('without a delivery policy', policySuite);

		describe('with a delivery policy', () => {
			beforeAll(() => { platform.authorizeDelivery(() => true); });
			policySuite();
		});
	});
}
