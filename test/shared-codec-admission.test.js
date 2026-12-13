import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { hasUWS, startRealRuntime, connectRealClient } from './helpers/real-runtime.js';
import { buildBinaryGenerationFrame, parseBinaryFrame } from '../src/runtime/wire.js';
import { binaryFrameChargeBytes } from '../src/egress.js';

it('charges the entire numbered frame with a wide topic id and generation', () => {
	const payload = new Uint8Array(10);
	for (const epoch of [0, 127, 128, 0xffffffff]) {
		const frame = buildBinaryGenerationFrame(1, 16385, 1, epoch, payload);
		expect(binaryFrameChargeBytes(payload.length, 1, false, 16385, epoch)).toBe(frame.byteLength);
	}
});

const codec = (capability, byte) => ({
	shared: true, capability, schemaVersion: 1, encode: () => Uint8Array.of(byte)
});

for (const surface of ['production', 'testing']) {
	(hasUWS ? describe : describe.skip)('shared codec admission on ' + surface, () => {
		let server, platform;
		beforeAll(async () => {
			server = surface === 'production' ? await startRealRuntime() : await createTestServer({});
			platform = surface === 'production' ? server.handler.platform : server.platform;
		}, 400000);
		afterAll(async () => {
			if (surface === 'production') await server?.stop();
			else await server?.close();
		});

		async function subscribe(topic, capability) {
			const client = await connectRealClient(server.wsUrl);
			const binary = [];
			client.ws.on('message', (bytes, isBinary) => {
				if (isBinary) binary.push(parseBinaryFrame(new Uint8Array(bytes)));
			});
			if (capability) client.send({ type: 'hello', caps: [capability] });
			client.send({ type: 'subscribe', topic, ref: 1 });
			expect(await client.waitFor(f => f?.type === 'subscribed' && f.ref === 1)).not.toBeNull();
			return { client, binary };
		}

		it.each([false, true])('uses JSON for another capability on a promoted topic, batch %s', async batch => {
			const topic = 'capability-' + batch;
			const a = codec('first:1', 10);
			const b = codec('second:1', 11);
			const first = await subscribe(topic, a.capability);
			const second = await subscribe(topic, b.capability);
			try {
				platform.publishWire(topic, 'one', 1, a);
				await expect.poll(() => first.binary.length).toBe(1);
				if (batch) platform.publishWireBatch(topic, 'two', [{ data: 2 }], b);
				else platform.publishWire(topic, 'two', 2, b);
				platform.publish(topic, 'barrier', null, { seq: false });
				for (const { client } of [first, second]) {
					expect(await client.waitFor(f => f?.event === 'barrier')).not.toBeNull();
					expect(client.frames.map(raw => {
						try { return JSON.parse(raw); } catch { return null; }
					}).filter(f => f?.event === 'two')).toEqual([
						expect.objectContaining({ topic, event: 'two', data: 2, seq: 2 })
					]);
				}
				expect(first.binary.map(f => f.payload[0])).toEqual([10]);
				expect(second.binary).toEqual([]);
			} finally {
				first.client.close();
				second.client.close();
			}
		});

		it('refuses non-JSON values before stamping when a JSON reader joins', async () => {
			const topic = 'warm-fallback';
			const wire = codec('warm:1', 7);
			const bin = await subscribe(topic, wire.capability);
			let json;
			try {
				platform.publishWire(topic, 'tick', 1, wire);
				await expect.poll(() => bin.binary.length).toBe(1);
				json = await subscribe(topic);
				expect(() => platform.publishWire(topic, 'tick', 2n, wire)).toThrow(TypeError);
				expect(() => platform.publishWireBatch(topic, 'tick', [{ data: 2 }, { data: 3n }], wire)).toThrow(TypeError);
				platform.publishWire(topic, 'tick', 4, wire);
				expect(await json.client.waitFor(f => f?.event === 'tick')).toMatchObject({ parsed: { data: 4, seq: 2 } });
				await expect.poll(() => bin.binary.map(f => f.seq)).toEqual([1, 2]);
			} finally {
				bin.client.close();
				json?.client.close();
			}
		});
	});
}
