// A wire publish builds the JSON form of its value when somebody needs it: a
// JSON reader of the topic, a relay to other workers or a resuming client.
// Counted through toJSON, so a second serialization shows as well.

import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { observeSubscriptionRemovals } from '../src/subscriptions.js';
import { startWireSurface, inRelayingWorker } from './helpers/wire-lanes.js';

const capability = 'json.form:1';
const encode = () => Uint8Array.of(7);
const stateless = { capability, schemaVersion: 1, encode };
const shared = { ...stateless, shared: true };
const state = { onAttach: () => ({}) };
const stateful = { ...stateless, state };
const declining = { ...stateful, canEncode: () => false, encode: () => null };

/** Ends the connection below the socket, so its close hook has still to come. */
const closeTransport = (ws) => ws._raw.terminate();

for (const surface of ['production', 'createTestServer']) {
	describe('JSON form of a wire publish on ' + surface, () => {
		let server;
		let serial = 0;
		beforeAll(async () => { server = await startWireSurface(surface); });
		afterEach(() => server.disconnect());
		afterAll(() => server?.stop());
		const topicName = () => 'json-form-' + ++serial;

		/** Serializations per entry of one publish, or of a batch of two. */
		function count(topic, wire, batch, options) {
			let calls = 0;
			const value = Object.defineProperty({ x: 1 }, 'toJSON', { value() { calls++; return { x: 1 }; } });
			if (batch) server.platform.publishWireBatch(topic, 'e', [{ data: value }, { data: value }], wire, options);
			else server.platform.publishWire(topic, 'e', value, wire, options);
			return batch ? calls / 2 : calls;
		}

		describe.each([false, true])('batch %s', (batch) => {
			it('is not built for a shared topic with binary readers, from the first publish on', async () => {
				const topic = topicName();
				await server.connect([topic], [capability]);
				await server.connect(['elsewhere']);
				expect([count(topic, shared, batch), count(topic, shared, batch)]).toEqual([0, 0]);
			});

			it.each([['shared', shared], ['per-connection', stateless]])('is not built for an empty topic, %s', async (name, wire) => {
				const topic = topicName();
				await server.connect(['elsewhere'], [capability]);
				await server.connect(['elsewhere']);
				expect([count(topic, wire, batch), count(topic, wire, batch)]).toEqual([0, 0]);
				const reader = await server.connect([topic], [capability]);
				count(topic, wire, batch);
				const live = server.sockets().length;
				reader.close();
				await expect.poll(() => server.sockets().length).toBe(live - 1);
				expect(count(topic, wire, batch)).toBe(0);
			});

			it.each([['shared', shared], ['per-connection', stateless]])('is not built for an empty topic when an excluding publish meets no binary client, %s', async (name, wire) => {
				const sender = await server.connect(['elsewhere']);
				expect(count(topicName(), wire, batch, { excludeWs: sender.socket })).toBe(0);
			});

			it.each([['shared', shared], ['per-connection', stateless]])('is built once for the JSON readers an excluding publish leaves, %s', async (name, wire) => {
				const topic = topicName();
				const sender = await server.connect([topic]);
				const reader = await server.connect([topic]);
				expect(count(topic, wire, batch, { excludeWs: sender.socket })).toBe(1);
				const events = (client) => client.frames.filter((raw) => raw.includes('"event":"e"'));
				await expect.poll(() => events(reader).length).toBe(batch ? 2 : 1);
				expect(events(sender)).toHaveLength(0);
			});

			it('is not built when a shared publish excludes its sender and every reader is binary', async () => {
				const topic = topicName();
				const sender = await server.connect([topic], [capability]);
				const reader = await server.connect([topic], [capability]);
				await server.connect(['elsewhere']);
				count(topic, shared, batch);
				expect(count(topic, shared, batch, { excludeWs: sender.socket })).toBe(0);
				await expect.poll(() => reader.binary.length).toBe(batch ? 4 : 2);
				expect(sender.binary).toHaveLength(batch ? 2 : 1);
			});

			it('is built once when a shared excluding publish walks a poisoned subscriber', async () => {
				const topic = topicName();
				const sender = await server.connect([topic], [capability]);
				const reader = await server.connect([topic], [capability]);
				// Promote the shared topic first, then poison reader for the capability
				// via a backpressure drop on a stateful send.
				expect(count(topic, shared, batch)).toBe(0);
				const send = reader.socket.send;
				reader.socket.send = () => 2;
				try {
					expect(server.platform.sendWire(reader.socket, topic, 'poison', 1, stateful)).toBe(2);
				} finally {
					reader.socket.send = send;
				}
				expect(count(topic, shared, batch, { excludeWs: sender.socket })).toBe(1);
				await expect.poll(() => reader.frames.filter((raw) => raw.includes('"event":"e"')).length).toBe(batch ? 2 : 1);
				const publish = (data) => batch
					? server.platform.publishWireBatch(topic, 'e', [{ data: 1 }, { data }], shared, { excludeWs: sender.socket })
					: server.platform.publishWire(topic, 'e', data, shared, { excludeWs: sender.socket });
				expect(() => publish(1n)).toThrow(TypeError);
			});

			it('refuses a value without a JSON form while a JSON reader remains beside the excluded sender', async () => {
				const topic = topicName();
				const sender = await server.connect([topic]);
				const reader = await server.connect([topic]);
				await server.connect([topic], [capability]);
				expect(count(topic, shared, batch)).toBe(1);
				const publish = (data) => batch
					? server.platform.publishWireBatch(topic, 'e', [{ data: 1 }, { data }], shared, { excludeWs: sender.socket })
					: server.platform.publishWire(topic, 'e', data, shared, { excludeWs: sender.socket });
				expect(() => publish(1n)).toThrow(TypeError);
				// A closing sender keeps its memberships until the transport ends.
				closeTransport(sender.socket);
				expect(server.sockets()).toContain(sender.socket);
				expect(() => publish(1n)).toThrow(TypeError);
				expect(publish(2)).toBe(true);
				const { parsed } = await reader.waitFor((f) => f?.event === 'e' && f.data === 2, 2000);
				expect(parsed.seq).toBe(batch ? 4 : 2);
			});

			it.each([
				['binary', false, false],
				['binary', true, false],
				['binary', true, true],
				['JSON', true, false],
				['JSON', true, true]
			])('skips a closing %s reader before encoding or announcing an id (shared %s, exclude %s)', async (leavingKind, cohort, exclude) => {
				const wire = cohort ? shared : stateless;
				const topic = topicName();
				const leaving = await server.connect([topic], leavingKind === 'binary' ? [capability] : []);
				const reader = await server.connect([topic], [capability]);
				const sender = exclude ? await server.connect([topic], [capability]) : null;
				const options = sender ? { excludeWs: sender.socket } : undefined;
				const { platform } = server;
				const aborted = platform.closedWsAborts;
				// The transport is closing, but its subscription and negotiated
				// capabilities remain until close dispatch.
				closeTransport(leaving.socket);
				expect(server.sockets().includes(leaving.socket)).toBe(true);
				for (const data of [1n, 2n]) {
					// Trying to announce a new id on the closing socket would
					// degrade it to JSON and make the second value fail.
					expect(batch
						? platform.publishWireBatch(topic, 'e', [{ data }], wire, options)
						: platform.publishWire(topic, 'e', data, wire, options)).toBe(true);
				}
				expect(platform.closedWsAborts).toBe(aborted);
				await expect.poll(() => reader.binary.length).toBe(2);
				if (sender) expect(sender.binary).toHaveLength(0);
			});

			it.each(['binary', 'JSON'])('does not attach state or send a fallback to a closing %s reader', async kind => {
				const topic = topicName();
				const leaving = await server.connect([topic], kind === 'binary' ? [capability] : []);
				const reader = await server.connect([topic], [capability]);
				const attached = [];
				const wire = { ...stateless, state: { onAttach(ws) { attached.push(ws === reader.socket); return {}; } } };
				const { platform } = server;
				const aborted = platform.closedWsAborts;
				leaving.socket.close();
				if (batch) platform.publishWireBatch(topic, 'e', [{ data: 1 }], wire);
				else platform.publishWire(topic, 'e', 1, wire);
				expect(attached).toEqual([true]);
				expect(platform.closedWsAborts).toBe(aborted);
				await expect.poll(() => reader.binary.length).toBe(1);
			});

			it.each([['shared', shared], ['per-connection', stateless]])('refuses a value without a JSON form while the binary reader leaves a JSON reader behind, %s', async (name, wire) => {
				const topic = topicName();
				const leaving = await server.connect([topic], [capability]);
				await server.connect([topic]);
				const outcome = Promise.withResolvers();
				observeSubscriptionRemovals(leaving.socket, (removed) => {
					if (removed !== null) return;
					try {
						if (batch) server.platform.publishWireBatch(topic, 'e', [{ data: 1n }], wire);
						else server.platform.publishWire(topic, 'e', 1n, wire);
						outcome.resolve('sent');
					} catch (error) { outcome.resolve(error); }
				});
				leaving.close();
				expect(await outcome.promise).toBeInstanceOf(TypeError);
			});

			it.each([
				['shared', 'binary', shared],
				['shared', 'JSON', shared],
				['per-connection', 'binary', stateless],
				['per-connection', 'JSON', stateless]
			])('sends a %s value without a JSON form when a removal observer sees a %s reader leave', async (name, kind, wire) => {
				const topic = topicName();
				const leaving = await server.connect([topic], kind === 'binary' ? [capability] : []);
				const reader = await server.connect([topic], [capability]);
				const outcome = Promise.withResolvers();
				observeSubscriptionRemovals(leaving.socket, (removed) => {
					if (removed !== null) return;
					try {
						outcome.resolve([1n, 2n].map((data) => batch
							? server.platform.publishWireBatch(topic, 'e', [{ data }], wire)
							: server.platform.publishWire(topic, 'e', data, wire)));
					} catch (error) { outcome.resolve(error); }
				});
				leaving.close();
				expect(await outcome.promise).toEqual([true, true]);
				await expect.poll(() => reader.binary.length).toBe(2);
			});

			it('is built once for a shared topic with a JSON reader, whatever came first', async () => {
				const topic = topicName();
				await server.connect([topic], [capability]);
				const json = await server.connect([topic]);
				expect([count(topic, shared, batch), count(topic, shared, batch)]).toEqual([1, 1]);
				const excluded = await server.connect([topic], [capability]);
				expect(count(topic, shared, batch, { excludeWs: excluded.socket })).toBe(1);
				await expect.poll(() => json.frames.filter((raw) => raw.includes('"event":"e"')).length).toBe(batch ? 6 : 3);
			});

			it('follows every connection of the server for a per-connection codec', async () => {
				const topic = topicName();
				const sender = await server.connect([topic], [capability]);
				await server.connect([topic], [capability]);
				expect(count(topic, stateless, batch)).toBe(0);
				expect(count(topic, stateless, batch, { excludeWs: sender.socket })).toBe(0);
				await server.connect(['elsewhere']);
				expect(count(topic, stateless, batch)).toBe(1);
				expect(count(topic, stateless, batch, { excludeWs: sender.socket })).toBe(1);
			});

			it('is built once for a stateful codec, which may decline any connection after the stamp', async () => {
				const topic = topicName();
				await server.connect([topic], [capability]);
				expect([count(topic, stateful, batch), count(topic, declining, batch)]).toEqual([1, 1]);
				await server.connect([topic]);
				await server.connect([topic]);
				expect([count(topic, stateful, batch), count(topic, declining, batch)]).toEqual([1, 1]);
			});

			it('refuses a value without a JSON form while a JSON reader is there, and leaves no gap', async () => {
				const topic = topicName();
				await server.connect([topic], [capability]);
				const publish = (data) => batch
					? server.platform.publishWireBatch(topic, 'e', [{ data: 1 }, { data }], shared)
					: server.platform.publishWire(topic, 'e', data, shared);
				// Promoted and binary only: the codec carries what JSON cannot.
				expect(publish(1n)).toBe(true);
				const json = await server.connect([topic]);
				expect(() => publish(1n)).toThrow(TypeError);
				expect(publish(2)).toBe(true);
				const frame = await json.waitFor((f) => f?.event === 'e', 2000);
				expect(frame.parsed.seq).toBe(batch ? 3 : 2);
			});
		});

		it.runIf(surface === 'production')('is built once for a client that is resuming', async () => {
			const topic = topicName();
			await server.connect([topic], [capability]);
			const held = { frames: [], overflow: false };
			server.state.resumeBuffers.set(topic, new Set([held]));
			try {
				for (const wire of [stateless, shared, stateful, declining]) {
					expect(count(topic, wire, false)).toBe(1);
					expect(count(topic, wire, true)).toBe(1);
				}
			} finally {
				server.state.resumeBuffers.delete(topic);
			}
			expect(held.frames).toHaveLength(12);
			for (const { envelope, seq } of held.frames) expect(JSON.parse(envelope)).toMatchObject({ topic, seq, epoch: server.platform.topicEpoch(topic) });
		});
	});
}

describe('JSON form of a refused wire publish', () => {
	it.each(['production', 'createTestServer'])('is not built on %s', async (surface) => {
		const server = await startWireSurface(surface, { egress: { windowMs: 600000, topic: { messages: 1 } } });
		try {
			const topic = 'refused';
			await server.connect([topic], [capability]);
			server.platform.publish(topic, 'fill', 1);
			let calls = 0;
			const data = { toJSON() { calls++; return 1; } };
			for (const wire of [stateless, shared, stateful]) {
				expect(server.platform.publishWire(topic, 'e', data, wire)).toBe(false);
				expect(server.platform.publishWireBatch(topic, 'e', [{ data }], wire)).toBe(false);
			}
			expect(calls).toBe(0);
		} finally {
			await server.stop();
		}
	});
});

it('is built once for the relay to other workers, and not without it', async () => {
	const { result } = await inRelayingWorker(`
		const encode = () => Uint8Array.of(7);
		const base = { capability: 'json.form:1', schemaVersion: 1, encode };
		const codecs = [base, { ...base, shared: true }, { ...base, state: { onAttach: () => ({}) } }];
		state.capCounts.adjust(null, new Set(['json.form:1']));
		return codecs.flatMap((wire) => [true, false].flatMap((relay) => {
			let calls = 0;
			const data = { toJSON() { calls++; return 1; } };
			platform.publishWire('t', 'e', data, wire, { seq: false, relay });
			const single = calls;
			platform.publishWireBatch('t', 'e', [{ data }], wire, { seq: false, relay });
			return [[single, calls - single]];
		}));
	`);
	expect(result).toEqual([[1, 1], [0, 0], [1, 1], [0, 0], [1, 1], [1, 1]]);
});
