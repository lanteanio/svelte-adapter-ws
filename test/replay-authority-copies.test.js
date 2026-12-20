import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { createReplay } from '../src/plugins/replay/server.js';
import { createReplay as replacement } from '../src/plugins/replay/server.js?independent';
import { WS_REPLAY_AUTHORITY } from '../src/runtime/utils/epoch.js';
import { WS_SYNC_TOPIC_EPOCH } from '../src/runtime/utils/ws-symbols.js';
import { startWireSurface } from './helpers/wire-lanes.js';

describe('replay across independently loaded modules', () => {
	const servers = [];
	async function start() {
		const server = await startWireSurface('production');
		servers.push(server);
		return server;
	}
	afterEach(async () => {
		while (servers.length) await servers.pop().stop();
	});

	it('rejects the old cursor when a second plugin publishes during the first delivery', async () => {
		expect(replacement).not.toBe(createReplay);
		const server = await start();
		const peer = await server.connect(['news']);
		const first = createReplay();
		const second = replacement();
		const wrapper = Object.create(server.platform);
		wrapper.publish = (...args) => {
			const delivered = server.platform.publish(...args);
			second.publish(server.platform, 'news', 'inner', 2);
			return delivered;
		};
		first.publish(wrapper, 'news', 'outer', 1);

		const outer = (await peer.waitFor(f => f?.event === 'outer', 2000)).parsed;
		const inner = (await peer.waitFor(f => f?.event === 'inner', 2000)).parsed;
		expect(outer).toMatchObject({ seq: 1, data: 1 });
		expect(inner).toMatchObject({ seq: 1, data: 2 });
		expect(inner.epoch).not.toBe(outer.epoch);
		expect(server.platform.topicEpoch('news')).toBe(inner.epoch);
		expect(second.read('news', outer.seq, outer.epoch)).toMatchObject({ complete: false, events: [] });
		expect(second.read('news', inner.seq, inner.epoch).complete).toBe(true);
		first.clear();
		second.clear();
		expect(server.platform[WS_REPLAY_AUTHORITY].deliveries.has('news')).toBe(false);
	});

	it.each(['retained', 'cleared', 'failed'])('rejects a cursor from a %s standalone delivery in another copy', async mode => {
		const server = await start();
		const topic = 'external-' + mode;
		const bus = new EventEmitter();
		const received = [];
		bus.on(topic, row => {
			received.push(row);
			if (mode === 'failed' && received.length === 1) throw new Error('partial delivery');
		});
		const publisher = {
			publish(name, event, data, options) { return bus.emit(name, { event, data, ...options }); }
		};
		const first = createReplay();
		const old = first.read(topic, 0).epoch;
		expect(first.publish(publisher, topic, 'row', 1).outcome).toBe(mode === 'failed' ? 'indeterminate' : 'committed');
		if (mode === 'cleared') first.clear();
		const next = replacement();
		const fresh = next.read(topic, 0).epoch;
		next.publish(publisher, topic, 'row', 2);
		next.publish(publisher, topic, 'row', 3);
		expect(received.map(row => [row.data, row.seq, row.epoch])).toEqual([[1, 1, old], [2, 1, fresh], [3, 2, fresh]]);
		expect(next.read(topic, 1, old)).toMatchObject({ complete: false, events: [] });
		expect(next.read(topic, 0, fresh)).toMatchObject({ complete: true, events: [{ data: 2 }, { data: 3 }] });
		expect(server.platform.topicEpoch(topic)).toBe(old);
	});

	it('keeps same-numbered topics on separate runtimes independent and restores the active runtime', async () => {
		const a = await start();
		const b = await start();
		expect(a.platform[WS_REPLAY_AUTHORITY]).not.toBe(b.platform[WS_REPLAY_AUTHORITY]);
		const epoch = a.platform.topicEpoch('one');
		b.platform[WS_SYNC_TOPIC_EPOCH]('one', epoch);
		a.platform[WS_SYNC_TOPIC_EPOCH]('two', epoch);
		const other = replacement();
		const wrapper = Object.create(a.platform);
		wrapper.publish = (...args) => {
			other.publish(b.platform, 'one', 'peer', 2);
			other.publish(a.platform, 'two', 'other', 3);
			return a.platform.publish(...args);
		};
		createReplay().publish(wrapper, 'one', 'first', 1);
		expect(other.currentEpoch('one')).toBe(epoch);
		expect(other.currentEpoch('two')).toBe(epoch);

		await servers.pop().stop();
		const fresh = createReplay();
		const read = fresh.read('cold', 0);
		expect(read.epoch).toBe(a.platform.topicEpoch('cold'));
		fresh.publish(a.platform, 'cold', 'event', 1);
		expect(fresh.read('cold', 0, read.epoch)).toMatchObject({ complete: true, seq: 1 });
		await servers.pop().stop();
		expect(globalThis[WS_REPLAY_AUTHORITY]).toBeUndefined();
	});

	it('keeps the active runtime when an older owner closes and when another fails to start', async () => {
		await start();
		const current = await start();
		const epoch = current.platform.topicEpoch('cold');
		await servers.shift().stop();
		expect(createReplay().currentEpoch('cold')).toBe(epoch);
		await expect(createTestServer({
			handler: { init() { throw new Error('failed startup'); } }
		})).rejects.toThrow('failed startup');
		expect(replacement().read('cold', 0).epoch).toBe(epoch);
		await servers.pop().stop();
		expect(globalThis[WS_REPLAY_AUTHORITY]).toBeUndefined();
	});
});

it.each(['delivered', 'threw', 'other copy'])('keeps a superseded delivery fenced when sync fails, %s', mode => {
	const fail = mode === 'threw';
	const first = createReplay();
	const second = createReplay();
	const third = mode === 'other copy' ? replacement() : createReplay();
	const stamps = [];
	const platform = {
		topicEpoch: () => 42,
		[WS_SYNC_TOPIC_EPOCH]() { throw new Error('sync unavailable'); },
		publish(topic, event, data, { epoch }) {
			stamps.push(epoch);
			if (event === 'outer') {
				second.publish(this, topic, 'inner', 2);
				if (fail) throw new Error('fan-out failed after delivery');
			}
			return true;
		}
	};
	const topic = 'stale-' + mode;
	const result = first.publish(platform, topic, 'outer', 1);
	expect(result.outcome).toBe(fail ? 'indeterminate' : 'committed');
	third.publish(platform, topic, 'replacement', 3);
	expect(stamps[0]).toBe(42);
	expect(stamps[1]).not.toBe(42);
	expect(stamps[2]).not.toBe(42);
	expect(third.read(topic, 1, 42)).toMatchObject({ complete: false, events: [] });
});
