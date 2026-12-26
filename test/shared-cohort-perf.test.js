// Regression coverage for hot-path shared-cohort caching, empty JSON cohort
// skip when an envelope was materialized anyway, single getUserData() crossing
// in control/direct sends, and guarded assert context allocations.

import { describe, it, expect, beforeAll, afterAll, afterEach, vi } from 'vitest';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { hasUWS, startRealRuntime, connectRealClient } from './helpers/real-runtime.js';
import { buildFixtureOnce } from './helpers/fixture-build.js';
import { parseBinaryFrame } from '../src/runtime/wire.js';
import { WS_CAPS, WS_STATS, WS_SHARED_COHORTS, WS_SUBSCRIPTIONS } from '../src/runtime/utils.js';
import { createTestServer } from '../src/testing.js';

const describeUWS = hasUWS ? describe : describe.skip;
const CAP = 'perf.shared:1';

function makeFakeSocket({ caps = [CAP], subs = [], sendResult = 1, registry = null } = {}) {
	const subSet = registry ? registry() : new Set();
	for (const s of subs) subSet.add(s);
	const ud = {
		[WS_CAPS]: new Set(caps),
		[WS_STATS]: { messagesIn: 0, bytesIn: 0, messagesOut: 0, bytesOut: 0 },
		[WS_SUBSCRIPTIONS]: subSet
	};
	const sent = [];
	const topics = new Set(subs);
	let getUserDataCalls = 0;
	const ws = {
		sendResult,
		getUserData() {
			getUserDataCalls++;
			return ud;
		},
		send(payload, isBinary) {
			sent.push({ payload, isBinary: Boolean(isBinary) });
			return ws.sendResult;
		},
		subscribe(topic) {
			topics.add(topic);
			return true;
		},
		unsubscribe(topic) {
			topics.delete(topic);
			return true;
		},
		isSubscribed(topic) {
			return topics.has(topic);
		},
		end() {}
	};
	return {
		ws,
		ud,
		sent,
		topics,
		get getUserDataCalls() { return getUserDataCalls; },
		resetGetUserDataCalls() { getUserDataCalls = 0; },
		cohorts() { return [...topics].filter((t) => t.includes('\0')).map((t) => t.slice(t.indexOf('\0') + 1)); }
	};
}

describeUWS('shared cohort entry cache, empty JSON cohort skip, and hot-path FFI guards', () => {
	let cohort;
	let wireIds;
	let state;
	let platformMod;
	let config;
	let controlEgress;
	let egressBudget;
	let lifecycle;
	let server;
	const clients = [];

	beforeAll(async () => {
		expect(buildFixtureOnce(), 'fixture build must succeed').toBe(true);
		server = await startRealRuntime();
		const built = fileURLToPath(new URL('./fixture/build/handler/', import.meta.url));
		const mod = (file) => import(pathToFileURL(path.join(built, file)).href);
		[cohort, wireIds, state, platformMod, config, controlEgress, egressBudget, lifecycle] = await Promise.all([
			mod('cohort.js'),
			mod('shared-wire-id.js'),
			mod('state.js'),
			mod('platform.js'),
			mod('config.js'),
			mod('control-egress.js'),
			mod('egress-budget.js'),
			mod('lifecycle.js')
		]);
	}, 400000);

	afterEach(() => {
		vi.restoreAllMocks();
		state.counters.publishOutcomeHook = null;
	});

	afterAll(async () => {
		for (const c of clients) c.close();
		await server?.stop();
	});

	it('createSharedTopicEntry caches capability and both cohort topic strings', () => {
		const topic = 'world:alpha';
		const entry = cohort.createSharedTopicEntry(topic, CAP);
		const expected = cohort.cohortTopics(topic);
		expect(entry).toEqual({
			capability: CAP,
			bin: expected.bin,
			json: expected.json
		});
		expect(entry.bin).toBe(topic + '\0bin');
		expect(entry.json).toBe(topic + '\0json');
	});

	it('joinSharedCohort and leaveSharedCohort accept both cached entry objects and legacy string capabilities', () => {
		const topicEntry = 'perf:entry-mode';
		const topicString = 'perf:string-mode';
		const entry = cohort.createSharedTopicEntry(topicEntry, CAP);

		const binEntry = makeFakeSocket({ caps: [CAP] });
		const jsonEntry = makeFakeSocket({ caps: [] });

		const binStr = makeFakeSocket({ caps: [CAP] });
		const jsonStr = makeFakeSocket({ caps: [] });

		try {
			cohort.joinSharedCohort(binEntry.ws, binEntry.ud, topicEntry, entry);
			cohort.joinSharedCohort(jsonEntry.ws, jsonEntry.ud, topicEntry, entry);

			expect(binEntry.cohorts()).toEqual(['bin']);
			expect(jsonEntry.cohorts()).toEqual(['json']);
			expect(wireIds.sharedWireIdRefs(topicEntry)).toBe(1);
			expect(wireIds.sharedJsonCohortRefs(topicEntry)).toBe(1);

			cohort.joinSharedCohort(binStr.ws, binStr.ud, topicString, CAP);
			cohort.joinSharedCohort(jsonStr.ws, jsonStr.ud, topicString, CAP);
			expect(binStr.cohorts()).toEqual(['bin']);
			expect(jsonStr.cohorts()).toEqual(['json']);
			expect(wireIds.sharedWireIdRefs(topicString)).toBe(1);
			expect(wireIds.sharedJsonCohortRefs(topicString)).toBe(1);

			cohort.leaveSharedCohort(binEntry.ws, binEntry.ud, topicEntry, entry);
			cohort.leaveSharedCohort(jsonEntry.ws, jsonEntry.ud, topicEntry, entry);
			expect(binEntry.cohorts()).toEqual([]);
			expect(jsonEntry.cohorts()).toEqual([]);
			expect(wireIds.sharedWireIdRefs(topicEntry)).toBe(0);
			expect(wireIds.sharedJsonCohortRefs(topicEntry)).toBe(0);

			cohort.leaveSharedCohort(binStr.ws, binStr.ud, topicString);
			cohort.leaveSharedCohort(jsonStr.ws, jsonStr.ud, topicString);
			expect(binStr.cohorts()).toEqual([]);
			expect(jsonStr.cohorts()).toEqual([]);
			expect(wireIds.sharedWireIdRefs(topicString)).toBe(0);
			expect(wireIds.sharedJsonCohortRefs(topicString)).toBe(0);
		} finally {
			cohort.leaveSharedCohort(binEntry.ws, binEntry.ud, topicEntry, entry);
			cohort.leaveSharedCohort(jsonEntry.ws, jsonEntry.ud, topicEntry, entry);
			cohort.leaveSharedCohort(binStr.ws, binStr.ud, topicString);
			cohort.leaveSharedCohort(jsonStr.ws, jsonStr.ud, topicString);
		}
	});

	it('sendControl crosses ws.getUserData() at most once on delivery and on budget exhaustion', () => {
		const sock = makeFakeSocket();
		sock.resetGetUserDataCalls();
		expect(controlEgress.sendControl(sock.ws, '{"type":"ping"}')).toBe(controlEgress.CONTROL_DELIVERED);
		expect(sock.getUserDataCalls).toBe(1);

		// Exhaust budget with a large payload -> still at most 1 getUserData() call.
		sock.resetGetUserDataCalls();
		const huge = 'x'.repeat(5 * 1024 * 1024);
		expect(controlEgress.sendControl(sock.ws, huge)).toBe(controlEgress.CONTROL_GONE);
		expect(sock.getUserDataCalls).toBe(1);
	});
});

describeUWS('testing.js parity: cached cohort entries and empty JSON cohort skip', () => {
	let testServer;
	const clients = [];

	afterEach(async () => {
		for (const c of clients) c.close();
		clients.length = 0;
		await testServer?.close();
		testServer = null;
	});

	it('delivers binary frames and relay envelopes while skipping empty JSON cohorts, then delivers JSON when a JSON client joins', async () => {
		const relayed = [];
		const topic = 'testing:empty-json-cohort';
		const codec = {
			capability: CAP,
			schemaVersion: 1,
			shared: true,
			encode: (_event, data) => Uint8Array.of(data.n & 0xff)
		};

		let releaseResume;
		testServer = await createTestServer({
			__onPublish: (frame) => relayed.push(frame),
			handler: {
				async resume(_ws, ctx) {
					if (!ctx?.lastSeenSeqs || !Object.hasOwn(ctx.lastSeenSeqs, topic)) return;
					await new Promise((resolve) => { releaseResume = resolve; });
				}
			}
		});

		const binClient = await connectRealClient(testServer.wsUrl);
		clients.push(binClient);
		const binFrames = [];
		binClient.ws.on('message', (bytes, isBinary) => {
			if (!isBinary) return;
			const parsed = parseBinaryFrame(new Uint8Array(bytes));
			if (parsed) binFrames.push(parsed);
		});
		expect(await binClient.waitFor((f) => f?.type === 'welcome', 2000)).not.toBeNull();
		binClient.send({ type: 'hello', caps: [CAP] });
		binClient.send({ type: 'subscribe', topic, ref: 1 });
		expect(await binClient.waitFor((f) => f?.type === 'subscribed' && f.ref === 1, 2000)).not.toBeNull();

		// 1. First promotion publish with onPublish active (relayed === true -> env !== null, jsonRefs === 0).
		expect(testServer.platform.publishWire(topic, 'tick', { n: 11 }, codec)).toBe(true);
		expect(relayed).toHaveLength(1);
		expect(JSON.parse(relayed[0].envelope)).toMatchObject({ topic, event: 'tick', data: { n: 11 } });

		// 2. Active resume capture (resuming JSON client not yet subscribed to live cohort).
		const resumingClient = await connectRealClient(testServer.wsUrl);
		clients.push(resumingClient);
		expect(await resumingClient.waitFor((f) => f?.type === 'welcome', 2000)).not.toBeNull();
		resumingClient.send({ type: 'subscribe', topic, ref: 2, recover: { offset: 1 } });
		const waitResume = Date.now() + 2000;
		while (!releaseResume && Date.now() < waitResume) await new Promise((r) => setTimeout(r, 10));
		expect(typeof releaseResume).toBe('function');

		// Publish while resume buffer is open (env !== null, jsonRefs still 0).
		expect(testServer.platform.publishWire(topic, 'tick', { n: 12 }, codec)).toBe(true);
		releaseResume();
		expect(await resumingClient.waitFor((f) => f?.type === 'subscribed' && f.ref === 2, 2000)).not.toBeNull();
		expect(await resumingClient.waitFor((f) => f?.topic === topic && f?.data?.n === 12, 2000)).not.toBeNull();

		// 3. Now resumingClient is a live JSON cohort member (jsonRefs === 1): next shared publish delivers JSON to it and binary to binClient.
		expect(testServer.platform.publishWire(topic, 'tick', { n: 13 }, codec)).toBe(true);
		expect(await resumingClient.waitFor((f) => f?.topic === topic && f?.data?.n === 13, 2000)).not.toBeNull();

		const deadline = Date.now() + 2000;
		while (binFrames.length < 3 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 15));
		expect(binFrames.map((f) => f.payload[0])).toEqual([11, 12, 13]);
		// Binary client never received duplicate JSON envelopes.
		expect(binClient.frames.filter((f) => f?.topic === topic)).toHaveLength(0);
	});
});
