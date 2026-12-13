import { afterEach, expect, it, vi } from 'vitest';
import { reportingRuntime } from './helpers/reporting-runtime.js';

let runtime;
afterEach(() => {
	runtime?.cleanup();
	runtime = undefined;
});

it.each([{ total: 0, options: { stateHashIntervalMs: 2000 } }, { total: 2, options: {} }])(
	'leaves reporting off without a parent or without an interval ($total workers)',
	async settings => {
		runtime = await reportingRuntime(settings);
		const { streamTracking } = await runtime.load('handler/state');
		expect(streamTracking.enabled).toBe(false);
		expect([...runtime.timers].some(timer => !timer.repeat && timer.delay === 500)).toBe(false);
	}, 60000
);

it('jitters only the first report, partitions by activity and sends bounded evidence on request', async () => {
	let install;
	runtime = await reportingRuntime({
		options: { stateHashIntervalMs: 2000 },
		configure: async load => {
			install = vi.spyOn((await load('handler/seq-bound')).seqBound, 'useQuietProbe');
		}
	});
	const [quiet] = install.mock.calls[0];
	expect(quiet('private')).toBe(false);
	const { parent, load, timers } = runtime;
	const { maxSeenSeq, streamTracking } = await load('handler/state');
	const { platform } = await load('handler/platform');
	const { computeStateHash } = await load('invariants');
	const { DIVERGENCE_TOPIC_LIMIT } = await load('divergence-diagnostics');
	const counts = [];
	platform.setMetrics({
		counter: name => ({ inc(labels) { if (name === 'state_divergence_total') counts.push(labels.role); } }),
		gauge: () => ({ set() {} })
	});
	platform.publish('private', 'update', 1, { relay: false, seq: 42 });
	expect(streamTracking.enabled).toBe(true);
	const first = [...timers].find(timer => !timer.repeat && timer.delay === 500);
	expect(first).toMatchObject({ referenced: false });
	expect(parent.reports('state-hash')).toEqual([]);
	first.fire();
	const periodic = [...timers].find(timer => timer.repeat && timer.delay === 2000);
	expect(periodic).toMatchObject({ referenced: false });
	periodic.fire();
	expect(quiet('private')).toBe(false);
	periodic.fire();
	expect(quiet('private')).toBe(true);
	const empty = computeStateHash({ topicSeqs: {} });
	const full = computeStateHash({ topicSeqs: { private: 42 } });
	const active = { type: 'state-hash', hash: full, quietHash: empty, threadId: 7, intervalMs: 2000 };
	expect(parent.reports('state-hash')).toEqual([active, active, { ...active, hash: empty, quietHash: full }]);

	for (let i = 0; i <= DIVERGENCE_TOPIC_LIMIT; i++) maxSeenSeq.set('private-' + i, i + 1);
	for (const [role, topicLimit] of [['minority', 1], ['majority', DIVERGENCE_TOPIC_LIMIT + 10]]) {
		parent.send({ type: 'state-divergence', role, diagnosticId: 'incident', topicLimit });
		const detail = parent.reports('state-divergence-detail').at(-1);
		expect(detail).toMatchObject({ diagnosticId: 'incident', threadId: 7 });
		expect(detail.summary.streams).toHaveLength(Math.min(topicLimit, DIVERGENCE_TOPIC_LIMIT));
		expect(JSON.stringify(detail)).not.toContain('private');
	}
	expect(counts).toEqual(['minority', 'majority']);
}, 60000);

function epoch(workers, activeDifference, quietDifference) {
	for (const [index, worker] of workers.entries()) {
		worker.send({
			type: 'state-hash', threadId: worker.threadId, intervalMs: 1000,
			hash: index === 0 && activeDifference ? 2 : 1,
			quietHash: index === 0 && quietDifference ? 4 : 3
		});
	}
}

it.each([false, true])('notifies only live workers and gates minority restart (enabled %s)', async restart => {
	let detector;
	const width = restart ? 3000 : 2000;
	runtime = await reportingRuntime({
		primary: true, total: 4,
		env: restart ? { RESTART_ON_STATE_DIVERGENCE: '1', STATE_HASH_EPOCH_MS: String(width) } : {},
		configure: async load => {
			detector = vi.spyOn(await load('state-hash-detector'), 'createStateHashDetector');
		}
	});
	const { workers, events, clock } = runtime;
	const live = workers.slice(0, 3);
	const [minority, majority, other, booting] = workers;
	for (const worker of live) worker.send({ type: 'ready' });
	epoch(live, false, true);
	clock.now = width + 1;
	epoch(live, false, true);
	expect(events.some(event => event.event === 'divergence.quiet-state')).toBe(true);
	for (const worker of workers) expect(worker.reports('terminate')).toEqual([]);

	// Two reported intervals form a bucket unless the deployment sets its own width.
	clock.now = 2 * width + 1;
	epoch(live, true, false);
	clock.now = 3 * width - 1;
	epoch(live, true, false);
	expect(minority.reports('state-divergence')).toEqual([]);
	clock.now = 3 * width + 1;
	epoch(live, true, false);
	const [notice] = minority.reports('state-divergence');
	expect(notice.role).toBe('minority');
	expect(majority.reports('state-divergence')[0].role).toBe('majority');
	expect(booting.reports('state-divergence')).toEqual([]);
	expect(minority.reports('terminate')).toEqual(restart ? [{ type: 'terminate', code: 1 }] : []);
	for (const worker of [majority, other, booting]) expect(worker.reports('terminate')).toEqual([]);
	const { diagnosticId } = notice;
	expect(events.find(event => event.event === 'divergence.detected').attributes).toEqual({ diagnosticId });

	// The collection uses the actual sender, even if a different thread ID
	// appears on a message. The fourth worker was absent from this epoch.
	const evidence = { type: 'state-divergence-detail', diagnosticId, threadId: other.threadId, summary: { streams: [] } };
	for (const worker of [minority, majority, booting]) worker.send(evidence);
	const diagnostics = worker => worker.reports('state-divergence-diagnostic');
	expect(diagnostics(minority)).toEqual([]);
	other.send(evidence);
	expect(diagnostics(minority)[0].diagnostic.workers.map(worker => worker.threadId)).toEqual([1, 2, 3]);
	const before = diagnostics(booting).length;
	booting.send({ type: 'ready' });
	expect(diagnostics(booting)).toHaveLength(before + 1);
	const forget = vi.spyOn(detector.mock.results[0].value, 'forget');
	other.emit('exit', 1);
	expect(forget).toHaveBeenCalledWith(other.threadId);
}, 60000);
