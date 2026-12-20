import { describe, expect, it } from 'vitest';
import {
	BATCH_SEQUENCE_ERROR,
	BATCH_ENTRY_SEQUENCE_ERROR,
	CLUSTER_SEQUENCE_ERROR,
	assertClusterSequenceAuthority,
	assertClusterSequenceAuthorityValues,
	assertBatchSequenceAuthority,
	assertBatchEntrySequenceAuthority,
	clusterSequenceAccepted,
	clusterSequenceValuesAccepted,
	hasMultipleWorkers
} from '../src/runtime/handler/cluster-sequence-policy.js';
import * as testing from '../src/testing.js';
import { stampSeq, stampSeqValue } from '../src/runtime/utils/epoch.js';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import { Worker } from 'node:worker_threads';
import { buildRuntime } from './helpers/build-runtime.js';

describe('cluster sequence authority policy', () => {
	const cluster = { totalWorkers: 3, ioWorkers: 2 };

	it('accepts implicit counters only outside a multi-worker process', () => {
		expect(hasMultipleWorkers(null)).toBe(false);
		expect(hasMultipleWorkers({ totalWorkers: 1 })).toBe(false);
		expect(hasMultipleWorkers(cluster)).toBe(true);
		expect(clusterSequenceAccepted(undefined, null)).toBe(true);
		expect(clusterSequenceAccepted(undefined, { totalWorkers: 1 })).toBe(true);
		expect(clusterSequenceAccepted(undefined, cluster)).toBe(false);
	});

	it('requires either no seq or an external numeric seq with built-in relay disabled', () => {
		for (const accepted of [
			{ seq: false },
			{ seq: false, relay: false },
			{ seq: 41, relay: false }
		]) expect(clusterSequenceAccepted(accepted, cluster), JSON.stringify(accepted)).toBe(true);

		for (const rejected of [
			undefined, {}, { relay: false }, { seq: true }, { seq: 41 }, { seq: 41, relay: true },
			{ seq: 0, relay: false }, { seq: -1, relay: false }, { seq: 1.5, relay: false },
			{ seq: Number.NaN, relay: false }, { seq: Number.POSITIVE_INFINITY, relay: false }
		]) {
			expect(clusterSequenceAccepted(rejected, cluster), JSON.stringify(rejected)).toBe(false);
			expect(() => assertClusterSequenceAuthority(rejected, cluster)).toThrow(CLUSTER_SEQUENCE_ERROR);
		}
	});

	it('leaves an uncarryable bigint to the stamp, so the caller reads the magnitude message', () => {
		// The gate asks a topology question and the stamp asks a value
		// question. An offset past the range the wire carries faithfully
		// satisfies the first and fails the second, and the order decides which
		// message the caller sees: with the relay renounced the topology is
		// satisfied, so the refusal must come from the stamp and must name the
		// magnitude, not relay settings and worker counters.
		const uncarryable = 1541815603606036481n;
		expect(clusterSequenceAccepted({ seq: uncarryable, relay: false }, cluster)).toBe(true);
		expect(() => stampSeq({ seq: uncarryable }, new Map(), 'room')).toThrow(/exceeds the wire/i);
		expect(() => stampSeq({ seq: uncarryable }, new Map(), 'room')).not.toThrow(/relay|worker/i);
		// With the relay left on, the topology is wrong too and is refused
		// first - a caller who fixes only the magnitude would still be wrong.
		expect(() => assertClusterSequenceAuthority({ seq: uncarryable, relay: true }, cluster))
			.toThrow(CLUSTER_SEQUENCE_ERROR);
	});

	it('rejects a numeric authority on the batch surface whatever it is publishing', () => {
		expect(() => assertBatchSequenceAuthority({ seq: 7, relay: false }, cluster))
			.toThrow(BATCH_SEQUENCE_ERROR);
		expect(() => assertBatchSequenceAuthority({ seq: false }, cluster)).not.toThrow();
	});

	// The refusal used to be gated on hasMultipleWorkers, so the corruption it
	// exists to prevent was live on the DEFAULT single-worker deployment: stampSeq
	// returns a caller-supplied number verbatim and publishWireBatch calls it once
	// per entry, so every entry carried the same seq whatever the topology. Only
	// the clustered case was covered here, which is why it survived.
	it('rejects the numeric authority off-cluster too, where the default deployment lives', () => {
		for (const solo of [null, { totalWorkers: 1 }, { totalWorkers: 1, ioWorkers: 1 }]) {
			expect(hasMultipleWorkers(solo), JSON.stringify(solo)).toBe(false);
			expect(
				() => assertBatchSequenceAuthority({ seq: 7, relay: false }, solo),
				JSON.stringify(solo)
			).toThrow(BATCH_SEQUENCE_ERROR);
			expect(() => assertBatchSequenceAuthority({ seq: false }, solo)).not.toThrow();
		}
	});

	// An entry carrying an explicit seq is the per-entry twin of
	// publishWire({ seq: N }) and takes the same clustered rule: the external
	// allocator must also be the fan-out, and relay: false is the observable
	// proof the built-in multi-origin relay is off. Off-cluster the entry form
	// is unconditionally welcome - the counter and an external authority
	// cannot interleave across workers when there is only one.
	it('refuses an options seq the stamp could not take, whatever the entries are', () => {
		for (const bad of ['7', '', {}, [], () => 1, Symbol.iterator, Number.NaN]) {
			expect(() => assertBatchSequenceAuthority({ seq: bad }), `seq ${String(bad)}`)
				.toThrow(TypeError);
		}
		expect(() => assertBatchSequenceAuthority({ seq: '7' })).toThrow(/publish seq must be/);
		expect(() => assertBatchSequenceAuthority({ seq: Number.NaN })).toThrow(BATCH_SEQUENCE_ERROR);
		// And still takes every spelling the batch supports, or the refusals
		// above would be satisfied by a gate that threw on everything.
		for (const ok of [undefined, true, false, null]) {
			expect(() => assertBatchSequenceAuthority({ seq: ok }), `seq ${String(ok)}`).not.toThrow();
		}
		expect(() => assertBatchSequenceAuthority(undefined)).not.toThrow();
		expect(() => assertBatchSequenceAuthority(null)).not.toThrow();
	});

	it('admits clustered per-entry authority only with the relay renounced', () => {
		for (const solo of [null, { totalWorkers: 1 }]) {
			for (const options of [undefined, {}, { seq: false }, { relay: true }]) {
				expect(() => assertBatchEntrySequenceAuthority(options, solo)).not.toThrow();
			}
		}
		for (const accepted of [{ relay: false }, { seq: false, relay: false }]) {
			expect(() => assertBatchEntrySequenceAuthority(accepted, cluster), JSON.stringify(accepted)).not.toThrow();
		}
		for (const rejected of [undefined, {}, { seq: false }, { relay: true }]) {
			expect(() => assertBatchEntrySequenceAuthority(rejected, cluster), JSON.stringify(rejected))
				.toThrow(BATCH_ENTRY_SEQUENCE_ERROR);
		}
	});

	// The hot lanes judge captured VALUES while colder callers judge the options
	// OBJECT. The object form delegates to the values form, and this matrix is
	// the proof the two spellings cannot drift: every (seq, relay) shape answers
	// identically through both, in both topologies.
	it('the values form and the options form agree on every shape', () => {
		const shapes = [
			[undefined, undefined], [false, undefined], [true, undefined],
			[7, undefined], [7, false], [7, true], [0, false], [-1, false],
			[1.5, false], [false, false], [Number.NaN, false]
		];
		for (const data of [null, { totalWorkers: 1 }, cluster]) {
			for (const [seq, relay] of shapes) {
				expect(clusterSequenceValuesAccepted(seq, relay, data), `${String(seq)}/${String(relay)}`)
					.toBe(clusterSequenceAccepted({ seq, relay }, data));
			}
			expect(clusterSequenceValuesAccepted(undefined, undefined, data))
				.toBe(clusterSequenceAccepted(undefined, data));
			expect(() => assertClusterSequenceAuthorityValues(7, undefined, cluster))
				.toThrow(CLUSTER_SEQUENCE_ERROR);
		}
	});

	it('the stampSeq value form and options form agree on every shape', () => {
		for (const seq of [undefined, false, true, 3, 'x']) {
			const a = new Map();
			const b = new Map();
			const call = (fn) => { try { return { value: fn() }; } catch (error) { return { threw: error.constructor.name }; } };
			const viaOptions = call(() => stampSeq(seq === undefined ? undefined : { seq }, a, 't'));
			const viaValue = call(() => stampSeqValue(seq, b, 't'));
			expect(viaValue, String(seq)).toEqual(viaOptions);
			expect([...b.entries()]).toEqual([...a.entries()]);
		}
	});

	it.each([1, 3])('checks every batch sequence before reading payloads with totalWorkers set to %i', async totalWorkers => {
		const fixture = buildRuntime({ replace: { WS_ENABLED: 'true', WS_OPTIONS: '{}' } });
		let worker;
		try {
			// A lone worker rejects zero at the stamp check. A cluster must
			// also reject per-worker counters, which are otherwise valid.
			worker = new Worker(new URL('./helpers/platform-batch-worker.mjs', import.meta.url), {
				workerData: {
					platformURL: pathToFileURL(fixture.dir + '/handler/platform.js').href,
					totalWorkers, invalid: totalWorkers === 1 ? 0 : true
				}
			});
			const [{ invalid, valid }] = await once(worker, 'message');
			expect(invalid.commits).toEqual([]);
			expect(invalid.reads.sort()).toEqual(['options', 'relay', 'seq']);
			if (totalWorkers === 1) expect(invalid.error).toBe('TypeError');
			else expect(invalid.message).toBe(CLUSTER_SEQUENCE_ERROR);
			expect(valid.reads.sort()).toEqual(['data', 'options', 'relay', 'seq']);
			expect(valid.commits).toEqual([41, 42]);
		} finally {
			await worker?.terminate();
			fixture.cleanup();
		}
	});

	it('checks caller sequences before admission and any commit, and never relays a received frame again', async () => {
		const payload = buildRuntime({
			native: true,
			replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
			wsHandlerSource: 'export function open() {}'
		});
		const worker = new Worker(new URL('./helpers/sequence-worker.mjs', import.meta.url), {
			workerData: { totalWorkers: 2, runtime: pathToFileURL(payload.dir + '/').href }
		});
		try {
			const messages = [];
			worker.on('message', msg => messages.push(msg.type));
			const [code] = await once(worker, 'exit');
			expect(code).toBe(0);
			expect(messages).toContain('checked');
			expect(messages.filter(type => type.startsWith('publish'))).toEqual([]);
		} finally {
			await worker.terminate();
			payload.cleanup();
		}
	}, 30000);
});

// The gate and the stamp speak ONE table. Every spelling the stamp learned
// has to reach this gate too: a spelling the stamp accepts and the gate
// refuses hands the caller a topology message about relay settings and worker
// counters for what is really a value they were told is legal, and a spelling
// the gate accepts while the batch surface stays blind to it is worse - it
// stamps one authority onto every entry of a batch and calls that a sequence.
describe('the gate carries every spelling the stamp accepts', () => {
	const cluster = { totalWorkers: 3, ioWorkers: 2 };

	it('takes null as a no-seq form, the way false is one', () => {
		expect(clusterSequenceValuesAccepted(null, undefined, cluster)).toBe(true);
		expect(clusterSequenceValuesAccepted(false, undefined, cluster)).toBe(true);
		expect(() => assertClusterSequenceAuthority({ seq: null }, cluster)).not.toThrow();
	});

	it('takes a bigint authority on the same terms as the number spelling', () => {
		expect(clusterSequenceValuesAccepted(5n, false, cluster)).toBe(true);
		expect(clusterSequenceValuesAccepted(5, false, cluster)).toBe(true);
		// The authority must also be the fan-out, whichever way it is spelled.
		expect(clusterSequenceValuesAccepted(5n, true, cluster)).toBe(false);
		expect(clusterSequenceValuesAccepted(5, true, cluster)).toBe(false);
		// Non-positive is not an authority in either spelling.
		expect(clusterSequenceValuesAccepted(0n, false, cluster)).toBe(false);
		expect(clusterSequenceValuesAccepted(0, false, cluster)).toBe(false);
	});

	it('refuses a bigint on the batch surface, where one options seq cannot number many entries', () => {
		// The whole point of the batch refusal: `options.seq` is ONE value and
		// a batch needs one per entry. A spelling that slips past it does not
		// fail, it stamps the same seq on every entry and calls the result a
		// sequence - so the bigint spelling has to refuse exactly as the
		// number spelling does.
		expect(() => assertBatchSequenceAuthority({ seq: 5n }, {})).toThrow(TypeError);
		expect(() => assertBatchSequenceAuthority({ seq: 5n }, {})).toThrow(BATCH_SEQUENCE_ERROR);
		expect(() => assertBatchSequenceAuthority({ seq: 5 }, {})).toThrow(BATCH_SEQUENCE_ERROR);
		// The no-seq forms stay legal on the batch surface.
		expect(() => assertBatchSequenceAuthority({ seq: false }, {})).not.toThrow();
		expect(() => assertBatchSequenceAuthority({ seq: null }, {})).not.toThrow();
	});

	it('agrees with the stamp on every spelling, so neither can drift alone', () => {
		for (const seq of [false, null, 5, 5n, true, undefined]) {
			const stampTook = (() => {
				try { stampSeqValue(seq, new Map(), 't'); return true; } catch { return false; }
			})();
			// Off-cluster the gate takes everything the stamp takes.
			expect(clusterSequenceValuesAccepted(seq, false, { totalWorkers: 1 }), String(seq)).toBe(stampTook);
		}
	});
});

it('keeps every exported testing symbol on the origin sequence path', async () => {
	const server = await testing.createTestServer({ handler: { message() {} } });
	try {
		const wire = { capability: 'position:1', schemaVersion: 1, encode: () => null };
		for (const token of Object.values(testing)) {
			if (typeof token !== 'symbol') continue;
			expect(() => server.platform.publishWire('game', 'position', 1, wire, { seq: 0 }, token, 11))
				.toThrow(TypeError);
		}
	} finally {
		await server.close();
	}
});
