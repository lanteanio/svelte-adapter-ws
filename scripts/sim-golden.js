#!/usr/bin/env node
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { runSimSwarm, buildSimGoldens, checkSimGoldens } from '../src/sim.js';
import { resolveGitCommit } from './sim-git-commit.js';

const args = process.argv.slice(2);
if (args.length > 1 || (args.length && args[0] !== '--update')) {
	throw new Error('Usage: npm run sim:golden [-- --update]');
}
const update = args[0] === '--update';
const gitCommit = resolveGitCommit();
const directory = 'test/dst-goldens';
const pending = [];

// Preserve the clean relay fingerprints. Repeat their seeds with out-of-order
// and duplicate deliveries on both links. A lost message requires recovery
// before the final convergence check and is covered in sim-transport.test.js.
async function checkFaultedCluster(swarm, clean) {
	const seeds = clean.runs.map(run => run.seed);
	const { duplicate, reorder, maxJitterMs } = swarm.faultProfile;
	const faults = { duplicate, reorder, maxJitterMs };
	const { runs } = await runSimSwarm({
		seeds, gitCommit, faultMode: 'on', faultProfile: faults, checkRatio: 1,
		base: { ...swarm.base, relayFaults: faults }
	});
	const failed = runs.filter(run => !run.ok || !run.reproduced);
	if (failed.length) throw new Error('Failed cluster fault seeds: ' + failed.map(run => run.seed).join(', '));
	if (runs.every((run, i) => run.fingerprint === clean.runs[i].fingerprint)) {
		throw new Error('Fault injection had no effect on the cluster');
	}
	console.log(`adapter-cluster: ${runs.length}/${seeds.length} faulted runs reproduced`);
}

for (const name of ['adapter-single', 'adapter-cluster']) {
	const file = `${directory}/${name}.golden.json`;
	if (update) {
		// The cluster oracle requires convergence after every relay drains.
		// Losing a relay here would invalidate the reference run.
		const cluster = name === 'adapter-cluster';
		const swarm = {
			faultMode: cluster ? 'off' : 'random',
			faultProbability: 0.25,
			faultProfile: { drop: 0.25, duplicate: 0.15, reorder: 0.5, maxJitterMs: 30 },
			base: cluster ? { workers: 3 } : {}
		};
		const result = await runSimSwarm({ ...swarm, startSeed: 1, count: 40, checkRatio: 1, gitCommit });
		const { failed, determinismFailures, ok } = result.summary;
		if (!ok) throw new Error(`${name}: ${failed} failures, ${determinismFailures} replay mismatches. No files updated.`);
		if (cluster) await checkFaultedCluster(swarm, result);
		pending.push({ file, corpus: buildSimGoldens(result, { gitCommit, recordedAt: new Date().toISOString(), swarm }) });
		continue;
	}

	const corpus = JSON.parse(readFileSync(file, 'utf8'));
	const seeds = corpus.entries.map(entry => entry.seed);
	if (!seeds.length || new Set(seeds).size !== seeds.length) throw new Error(`${file}: expected distinct seeds`);
	const result = await runSimSwarm({ ...corpus.swarm, seeds, gitCommit });
	const report = checkSimGoldens(corpus, result);
	if (!result.summary.ok || !report.ok || report.counts.matched !== seeds.length) {
		const detail = report.configMismatch || report.drifts.slice(0, 5).map(d => `${d.seed}:${d.kind}`).join(', ');
		console.error(`${name}: ${detail || 'failed seeds: ' + result.summary.failingSeeds.join(', ')}`);
		console.error('For intentional changes, run npm run sim:golden -- --update and review both files.');
		process.exitCode = 1;
	} else {
		if (name === 'adapter-cluster') await checkFaultedCluster(corpus.swarm, result);
		console.log(`${name}: ${report.counts.matched}/${seeds.length} fingerprints match`);
	}
}

// Both swarms must pass their invariants and replay before either file changes.
if (update) mkdirSync(directory, { recursive: true });
for (const { file, corpus } of pending) {
	writeFileSync(file, JSON.stringify(corpus, null, 2) + '\n');
	console.log(`${file}: wrote ${corpus.entries.length} fingerprints`);
}
