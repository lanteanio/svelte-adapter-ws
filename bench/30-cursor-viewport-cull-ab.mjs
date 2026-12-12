// Compare full viewport flushes using the same culler as createCursor.
// Run with node bench/30-cursor-viewport-cull-ab.mjs.

import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { createViewportCuller, INDEX_CROSSOVER } from '../src/plugins/cursor/viewport-grid.js';

// Deterministic PRNG (mulberry32) so the bench is reproducible run to run.
function rng(seed) {
	let a = seed >>> 0;
	return () => {
		a |= 0; a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

function median(xs) {
	const s = [...xs].sort((a, b) => a - b);
	const n = s.length;
	return n % 2 ? s[(n - 1) >> 1] : (s[n / 2 - 1] + s[n / 2]) / 2;
}

function runCrossoverSweep() {
	// The index is built ONCE per flush and queried by every reporting
	// subscriber, so the meaningful comparison is the whole-flush cost at a
	// realistic subscriber count: direct = N flat scans; indexed = one build,
	// N cell-walk queries, and pool release; control = identical direct arm so
	// run-to-run noise is visible beside the indexed delta.
	const VW = 1920, VH = 1080;
	const N = 100; // reporting subscribers per flush
	const BOARD = 8000; // fixed, so the viewport always fits and density grows with M
	const Ms = [16, 32, 48, 64, 96, 128, 192, 256, 512, 1000];
	const ROUNDS = 200;
	const culler = createViewportCuller(256, 256);
	let sink = 0;

	console.log('Viewport culler per-flush cost at N=' + N + ' subscribers on an ' + BOARD + 'x' + BOARD + ' board, ns/flush (median of ' + ROUNDS + ')');
	console.log('  movers     direct   control (noise)    indexed (vs direct)   winner');
	let crossover = null;
	for (const M of Ms) {
		const rand = rng(7 + M);
		culler.flushItems.length = 0;
		culler.flushPos.length = 0;
		culler.alwaysVisible.length = 0;
		const rects = [];
		for (let i = 0; i < M; i++) {
			const pos = { x: rand() * BOARD, y: rand() * BOARD };
			culler.flushItems.push({ key: 'm' + i, data: pos });
			culler.flushPos.push(pos);
		}
		for (let s = 0; s < N; s++) {
			rects.push({ x: rand() * (BOARD - VW), y: rand() * (BOARD - VH), w: VW, h: VH, zoom: 1 });
		}

		// A large viewport can bypass the index and return the entire flush.
		// Check each true cell walk against the flat scan outside the timed runs.
		let clamped = 0;
		culler.buildFlushCells(M);
		for (const rect of rects) {
			const indexed = culler.cullIndexed(rect);
			if (indexed === culler.flushItems) { clamped++; continue; }
			const keys = indexed.map(item => item.key).sort();
			assert.deepEqual(keys, culler.cullDirect(rect).map(item => item.key).sort());
		}
		culler.releaseFlushCells();

		const runDirect = () => {
			for (let k = 0; k < N; k++) sink += culler.cullDirect(rects[k]).length;
		};
		const runControl = () => {
			for (let k = 0; k < N; k++) sink += culler.cullDirect(rects[k]).length;
		};
		const runIndexed = () => {
			culler.buildFlushCells(M);
			for (let k = 0; k < N; k++) sink += culler.cullIndexed(rects[k]).length;
			culler.releaseFlushCells();
		};
		const arms = [
			['direct', runDirect],
			['control', runControl],
			['indexed', runIndexed]
		];

		// Warm up all three arms before recording rounds.
		for (let w = 0; w < 10; w++) {
			runDirect();
			runControl();
			runIndexed();
		}

		const samples = { direct: [], control: [], indexed: [] };
		for (let r = 0; r < ROUNDS; r++) {
			for (let a = 0; a < arms.length; a++) {
				const [name, fn] = arms[(a + r) % arms.length];
				const s = performance.now();
				fn();
				samples[name].push(performance.now() - s);
			}
		}
		const d = median(samples.direct) * 1e6;
		const c = median(samples.control) * 1e6;
		const i = median(samples.indexed) * 1e6;
		const noisePct = ((c - d) / Math.max(1, d)) * 100;
		const deltaPct = ((i - d) / Math.max(1, d)) * 100;
		const fmtPct = (p) => (p >= 0 ? '+' : '') + p.toFixed(1) + '%';
		const winner = clamped ? 'clamped (' + clamped + ')' : i < d ? 'indexed' : 'direct';
		if (crossover === null && winner === 'indexed') crossover = M;
		console.log(
			'  ' + String(M).padStart(5)
			+ '   ' + d.toFixed(0).padStart(8)
			+ '   ' + c.toFixed(0).padStart(7) + ' (' + fmtPct(noisePct).padStart(6) + ')'
			+ '   ' + i.toFixed(0).padStart(8) + ' (' + fmtPct(deltaPct).padStart(6) + ')'
			+ '   ' + winner
		);
	}
	assert(sink > 0);
	console.log('  first unclamped indexed win: ' + (crossover ?? 'none') + ' (INDEX_CROSSOVER = ' + INDEX_CROSSOVER + ')');
}

runCrossoverSweep();
