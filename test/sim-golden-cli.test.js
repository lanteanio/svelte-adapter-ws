import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, it, onTestFinished } from 'vitest';

it('reports a changed simulation seed without rewriting it until an explicit update', () => {
	const cwd = mkdtempSync(join(tmpdir(), 'sim-golden-'));
	onTestFinished(() => rmSync(cwd, { recursive: true, force: true }));
	const script = fileURLToPath(new URL('../scripts/sim-golden.js', import.meta.url));
	const run = (...args) => spawnSync(process.execPath, [script, ...args], { cwd, encoding: 'utf8' });
	const file = join(cwd, 'test/dst-goldens/adapter-cluster.golden.json');
	const initial = run('--update');
	expect(initial.status, initial.stderr).toBe(0);
	const cluster = JSON.parse(readFileSync(file, 'utf8'));
	expect(cluster.swarm).toMatchObject({ faultMode: 'off', base: { workers: 3 } });
	cluster.entries[0].fingerprint = 'changed';
	const changed = JSON.stringify(cluster);
	writeFileSync(file, changed);
	const check = run();
	expect(check.status).toBe(1);
	expect(check.stderr).toContain('adapter-cluster: 1:changed');
	expect(readFileSync(file, 'utf8')).toBe(changed);

	const update = run('--update');
	expect(update.status, update.stderr).toBe(0);
	const restored = run();
	expect(restored.status, restored.stderr).toBe(0);
	expect(restored.stdout).toContain('adapter-single: 40/40');
	expect(restored.stdout).toContain('adapter-cluster: 40/40');
	expect(restored.stdout).toContain('adapter-cluster: 40/40 faulted runs reproduced');

	const clean = JSON.parse(readFileSync(file, 'utf8'));
	clean.swarm.faultProfile = {};
	writeFileSync(file, JSON.stringify(clean));
	const noFaults = run();
	expect(noFaults.status).toBe(1);
	expect(noFaults.stderr).toContain('no effect on the cluster');
}, 60000);
