import { execFileSync } from 'node:child_process';
import { availableParallelism } from 'node:os';
import { expect, it } from 'vitest';

it('applies the Windows worker limit to every pool and honors an explicit count', () => {
	const env = { ...process.env };
	delete env.VITEST_MAX_WORKERS;
	const result = execFileSync(process.execPath, ['--input-type=module', '-e', `
		import { createVitest, parseCLI } from 'vitest/node';
		const counts = [];
		for (const cli of ['vitest run', 'vitest run --maxWorkers=5']) {
			const runner = await createVitest('test', parseCLI(cli).options);
			counts.push(runner.projects.map(project => project.config.maxWorkers ?? runner.config.maxWorkers));
			await runner.close();
		}
		console.log(JSON.stringify(counts));
	`], { encoding: 'utf8', env, windowsHide: true });
	const [defaults, explicit] = JSON.parse(result);
	const expected = process.platform === 'win32' ? Math.max(1, Math.min(3, availableParallelism() - 1)) : null;
	expect(defaults.length).toBeGreaterThan(0);
	expect(defaults).toEqual(defaults.map(() => expected));
	expect(explicit).toEqual(defaults.map(() => 5));
}, 120000);
