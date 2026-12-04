import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parse } from 'yaml';

const read = (file) => readFileSync(new URL('../' + file, import.meta.url), 'utf8');
const support = JSON.parse(read('.github/ci-support.json'));
const pkg = JSON.parse(read('package.json'));
const { jobs } = parse(read('.github/workflows/ci.yml'));
const today = new Date().toISOString().slice(0, 10);
const floor = /^>=(\d+)\.\d+\.\d+$/.exec(pkg.engines.node);
const majors = Array.from({ length: (support.newestLts - Number(floor?.[1])) / 2 + 1 },
	(_, index) => Number(floor[1]) + 2 * index);
const linux = majors.map((major) => major + '.x');

describe('supported runtime and application CI', () => {
	it('tests the pinned baseline and every maintained major starting at the engine floor', () => {
		expect(floor).toBeTruthy();
		expect(support.newestLts).toBe(majors.at(-1));
		expect(Object.keys(support.nodeEol).map(Number)).toEqual(majors);
		expect(majors).toContain(+support.baseline.split('.')[0]);
		expect(support.baseline).toMatch(/^\d+\.\d+\.\d+$/);
		expect(today <= support.reviewBy, 'refresh .github/ci-support.json').toBe(true);
		for (const date of Object.values(support.nodeEol)) expect(date > today, 'Node EOL ' + date).toBe(true);
		expect(jobs.test.strategy.matrix).toEqual({ node: [support.baseline, ...linux] });
		expect(jobs.test['runs-on']).toBe('ubuntu-latest');
		const nodeSteps = jobs.test.steps.filter(s => s.uses?.startsWith('actions/setup-node@'));
		expect(nodeSteps).toHaveLength(1);
		expect(nodeSteps[0].with['node-version']).toBe('${{ matrix.node }}');
		expect(jobs.test.steps).toContainEqual(expect.objectContaining({ 'working-directory': 'test/fixture', run: 'npm install --no-audit --no-fund' }));
		expect(jobs.test.steps).toContainEqual(expect.objectContaining({ run: 'npm test', env: { UWS_SRC: '${{ github.workspace }}/uws-oracle' } }));
		expect(jobs.test.steps).toContainEqual(expect.objectContaining({ with: expect.objectContaining({ repository: 'lanteanio/svelte-adapter-uws', path: 'uws-oracle', 'fetch-depth': 0 }) }));
	});

	it('keeps every setup-node leg within the maintained runtime lines', () => {
		for (const job of Object.values(jobs)) {
			for (const step of job.steps.filter(s => s.uses?.startsWith('actions/setup-node@'))) {
				const node = step.with['node-version'];
				expect(step.with['check-latest']).toBe(true);
				const versions = node === '${{ matrix.node }}' ? job.strategy.matrix.node : [node];
				for (const version of versions) expect(majors).toContain(+version.split('.')[0]);
			}
		}
	});

	it('documents the Node matrix and each consumer profile', () => {
		const readme = read('README.md');
		const rolling = new Intl.ListFormat('en-GB').format(majors.map(String));
		expect(readme.replace(/\s+/g, ' ')).toContain(
			'Linux CI runs the full runtime suite and the pinned lead parity oracle on Node ' +
			`${support.baseline} and the latest patches of Node ${rolling}.`
		);
		for (const [name, profile] of Object.entries(support.profiles)) {
			const row = [name, profile.kit, profile.svelte, profile.vite, profile.plugin, profile.ws];
			expect(readme.split(/\r?\n/)).toContain('| ' + row.join(' | ') + ' |');
		}
	});

	it('executes each consumer profile on each rolling Node line', () => {
		expect(jobs.peers.strategy.matrix).toEqual({ node: linux, profile: Object.keys(support.profiles) });
		expect(jobs.peers['runs-on']).toBe('ubuntu-latest');
		const nodeSteps = jobs.peers.steps.filter(s => s.uses?.startsWith('actions/setup-node@'));
		expect(nodeSteps).toHaveLength(1);
		expect(nodeSteps[0].with['node-version']).toBe('${{ matrix.node }}');
		expect(jobs.peers.steps).toContainEqual(expect.objectContaining({ run: 'npm run test:peers -- "${{ matrix.profile }}"' }));
	});

	it('exercises the exact floor and rolling release of every declared peer and transport major', () => {
		const ranges = { kit: pkg.peerDependencies['@sveltejs/kit'], svelte: pkg.peerDependencies.svelte, ws: pkg.dependencies.ws };
		const floors = Object.fromEntries(Object.entries(ranges).map(([field, range]) => [field, range.split(' || ').map(part => {
			expect(part).toMatch(/^\^\d+\.\d+\.\d+$/);
			return part.slice(1);
		})]));
		// Kit declares Vite compatibility. Its prerelease floors are exercised at
		// the first stable release of that major.
		const kit = JSON.parse(read('node_modules/@sveltejs/kit/package.json'));
		floors.vite = kit.peerDependencies.vite.split(' || ').map(part => {
			const floor = /^\^(\d+\.\d+\.\d+)(?:-[\w.-]+)?$/.exec(part);
			expect(floor, part).toBeTruthy();
			return floor[1];
		});
		for (const [field, versions] of Object.entries(floors)) {
			const profiles = Object.entries(support.profiles);
			const tested = profiles.map(([, profile]) => profile[field]);
			const majors = new Set(versions.map(version => version.split('.')[0]));
			const lifecycle = support.lifecycle[field];
			expect(lifecycle.source).toMatch(/^https:\/\//);
			expect(new Set(Object.keys(lifecycle.lines))).toEqual(majors);
			expect(new Set(tested.map(version => version.split('.')[0]))).toEqual(majors);
			for (const major of majors) {
				const line = lifecycle.lines[major];
				if (line.eol !== null) expect(line.eol).toMatch(/^\d{4}-\d{2}-\d{2}$/);
				if (field === 'vite') {
					const age = Math.max(...majors) - Number(major);
					const tiers = ['current', 'important-fix-backports', 'security-backports'];
					expect(line.status).toBe(tiers[age] ?? 'compatibility-only');
				} else {
					expect(line.status).toBe(line.eol === null ? 'unscheduled' : 'scheduled');
				}
				if (line.status === 'compatibility-only') {
					expect(line.eol !== null && line.eol <= today).toBe(true);
					const using = profiles.filter(([, profile]) => profile[field].split('.')[0] === major);
					expect(using.map(([name]) => name).sort()).toEqual([...line.profiles].sort());
				} else {
					expect(line.eol === null || line.eol > today, field + ' ' + major + ' EOL').toBe(true);
				}
			}
			for (const floor of versions) {
				expect(tested, field + ' floor').toContain(floor);
				expect(tested, field + ' rolling').toContain(floor.split('.')[0] + '.x');
			}
		}
	});
});
