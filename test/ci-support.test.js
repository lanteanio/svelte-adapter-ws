import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parse } from 'yaml';

const read = (file) => readFileSync(new URL('../' + file, import.meta.url), 'utf8');
const support = JSON.parse(read('.github/ci-support.json'));
const pkg = JSON.parse(read('package.json'));
const { jobs } = parse(read('.github/workflows/ci.yml'));
const today = new Date().toISOString().slice(0, 10);
const majors = Object.keys(support.nodeEol).map(Number);
const linux = majors.map((major) => major + '.x');

describe('supported runtime and application CI', () => {
	it('tests the pinned baseline and every maintained major starting at the engine floor', () => {
		const floor = /^>=(\d+)\.\d+\.\d+$/.exec(pkg.engines.node);
		expect(floor).toBeTruthy();
		for (let major = +floor[1]; major <= Math.max(...majors); major += 2) {
			expect(majors).toContain(major);
		}
		expect(majors).toContain(+support.baseline.split('.')[0]);
		expect(support.baseline).toMatch(/^\d+\.\d+\.\d+$/);
		expect(today <= support.reviewBy, 'refresh .github/ci-support.json').toBe(true);
		for (const date of Object.values(support.nodeEol)) expect(date > today, 'Node EOL ' + date).toBe(true);
		expect(jobs.test.strategy.matrix).toEqual({ node: [support.baseline, ...linux] });
		expect(jobs.test['runs-on']).toBe('ubuntu-latest');
		expect(jobs.test.steps.find(s => s.uses?.startsWith('actions/setup-node@')).with['node-version']).toBe('${{ matrix.node }}');
		expect(jobs.test.steps).toContainEqual(expect.objectContaining({ 'working-directory': 'test/fixture', run: 'npm install --no-audit --no-fund' }));
		expect(jobs.test.steps).toContainEqual(expect.objectContaining({ run: 'npm test', env: { UWS_SRC: '${{ github.workspace }}/uws-oracle' } }));
		expect(jobs.test.steps).toContainEqual(expect.objectContaining({ with: expect.objectContaining({ repository: 'lanteanio/svelte-adapter-uws', path: 'uws-oracle', 'fetch-depth': 0 }) }));
	});

	it('keeps every setup-node leg within the maintained runtime lines', () => {
		for (const job of Object.values(jobs)) {
			for (const step of job.steps.filter(s => s.uses?.startsWith('actions/setup-node@'))) {
				const node = step.with['node-version'];
				const versions = node === '${{ matrix.node }}' ? job.strategy.matrix.node : [node];
				for (const version of versions) expect(majors).toContain(+version.split('.')[0]);
			}
		}
	});

	it('documents the versions selected in every consumer profile', () => {
		const readme = read('README.md');
		for (const [name, profile] of Object.entries(support.profiles)) {
			const row = [name, profile.kit, profile.svelte, profile.vite, profile.plugin, profile.ws];
			expect(readme.split(/\r?\n/)).toContain('| ' + row.join(' | ') + ' |');
		}
	});

	it('executes each consumer profile on each rolling Node line', () => {
		expect(jobs.peers.strategy.matrix).toEqual({ node: linux, profile: Object.keys(support.profiles) });
		expect(jobs.peers['runs-on']).toBe('ubuntu-latest');
		expect(jobs.peers.steps.find(s => s.uses?.startsWith('actions/setup-node@')).with['node-version']).toBe('${{ matrix.node }}');
		expect(jobs.peers.steps).toContainEqual(expect.objectContaining({ run: 'npm run test:peers -- "${{ matrix.profile }}"' }));
	});

	it('exercises the exact floor and rolling release of every declared peer and transport major', () => {
		const ranges = { kit: pkg.peerDependencies['@sveltejs/kit'], svelte: pkg.peerDependencies.svelte, ws: pkg.dependencies.ws };
		const floors = Object.fromEntries(Object.entries(ranges).map(([field, range]) => [field, range.split(' || ').map(part => {
			expect(part).toMatch(/^\^\d+\.\d+\.\d+$/);
			return part.slice(1);
		})]));
		floors.vite = support.viteFloors;
		for (const [field, versions] of Object.entries(floors)) {
			const tested = Object.values(support.profiles).map(profile => profile[field]);
			expect(new Set(tested.map(version => version.split('.')[0]))).toEqual(new Set(versions.map(version => version.split('.')[0])));
			for (const floor of versions) {
				expect(tested, field + ' floor').toContain(floor);
				expect(tested, field + ' rolling').toContain(floor.split('.')[0] + '.x');
			}
		}
	});
});
