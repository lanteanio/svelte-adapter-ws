import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parse } from 'yaml';

const read = (file) => readFileSync(new URL('../' + file, import.meta.url), 'utf8');
const support = JSON.parse(read('.github/ci-support.json'));
const pkg = JSON.parse(read('package.json'));
const { jobs } = parse(read('.github/workflows/ci.yml'));
const floor = Number(pkg.engines.node.match(/\d+/)[0]);
const nodes = jobs.test.strategy.matrix.node;
const linux = nodes.filter(version => version.endsWith('.x'));

describe('supported runtime and application CI', () => {
	it('runs the suite on a pinned patch of the oldest supported major and on each rolling Node line', () => {
		const majors = linux.map(version => parseInt(version, 10));
		expect(majors).toContain(floor);
		for (let major = floor; major <= Math.max(...majors); major += 2) {
			expect(majors).toContain(major);
		}
		expect(nodes.some(version => /^\d+\.\d+\.\d+$/.test(version) && parseInt(version, 10) === floor)).toBe(true);
		expect(jobs.test.steps.some(step => step.run?.includes('npm test'))).toBe(true);
	});

	it.each(['test', 'peers'])('installs the selected Node version in %s', (job) => {
		const setup = jobs[job].steps.find(step => step.uses?.startsWith('actions/setup-node@'));
		expect(setup?.with['node-version']).toBe('${{ matrix.node }}');
	});

	it('executes each consumer profile on each rolling Node line', () => {
		const matrix = jobs.peers.strategy.matrix;
		expect(new Set(matrix.node)).toEqual(new Set(linux));
		expect(new Set(matrix.profile)).toEqual(new Set(Object.keys(support.profiles)));
		expect(jobs.peers.steps.some(step => step.run?.includes('test:peers') && step.run.includes('${{ matrix.profile }}'))).toBe(true);
	});

	it('exercises the exact floor and rolling release of every declared peer and transport major', () => {
		const ranges = { kit: pkg.peerDependencies['@sveltejs/kit'], svelte: pkg.peerDependencies.svelte, ws: pkg.dependencies.ws };
		const floors = Object.fromEntries(Object.entries(ranges).map(([field, range]) => [field, range.split(' || ').map(part => {
			expect(part).toMatch(/^\^\d+\.\d+\.\d+$/);
			return part.slice(1);
		})]));
		// Kit declares Vite compatibility. Its prerelease floors are exercised at
		// the first stable release of that major.
		const kits = ['test/fixture', 'test/fixtures/kit3'].map(dir => JSON.parse(read(dir + '/package-lock.json')).packages['node_modules/@sveltejs/kit']);
		floors.vite = kits.flatMap(kit => kit.peerDependencies.vite.split(' || ')).map(part => {
			const floor = /^\^(\d+\.\d+\.\d+)(?:-[\w.-]+)?$/.exec(part);
			expect(floor, part).toBeTruthy();
			return floor[1];
		});
		for (const [field, versions] of Object.entries(floors)) {
			const profiles = Object.entries(support.profiles);
			const tested = profiles.map(([, profile]) => profile[field]);
			for (const floor of versions) {
				expect(tested, field + ' floor').toContain(floor);
				expect(tested, field + ' rolling').toContain(floor.split('.')[0] + '.x');
			}
		}
	});
});
