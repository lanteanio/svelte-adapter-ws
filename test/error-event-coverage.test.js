import { afterEach, describe, expect, it } from 'vitest';
import { spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { relativeImports } from '../scripts/check-tracked-imports.js';
import { fileURLToPath } from 'node:url';
import { scanEmittedEvents, findUnindexedFailures, findGhostRegistryEntries } from '../scripts/error-event-coverage.js';

const root = fileURLToPath(new URL('../', import.meta.url));
const fixtures = [];
afterEach(() => {
	for (const directory of fixtures.splice(0)) {
		rmSync(directory, { recursive: true, force: true });
		expect(existsSync(directory)).toBe(false);
	}
});
const check = directory => spawnSync(process.execPath, ['scripts/render-error-docs.js', '--check'], { cwd: directory, encoding: 'utf8' });
const references = [
	'[Client](https://github.com/lanteanio/svelte-realtime/blob/dev/docs/errors.md)',
	'[Extensions](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/main/docs/errors.md)'
].join('\n');

// Mutations must never touch the production source tree: other test workers
// enumerate it for reachability checks and real-runtime payload builds.
function fixture(source, entries = []) {
	// The isolated checker uses the repository's installed Markdown parser.
	const directory = mkdtempSync(join(root, '.error-event-coverage-'));
	fixtures.push(directory);
	const registry = join(root, 'src/runtime/error-registry.js');
	const modules = new Set([join(root, 'scripts/render-error-docs.js')]);
	for (const sourcePath of modules) {
		const target = join(directory, relative(root, sourcePath));
		mkdirSync(dirname(target), { recursive: true });
		copyFileSync(sourcePath, target);
		for (const { specifier } of relativeImports(readFileSync(sourcePath, 'utf8'))) {
			const dependency = resolve(dirname(sourcePath), specifier.replace(/[?#].*$/, ''));
			if (dependency !== registry) modules.add(dependency);
		}
	}
	mkdirSync(join(directory, 'docs'));
	writeFileSync(join(directory, 'package.json'), JSON.stringify({ type: 'module' }));
	writeFileSync(join(directory, 'docs/errors.md'), references);
	writeFileSync(join(directory, 'src/runtime/error-registry.js'),
		'export const ADAPTER_ERROR_IDS = ' + JSON.stringify(Object.fromEntries(entries.map((entry) => [entry.id.replace('ADAPTER-ERR-', '').replaceAll('-', '_'), entry.id]))) + ';\n' +
		'export const ADAPTER_ERROR_REGISTRY = ' + JSON.stringify(entries) + ';\n');
	writeFileSync(join(directory, 'src/runtime/fixture.js'), source);
	return directory;
}

const indexedEntry = {
	id: 'ADAPTER-ERR-FIXTURE', anchor: 'adapter-err-fixture',
	event: 'runtime.fixture.failed', code: null, emission: 'direct',
	component: 'runtime.fixture', severity: 'error', problemPrefix: 'Fixture failed.',
	messagePrefix: '[lantean/diagnostic source=svelte-adapter-ws component=runtime.fixture event=runtime.fixture.failed severity=error] Fixture failed.',
	cause: 'The fixture failed.', consequence: 'The fixture operation stops.',
	automaticRecovery: 'No automatic recovery.', nextAction: 'Repair the fixture.',
	help: 'docs/errors.md#adapter-err-fixture', sources: ['src/runtime/fixture.js']
};
const indexedSource = "emitOperationalEvent({ component: 'runtime.fixture', event: 'runtime.fixture.failed', severity: 'error' });\n";

describe('production diagnostic coverage', () => {
	it('scans the runtime, dev server and testing entry points', () => {
		const scan = scanEmittedEvents();
		expect(scan.events.length).toBeGreaterThan(0);
		const sources = new Set(scan.events.flatMap((event) => event.sources));
		for (const file of ['src/runtime/handler/realtime.js', 'src/vite.js', 'src/testing.js']) expect(sources.has(file), file).toBe(true);
		expect(sources.has('src/runtime/error-registry.js')).toBe(false);
		expect(findUnindexedFailures(scan)).toEqual([]);
		expect(findGhostRegistryEntries(undefined, scan)).toEqual([]);
	});

});

describe('isolated diagnostic coverage fixtures', () => {
	it.each(['src/observability.js', 'src/vite.js', 'src/testing.js'])('rejects an uncatalogued failure emitted from %s', (source) => {
		const directory = fixture('');
		writeFileSync(join(directory, source), indexedSource);
		const result = check(directory);
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('runtime.fixture.failed');
		expect(result.stderr).toContain('emitted by ' + source);
		expect(result.stderr).toContain('failure with no entry');
		expect(readFileSync(join(directory, 'docs/errors.md'), 'utf8')).toBe(references);
	});

	it.each(['warn', 'warning', 'error', 'fatal'])('fails the reference check for a new %s event', (severity) => {
		const directory = fixture(`emitOperationalEvent({ component: 'runtime.fixture', event: 'runtime.fixture.failed', severity: '${severity}' });\n`);
		const result = check(directory);
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('runtime.fixture.failed');
		expect(result.stderr).toContain('failure with no entry');
		expect(readFileSync(join(directory, 'docs/errors.md'), 'utf8')).toBe(references);
	});

	it('requires an index when severity is not a literal', () => {
		const directory = fixture("emitOperationalEvent({ component: 'runtime.fixture', event: 'runtime.fixture.dynamic', severity });\n");
		const result = check(directory);
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('runtime.fixture.dynamic (severity not a literal');
		expect(result.stderr).toContain('failure with no entry');
	});

	it('permits new informational events without changing the reference', () => {
		const directory = fixture("emitOperationalEvent({ component: 'runtime.fixture', event: 'runtime.fixture.ready', severity: 'info' });\n");
		const result = check(directory);
		expect(result.stderr).toBe('');
		expect(result.status).toBe(0);
		expect(readFileSync(join(directory, 'docs/errors.md'), 'utf8')).toBe(references);
	});

	it('rejects a registry entry without an emission', () => {
		const directory = fixture('', [indexedEntry]);
		const result = check(directory);
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('ADAPTER-ERR-FIXTURE: event runtime.fixture.failed is not emitted');
	});

	it('requires the reference to cover every indexed failure', () => {
		const directory = fixture(indexedSource, [indexedEntry]);
		const result = check(directory);
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('ADAPTER-ERR-FIXTURE: missing help section');
	});

	it.each(['cause', 'consequence', 'automaticRecovery', 'nextAction'])('rejects an indexed entry with blank %s guidance', (field) => {
		const directory = fixture(indexedSource, [{ ...indexedEntry, [field]: '  ' }]);
		const result = check(directory);
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('ADAPTER-ERR-FIXTURE: missing ' + field);
		expect(readFileSync(join(directory, 'docs/errors.md'), 'utf8')).toBe(references);
	});
});
