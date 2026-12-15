import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const script = join(root, 'scripts', 'siblings.js');

/** @param {string[]} args @param {string} [cwd] @param {Record<string, string>} [extraEnv] */
function runSiblings(args, cwd = root, extraEnv = {}) {
	return execFileSync(process.execPath, [script, ...args], {
		cwd,
		encoding: 'utf8',
		env: {
			...process.env,
			GIT_CONFIG_GLOBAL: process.platform === 'win32' ? 'NUL' : '/dev/null',
			...extraEnv
		}
	});
}

describe('scripts/siblings.js', () => {
	it('reports cleanly when run against svelte-adapter-ws itself', () => {
		const out = runSiblings([]);
		expect(out).toContain('svelte-adapter-ws depends on no family package; nothing to do');
		const status = runSiblings(['--status']);
		expect(status).toContain('depends on no family package');
	});

	it('recognizes all 5 family packages including svelte-adapter-ws and svelte-adapter-bunserve', () => {
		const dir = mkdtempSync(join(tmpdir(), 'siblings-status-'));
		try {
			writeFileSync(join(dir, 'package.json'), JSON.stringify({
				name: 'demo-app',
				dependencies: {
					'svelte-adapter-ws': '0.0.2-next.0',
					'svelte-adapter-bunserve': '0.0.2-next.0',
					'svelte-realtime': '0.6.0-next.0'
				}
			}));
			const out = runSiblings(['--status', '--for', dir]);
			expect(out).toContain('svelte-adapter-ws not installed (registry)');
			expect(out).toContain('svelte-adapter-bunserve not installed (registry)');
			expect(out).toContain('svelte-realtime not installed (registry)');
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('preserves existing .siblings.json entries on --only and handles paths with spaces', () => {
		const base = mkdtempSync(join(tmpdir(), 'siblings space '));
		const fakeRoot = join(base, 'family root');
		const wsRepo = join(fakeRoot, 'svelte-adapter-ws');
		const bunRepo = join(fakeRoot, 'svelte-adapter-bunserve');
		const appDir = join(base, 'consumer app');
		try {
			for (const [dir, name, version] of [
				[wsRepo, 'svelte-adapter-ws', '0.0.2-next.0'],
				[bunRepo, 'svelte-adapter-bunserve', '0.0.2-next.0']
			]) {
				mkdirSync(dir, { recursive: true });
				writeFileSync(join(dir, 'package.json'), JSON.stringify({ name, version, type: 'module', main: 'index.js' }, null, 2) + '\n');
				writeFileSync(join(dir, 'index.js'), `export const pkg = ${JSON.stringify(name)};\n`);
				const gitEnv = {
					...process.env,
					GIT_CONFIG_GLOBAL: process.platform === 'win32' ? 'NUL' : '/dev/null',
					GIT_AUTHOR_NAME: 'Test',
					GIT_AUTHOR_EMAIL: 'test@example.com',
					GIT_COMMITTER_NAME: 'Test',
					GIT_COMMITTER_EMAIL: 'test@example.com'
				};
				execFileSync('git', ['init', '-q'], { cwd: dir, env: gitEnv });
				execFileSync('git', ['add', '.'], { cwd: dir, env: gitEnv });
				execFileSync('git', ['commit', '-q', '--no-verify', '-m', 'init'], { cwd: dir, env: gitEnv });
			}

			mkdirSync(join(appDir, 'node_modules'), { recursive: true });
			const appPkg = JSON.stringify({
				name: 'space-consumer',
				private: true,
				dependencies: {
					'svelte-adapter-ws': '0.0.2-next.0',
					'svelte-adapter-bunserve': '0.0.2-next.0'
				}
			}, null, 2) + '\n';
			writeFileSync(join(appDir, 'package.json'), appPkg);

			const cacheDir = join(base, 'npm cache');
			const cacheEnv = {
				npm_config_cache: cacheDir,
				NPM_CONFIG_CACHE: cacheDir,
				LOCALAPPDATA: join(base, 'local app data')
			};
			// First install both cuts into a path containing spaces.
			runSiblings(['--for', appDir, '--root', fakeRoot], root, cacheEnv);
			expect(readFileSync(join(appDir, 'package.json'), 'utf8')).toBe(appPkg);
			const initialRecord = JSON.parse(readFileSync(join(appDir, 'node_modules', '.siblings.json'), 'utf8'));
			expect(Object.keys(initialRecord).sort()).toEqual(['svelte-adapter-bunserve', 'svelte-adapter-ws']);

			// Re-installing with --only svelte-adapter-ws must preserve svelte-adapter-bunserve in .siblings.json.
			runSiblings(['--for', appDir, '--root', fakeRoot, '--only', 'svelte-adapter-ws'], root, cacheEnv);
			const mergedRecord = JSON.parse(readFileSync(join(appDir, 'node_modules', '.siblings.json'), 'utf8'));
			expect(Object.keys(mergedRecord).sort()).toEqual(['svelte-adapter-bunserve', 'svelte-adapter-ws']);
			expect(mergedRecord['svelte-adapter-bunserve'].commit).toBe(initialRecord['svelte-adapter-bunserve'].commit);
			expect(existsSync(mergedRecord['svelte-adapter-ws'].tarball)).toBe(true);

			const status = runSiblings(['--status', '--for', appDir, '--root', fakeRoot]);
			expect(status).toContain('svelte-adapter-ws 0.0.2-next.0 (local cut ');
			expect(status).toContain('svelte-adapter-bunserve 0.0.2-next.0 (local cut ');
		} finally {
			rmSync(base, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
		}
	}, 60000);
});
