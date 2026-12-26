import { existsSync, globSync, readFileSync, realpathSync } from 'node:fs';
import { join, posix } from 'node:path';
import { fileURLToPath } from 'node:url';
import { availableParallelism, tmpdir } from 'node:os';
import { defineConfig } from 'vitest/config';
import { moduleImports } from './scripts/check-tracked-imports.js';

// `**/node_modules/**`, not `node_modules/**`. And `test/fixture/**`
// specifically: the fixture is a SvelteKit app with its own sources and build
// output, and collecting inside it would run third-party suites as part of this
// repository's run.
const EXCLUDE = ['source/**', '**/node_modules/**', 'bench/**', 'test/e2e/**', 'test/fixture/**'];

// The suites that boot a real Vite dev server in the test process. Vite 8
// hands its resolve options to rolldown's native binding, which refuses a
// RegExp made in another realm - and a vm pool evaluates every module, Vite
// included, inside the test file's own context. These run in plain forks.
// Follow helpers too, since a test may boot the server indirectly.
const root = fileURLToPath(new URL('.', import.meta.url));
const imports = new Map();
function usesVite(file, seen = new Set()) {
	if (seen.has(file)) return false;
	seen.add(file);
	if (!imports.has(file)) {
		imports.set(file, moduleImports(readFileSync(join(root, file), 'utf8')));
	}
	return imports.get(file).some(({ specifier }) => {
		if (specifier === 'vite') return true;
		if (!specifier.startsWith('.')) return false;
		const dep = posix.join(posix.dirname(file), specifier.replace(/[?#].*$/, ''));
		return dep.startsWith('test/') && /\.m?js$/.test(dep) && existsSync(join(root, dep)) && usesVite(dep, seen);
	});
}
const VITE_DEV_SUITES = globSync('test/**/*.test.js', { cwd: root, exclude: EXCLUDE })
	.map(file => file.replaceAll('\\', '/'))
	.filter(file => usesVite(file));

// buildRuntime() copies src/runtime into a unique saw-rt-* temp directory per
// call (~250 across a full run) and deletes it on cleanup; adapter build tests
// create and delete test/.tmp-adapt-* directories. Without eviction, Vite's
// module graph retains every dead temp file's transformed code and inline
// source map in the vitest main process (~15 MB per runtime copy, >4 GB over
// the full suite). Drop ephemeral directory nodes across every Vitest
// project's Vite server once their directory has been removed from disk. Never
// evict live directories during normal runs (evicting a live module causes
// Vite's ModuleRunner to re-evaluate it on subsequent imports); only enforce a
// leak cap far above active worker concurrency.
const CASE_INSENSITIVE_FS = process.platform === 'win32';
const EPHEMERAL_DIR = /^(.*\/(?:saw-rt-[^/]+|\.tmp-adapt-[^/]+))/;
const MAX_LEAKED_TEMP_DIRS = Math.max(64, (typeof availableParallelism === 'function' ? availableParallelism() : 4) * 4);

/** @param {string} p */
function canonicalKey(p) {
	return CASE_INSENSITIVE_FS ? p.toLowerCase() : p;
}

/** @param {string} p */
function toPrefix(p) {
	return p.replace(/\\/g, '/').replace(/\/+$/, '') + '/';
}

const TMP_PREFIXES = (() => {
	const raw = tmpdir();
	/** @type {Set<string>} */
	const set = new Set([canonicalKey(toPrefix(raw))]);
	try {
		const real = (realpathSync.native ?? realpathSync)(raw);
		set.add(canonicalKey(toPrefix(real)));
	} catch { /* tmpdir always exists, fallback to raw */ }
	return [...set];
})();

/** @param {string | null | undefined} value */
function normalizeFsPath(value) {
	if (typeof value !== 'string') return '';
	let s = value.replace(/\\/g, '/');
	if (s.startsWith('/@fs/')) {
		s = s.slice(4);
		if (/^\/[A-Za-z]:\//.test(s)) s = s.slice(1);
	}
	const q = s.indexOf('?');
	return q === -1 ? s : s.slice(0, q);
}

/** @param {string | null | undefined} value */
function ephemeralRoot(value) {
	const s = normalizeFsPath(value);
	if (!s) return null;
	const m = EPHEMERAL_DIR.exec(s);
	if (m) return m[1];
	const key = canonicalKey(s);
	for (const prefix of TMP_PREFIXES) {
		if (key.startsWith(prefix)) {
			const rest = s.slice(prefix.length);
			const slash = rest.indexOf('/');
			return slash === -1 ? null : s.slice(0, prefix.length + slash);
		}
	}
	return null;
}

/** @returns {import('vite').Plugin} */
function evictTempRuntimes() {
	/** @type {Set<import('vite').ViteDevServer>} */
	const servers = new Set();
	/** @type {Map<string, string>} canonicalKey -> original filesystem path */
	const seenTemp = new Map();
	/** @type {ReturnType<typeof setInterval> | null} */
	let timer = null;

	/** @param {Set<string>} targetKeys */
	function evictRoots(targetKeys) {
		if (servers.size === 0 || targetKeys.size === 0) return;
		for (const server of servers) {
			const envs = Object.values(server.environments ?? {});
			for (const env of envs) {
				const mg = /** @type {any} */ (env)?.moduleGraph;
				if (!mg) continue;
				/** @type {Set<any>} */
				const mods = new Set();
				for (const [id, mod] of mg.idToModuleMap) {
					const root = ephemeralRoot(mod?.file ?? id);
					if (root !== null && targetKeys.has(canonicalKey(root))) mods.add(mod);
				}
				for (const mod of mods) {
					if (mod.id != null) mg.idToModuleMap.delete(mod.id);
					if (mod.url != null) mg.urlToModuleMap?.delete(mod.url);
					const etag = mod.transformResult?.etag;
					if (etag) mg.etagToModuleMap?.delete(etag);
					if (mod.file != null) {
						const byFile = mg.fileToModulesMap?.get(mod.file);
						if (byFile) {
							byFile.delete(mod);
							if (byFile.size === 0) mg.fileToModulesMap.delete(mod.file);
						}
					}
					for (const imp of mod.importers ?? []) imp.importedModules?.delete(mod);
					for (const dep of mod.importedModules ?? []) dep.importers?.delete(mod);
					mod.importers?.clear?.();
					mod.importedModules?.clear?.();
					mod.transformResult = null;
					mod.invalidationState = null;
					mod.ssrModule = null;
					mod.ssrError = null;
					mg._hasResolveFailedErrorModules?.delete?.(mod);
				}
				if (mg._unresolvedUrlToModuleMap) {
					for (const [url, mod] of mg._unresolvedUrlToModuleMap) {
						const root = ephemeralRoot(url);
						if (mods.has(mod) || (root !== null && targetKeys.has(canonicalKey(root)))) {
							mg._unresolvedUrlToModuleMap.delete(url);
						}
					}
				}
			}
		}
		for (const key of targetKeys) seenTemp.delete(key);
	}

	function sweep() {
		if (servers.size === 0 || seenTemp.size === 0) return;
		/** @type {Set<string>} */
		const toEvict = new Set();
		for (const [key, dir] of seenTemp) {
			if (!existsSync(dir)) toEvict.add(key);
		}
		if (seenTemp.size - toEvict.size > MAX_LEAKED_TEMP_DIRS) {
			let excess = seenTemp.size - toEvict.size - MAX_LEAKED_TEMP_DIRS;
			for (const key of seenTemp.keys()) {
				if (excess <= 0) break;
				if (!toEvict.has(key)) {
					toEvict.add(key);
					excess--;
				}
			}
		}
		evictRoots(toEvict);
	}

	return {
		name: 'svelte-adapter-ws-evict-temp-runtimes',
		configureServer(server) {
			servers.add(server);
			if (timer === null) {
				timer = setInterval(sweep, 5000);
				timer.unref();
			}
			const origClose = server.close.bind(server);
			server.close = async () => {
				servers.delete(server);
				if (servers.size === 0 && timer !== null) {
					clearInterval(timer);
					timer = null;
				}
				return origClose();
			};
		},
		load(id) {
			const temp = ephemeralRoot(id);
			if (temp !== null) {
				const key = canonicalKey(temp);
				const isNew = !seenTemp.has(key);
				seenTemp.delete(key);
				seenTemp.set(key, temp);
				if (isNew) sweep();
			}
			return null;
		}
	};
}

const fixtureRoot = join(root, 'test/fixture/').replaceAll('\\', '/');
const builtJavaScript = /^build(?:-[^/]+)?\/.*\.js$/;
let trimFixtureMaps = false;

export default defineConfig({
	plugins: [
		evictTempRuntimes(),
		{
			name: 'built-fixture-source-maps',
			enforce: 'post',
			configureVitest({ vitest }) {
				trimFixtureMaps = !vitest.config.watch;
			},
			transform(code, id) {
				// Each compiled fixture already has its own source maps on disk.
				// Vitest's inlined copy would stay in the main process for the whole
				// run, for every variant.
				if (!trimFixtureMaps || !id.startsWith(fixtureRoot)) return;
				const [relative] = id.slice(fixtureRoot.length).split('?', 1);
				if (builtJavaScript.test(relative)) {
					return { code, map: { mappings: '' } };
				}
			}
		},
		{
			name: 'windows-test-workers',
			config(config) {
				// Parallel copies and imports of server builds can exhaust the
				// test deadlines on Windows. Set the default only on the root.
				// A project-level maxWorkers would override the CLI flag.
				if (process.platform !== 'win32' || config.test?.name || config.test?.maxWorkers != null) return;
				return { test: { maxWorkers: Math.max(1, Math.min(3, availableParallelism() - 1)) } };
			}
		}
	],
	// Dependency discovery and pre-bundling buy nothing here: modules load
	// through Node's own resolver.
	optimizeDeps: {
		noDiscovery: true,
		include: []
	},
	server: {
		// Generated runtime modules are immutable until the fixture removes its
		// entire directory. Watching those unlinks queues a full invalidation
		// for every import. The temp graph sweep above already handles disposal.
		watch: { ignored: ['**/source/**', '**/bench/**', '**/saw-rt-*', '**/saw-rt-*/**'] },
		fs: { deny: ['source'] }
	},
	test: {
		// Expose `global.gc` so the real-server leak harness runs instead of
		// gating itself off. Set here rather than in NODE_OPTIONS because an
		// inline environment assignment in an npm script does not carry across
		// Windows. The flag only publishes the collection hook; it does not
		// change how V8 collects, so no other suite's behaviour moves.
		execArgv: ['--expose-gc'],
		// Recycle vmForks workers before dead VM contexts accumulate past a
		// 16 GB CI runner's budget. Must sit at the root test config: Vitest
		// reads vmMemoryLimit from root config rather than per-project config,
		// and its default derives from host totalmem which overshoots inside a
		// cgroup or on Node 24/26.
		vmMemoryLimit: '512Mb',
		// Build up to three fixture variants at a time before any test starts.
		// Without this every suite that needs a build races the others for one
		// on-disk lock, and the losers sleep-poll through somebody else's
		// `vite build` - which on a loaded machine becomes a failure that only
		// reproduces under full parallelism. See the helper.
		globalSetup: ['./test/helpers/global-setup.js'],
		// Reset application modules before capturing globals and cleanup registries.
		// Restore browser globals and stop runtimes each file leaves behind.
		setupFiles: ['./test/helpers/reset-modules.js', './test/helpers/restore-globals.js', './test/helpers/stop-leaked-runtimes.js'],
		sequence: { setupFiles: 'list' },
		testTimeout: 15000,
		hookTimeout: 15000,
		// buildRuntime({ native: true }) payloads are plain ES modules.
		server: { deps: { external: [/\/saw-rt-native-/] } },
		projects: [
			{
				extends: true,
				test: {
					name: 'runtime',
					include: ['test/**/*.test.js'],
					exclude: [...EXCLUDE, ...VITE_DEV_SUITES],
					// Keep real servers in killable processes. The ordered setup resets
					// application modules and shared registries between VM files.
					pool: 'vmForks'
				}
			},
			{
				extends: true,
				test: {
					name: 'vite-dev',
					include: VITE_DEV_SUITES,
					exclude: EXCLUDE,
					pool: 'forks'
				}
			}
		]
	}
});
