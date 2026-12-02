import { existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { defineConfig } from 'vitest/config';

// `**/node_modules/**`, not `node_modules/**`. And `test/fixture/**`
// specifically: the fixture is a SvelteKit app with its own sources and build
// output, and collecting inside it would run third-party suites as part of this
// repository's run.
const EXCLUDE = ['source/**', '**/node_modules/**', 'bench/**', 'test/e2e/**', 'test/fixture/**'];

// The suites that boot a real Vite dev server in the test process. Vite 8
// hands its resolve options to rolldown's native binding, which refuses a
// RegExp made in another realm - and a vm pool evaluates every module, Vite
// included, inside the test file's own context. These run in plain forks.
const VITE_DEV_SUITES = ['test/dev-dashboard.test.js', 'test/vite-dev-request-shape.test.js', 'test/vite-origin-parity.test.js', 'test/vite-dev-request-id-carry.test.js', 'test/vite-upgrade-lifetime.test.js', 'test/resume-authorization-real.test.js', 'test/resume-authorization-open-real.test.js', 'test/cookie-safety-real.test.js', 'test/vite-auth-preflight.test.js', 'test/vite-route-config.test.js', 'test/cursor-attach-real.test.js', 'test/presence-eviction-real.test.js'];

// buildRuntime() copies src/runtime into a unique saw-rt-* temp directory per
// call (~250 across a full run) and deletes it on cleanup; adapter build tests
// create test/.tmp-adapt-* directories and fixture suites load ~25 distinct
// test/fixture/build* variants. Without eviction, Vite's module graph retains
// every dead file's transformed code and inline source map in the vitest main
// process (~15 MB per runtime copy, >4 GB over the full suite). Drop deleted
// ephemeral directories and LRU-cap live ephemeral and fixture build roots
// across every Vitest project's Vite server.
const TMP_PREFIX = tmpdir().replace(/\\/g, '/').replace(/\/+$/, '') + '/';
const EPHEMERAL_DIR = /^(.*\/(?:saw-rt-[^/]+|\.tmp-adapt-[^/]+))/;
const FIXTURE_BUILD_DIR = /^(.*\/test\/fixture\/build[^/]*)(?:\/|$)/;
const MAX_RETAINED_TEMP_DIRS = 8;
const MAX_RETAINED_FIXTURE_BUILDS = 4;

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
	if (s.startsWith(TMP_PREFIX)) {
		const rest = s.slice(TMP_PREFIX.length);
		const slash = rest.indexOf('/');
		return slash === -1 ? null : TMP_PREFIX + rest.slice(0, slash);
	}
	return null;
}

/** @param {string | null | undefined} value */
function fixtureBuildRoot(value) {
	const s = normalizeFsPath(value);
	if (!s) return null;
	const m = FIXTURE_BUILD_DIR.exec(s);
	return m ? m[1] : null;
}

/** @returns {import('vite').Plugin} */
function evictTempRuntimes() {
	/** @type {Set<import('vite').ViteDevServer>} */
	const servers = new Set();
	/** @type {Set<string>} */
	const seenTemp = new Set();
	/** @type {Set<string>} */
	const seenBuilds = new Set();
	/** @type {ReturnType<typeof setInterval> | null} */
	let timer = null;

	/** @param {Set<string>} targets */
	function evictRoots(targets) {
		if (servers.size === 0 || targets.size === 0) return;
		for (const server of servers) {
			const envs = Object.values(server.environments ?? {});
			for (const env of envs) {
				const mg = /** @type {any} */ (env)?.moduleGraph;
				if (!mg) continue;
				/** @type {Set<any>} */
				const mods = new Set();
				for (const [id, mod] of mg.idToModuleMap) {
					const path = mod?.file ?? id;
					const root = ephemeralRoot(path) ?? fixtureBuildRoot(path);
					if (root !== null && targets.has(root)) mods.add(mod);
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
						const root = ephemeralRoot(url) ?? fixtureBuildRoot(url);
						if (mods.has(mod) || (root !== null && targets.has(root))) {
							mg._unresolvedUrlToModuleMap.delete(url);
						}
					}
				}
			}
		}
		for (const dir of targets) {
			seenTemp.delete(dir);
			seenBuilds.delete(dir);
		}
	}

	function sweep() {
		if (servers.size === 0) return;
		/** @type {Set<string>} */
		const toEvict = new Set();
		for (const dir of seenTemp) {
			if (!existsSync(dir)) toEvict.add(dir);
		}
		if (seenTemp.size - toEvict.size > MAX_RETAINED_TEMP_DIRS) {
			let excess = seenTemp.size - toEvict.size - MAX_RETAINED_TEMP_DIRS;
			for (const dir of seenTemp) {
				if (excess <= 0) break;
				if (!toEvict.has(dir)) {
					toEvict.add(dir);
					excess--;
				}
			}
		}
		if (seenBuilds.size > MAX_RETAINED_FIXTURE_BUILDS) {
			let excess = seenBuilds.size - MAX_RETAINED_FIXTURE_BUILDS;
			for (const dir of seenBuilds) {
				if (excess <= 0) break;
				toEvict.add(dir);
				excess--;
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
				const isNew = !seenTemp.has(temp);
				seenTemp.delete(temp);
				seenTemp.add(temp);
				if (isNew) sweep();
				return null;
			}
			const build = fixtureBuildRoot(id);
			if (build !== null) {
				const isNew = !seenBuilds.has(build);
				seenBuilds.delete(build);
				seenBuilds.add(build);
				if (isNew) sweep();
			}
			return null;
		}
	};
}

export default defineConfig({
	plugins: [evictTempRuntimes()],
	// Dependency discovery and pre-bundling buy nothing here: modules load
	// through Node's own resolver.
	optimizeDeps: {
		noDiscovery: true,
		include: []
	},
	server: {
		watch: { ignored: ['**/source/**', '**/bench/**'] },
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
		// Build the fixture variants once, serially, before any worker starts.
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
