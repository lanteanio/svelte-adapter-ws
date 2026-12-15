import { existsSync, realpathSync } from 'node:fs';
import { availableParallelism, tmpdir } from 'node:os';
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
const VITE_DEV_SUITES = ['test/upgrade-data-dev.test.js', 'test/coalesced-dev.test.js', 'test/publishwire-resume-real.test.js', 'test/platform-arguments-real.test.js', 'test/vite-option-warnings.test.js', 'test/vite-app-warnings.test.js', 'test/replay-generation-real.test.js', 'test/wire-id-batch-hello-ok.test.js', 'test/game-event-name-real.test.js', 'test/wire-noseq-negotiation.test.js', 'test/request-topic.test.js', 'test/delivery-authorization-fanout-identity.test.js', 'test/client-resilience-real.test.js', 'test/delivery-authorization-values-real.test.js', 'test/dev-dashboard.test.js', 'test/vite-dashboard-streams.test.js', 'test/vite-dev-request-shape.test.js', 'test/vite-origin-parity.test.js', 'test/vite-dev-request-id-carry.test.js', 'test/vite-upgrade-lifetime.test.js', 'test/resume-authorization-real.test.js', 'test/resume-authorization-open-real.test.js', 'test/resume-authorization-bad-subscribe-real.test.js', 'test/cookie-safety-real.test.js', 'test/vite-auth-preflight.test.js', 'test/vite-route-config.test.js', 'test/cursor-attach-real.test.js', 'test/cursor-move-ingress.test.js', 'test/presence-eviction-real.test.js', 'test/egress-external-bus.test.js', 'test/prefix-subscribe-gate.test.js', 'test/publish-commit-admission.test.js', 'test/publish-wire-batch-commit-real.test.js', 'test/publish-jitter-real.test.js', 'test/websocket-liveness-surfaces.test.js', 'test/cursor-movers-real.test.js', 'test/presence-grace-real.test.js', 'test/presence-tap-subscribe-real.test.js', 'test/observer-membership-real.test.js', 'test/publish-rate-for-real.test.js', 'test/socket-methods-real.test.js', 'test/vite-dev-host.test.js', 'test/hook-response-lifetime.test.js', 'test/client-address-real.test.js', 'test/control-message-boundary-real.test.js', 'test/clock-sync-ntp.test.js', 'test/forward-extensibility.test.js', 'test/open-message-attestation-real.test.js', 'test/game-resume-real.test.js', 'test/open-subscribe-notice-real.test.js', 'test/builtin-metrics-scrape.test.js'];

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

export default defineConfig({
	plugins: [evictTempRuntimes()],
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
