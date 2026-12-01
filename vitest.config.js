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

export default defineConfig({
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
