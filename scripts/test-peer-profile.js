import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import support from '../.github/ci-support.json' with { type: 'json' };

const profile = support.profiles[process.argv[2]];
if (!profile) throw new Error('Choose a peer profile: ' + Object.keys(support.profiles).join(', '));
const root = fileURLToPath(new URL('../', import.meta.url));
const app = mkdtempSync(join(tmpdir(), 'ws-peers-'));
const kit3 = profile.kit.startsWith('3.');
const fixture = join(root, 'test/fixtures', kit3 ? 'kit3' : 'kit2');
const devDependencies = {
	'@sveltejs/kit': profile.kit,
	'@sveltejs/vite-plugin-svelte': profile.plugin,
	svelte: profile.svelte,
	vite: profile.vite
};
const dependencies = {
	ws: profile.ws,
	'svelte-adapter-ws': 'file:' + root
};
const npm = (...args) => execFileSync(process.execPath, [process.env.npm_execpath, ...args], { cwd: app, stdio: 'inherit' });

try {
	for (const file of ['src', 'vite.config.js', 'smoke.mjs']) {
		cpSync(join(fixture, file), join(app, file), { recursive: true });
	}
	if (kit3) {
		const assetFixture = join(root, 'test/fixtures/kit2/src');
		cpSync(join(assetFixture, 'read-probe.txt'), join(app, 'src/read-probe.txt'));
		cpSync(join(assetFixture, 'routes/read-asset'), join(app, 'src/routes/read-asset'), { recursive: true });
	} else {
		cpSync(join(fixture, 'svelte.config.js'), join(app, 'svelte.config.js'));
	}
	writeFileSync(join(app, 'package.json'), JSON.stringify({ name: 'peer-fixture', private: true, type: 'module', dependencies, devDependencies }));
	npm('install', '--install-links', '--strict-peer-deps', '--no-audit', '--no-fund');
	const lock = JSON.parse(readFileSync(join(app, 'package-lock.json'), 'utf8'));
	for (const [name, selector] of Object.entries({ ...dependencies, ...devDependencies })) {
		if (name === 'svelte-adapter-ws') continue;
		const version = lock.packages['node_modules/' + name].version;
		assert.ok(selector.endsWith('.x') ? version.split('.')[0] === selector.split('.')[0] : version === selector, name + '@' + version + ' did not match ' + selector);
		console.log(name + '@' + version);
	}
	// `$app/server` read() was added in SvelteKit 2.4.0; older Kit 2 floors
	// still exercise the generated createReadableStream directly in smoke.mjs.
	const [kitMajor, kitMinor] = lock.packages['node_modules/@sveltejs/kit'].version.split('.').map(Number);
	if (!kit3 && kitMajor === 2 && kitMinor < 4) {
		rmSync(join(app, 'src/routes/read-asset'), { recursive: true, force: true });
	}
	// The adapter must use the selected transport as well as the fixture's client.
	const require = createRequire(join(app, 'package.json'));
	assert.equal(createRequire(require.resolve('svelte-adapter-ws')).resolve('ws'), require.resolve('ws'));
	npm('exec', '--', 'vite', 'build', ...(kit3 ? ['--assetsInlineLimit', '0'] : []));
	if (kit3) {
		const { createReadableStream } = await import(pathToFileURL(join(app, 'build/server/kit-node.js')).href);
		const expected = readFileSync(join(app, 'src/app.html'), 'utf8');
		const stream = createReadableStream(join(app, 'src/app.html'));
		assert.ok(stream instanceof ReadableStream, 'generated createReadableStream did not return a Web ReadableStream');
		const actual = await new Response(stream).text();
		assert.equal(actual, expected, 'generated createReadableStream did not return expected bytes');
		execFileSync(process.execPath, ['--input-type=module', '--eval', `
			import assert from 'node:assert/strict';
			import { readFileSync } from 'node:fs';
			import { server, start, shutdown } from './build/handler.js';
			await start('127.0.0.1', 0);
			try {
				const origin = 'http://127.0.0.1:' + server.address().port;
				const response = await fetch(origin + '/read-asset', { signal: AbortSignal.timeout(5000) });
				assert.equal(response.status, 200, 'Kit 3 read(asset) route status');
				const expected = readFileSync('src/read-probe.txt');
				assert.deepEqual(Buffer.from(await response.arrayBuffer()), expected, 'Kit 3 read(asset) bytes');
			} finally {
				await shutdown({ timeoutMs: 1000 });
			}
		`], { cwd: app, env: { ...process.env, KIT3_MODULE_TOKEN: 'fixture-secret', ORIGIN: 'http://127.0.0.1' }, stdio: 'inherit' });
	}
	execFileSync(process.execPath, ['smoke.mjs'], { cwd: app, stdio: 'inherit' });
	execFileSync(process.execPath, ['smoke.mjs', '--dev'], { cwd: app, stdio: 'inherit' });
	// The reload hooks for Vite 5 have code of their own. Test the installed copy.
	if (profile.vite === '5.x') {
		const tests = join(app, 'node_modules/svelte-adapter-ws/test');
		for (const file of ['vite-watcher-startup.mjs', 'helpers/free-port.js']) cpSync(join(root, 'test', file), join(tests, file));
		execFileSync(process.execPath, ['--test', join(tests, 'vite-watcher-startup.mjs')], { cwd: app, stdio: 'inherit', env: {
			...process.env, EXPECTED_VITE_MAJOR: '5', VITE_WATCHER_ENTRY: pathToFileURL(join(app, 'node_modules/vite/dist/node/index.js')).href
		} });
	}
} finally {
	rmSync(app, { recursive: true, force: true, maxRetries: 5 });
}
