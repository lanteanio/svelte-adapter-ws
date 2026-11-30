import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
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
	if (!kit3) cpSync(join(fixture, 'svelte.config.js'), join(app, 'svelte.config.js'));
	writeFileSync(join(app, 'package.json'), JSON.stringify({ name: 'peer-fixture', private: true, type: 'module', dependencies, devDependencies }));
	npm('install', '--install-links', '--strict-peer-deps', '--no-audit', '--no-fund');
	const lock = JSON.parse(readFileSync(join(app, 'package-lock.json'), 'utf8'));
	for (const [name, selector] of Object.entries({ ...dependencies, ...devDependencies })) {
		if (name === 'svelte-adapter-ws') continue;
		const version = lock.packages['node_modules/' + name].version;
		assert.ok(selector.endsWith('.x') ? version.split('.')[0] === selector.split('.')[0] : version === selector, name + '@' + version + ' did not match ' + selector);
		console.log(name + '@' + version);
	}
	// The adapter must use the selected transport as well as the fixture's client.
	const require = createRequire(join(app, 'package.json'));
	assert.equal(createRequire(require.resolve('svelte-adapter-ws')).resolve('ws'), require.resolve('ws'));
	npm('exec', '--', 'vite', 'build');
	execFileSync(process.execPath, ['smoke.mjs'], { cwd: app, stdio: 'inherit' });
	if (kit3) execFileSync(process.execPath, ['smoke.mjs', '--dev'], { cwd: app, stdio: 'inherit' });
} finally {
	rmSync(app, { recursive: true, force: true, maxRetries: 5 });
}
