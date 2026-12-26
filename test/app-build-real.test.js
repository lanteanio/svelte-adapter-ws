// Applications built with SvelteKit 2 and 3 as a user builds them, then started
// and asked: what only a real build shows.

import { execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { isBuiltin } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { describe, expect, it } from 'vitest';
import { freePort } from './helpers/real-runtime.js';

const { NODE_ENV: _test, ...env } = process.env;

// The SvelteKit 3 fixture has an installed copy of the adapter, not this checkout.
const source = file => JSON.stringify(pathToFileURL(resolve(file)).href);

/**
 * Build an app with these files and ask its server for each path.
 * @param {string} fixture whose packages it uses
 * @param {boolean} kit3
 * @param {Record<string, string>} files
 * @param {string[]} paths
 */
async function run(fixture, kit3, files, paths) {
	const root = mkdtempSync(resolve(fixture, 'build-app-'));
	let child;
	try {
		const options = `adapter: adapter({ precompress: false, warmup: false, websocket: true })${kit3 ? '' : ', experimental: { instrumentation: { server: true } }'}`;
		const app = {
			'package.json': '{"type":"module"}',
			'vite.config.js': [
				"import { sveltekit } from '@sveltejs/kit/vite';",
				`import adapter from ${source('src/index.js')};`,
				`import uws from ${source('src/vite.js')};`,
				`export default { plugins: [sveltekit(${kit3 ? `{ ${options} }` : ''}), uws()] };`
			].join('\n'),
			...(kit3 ? {} : { 'svelte.config.js': `import adapter from ${source('src/index.js')};\nexport default { kit: { ${options} } };\n` }),
			'src/app.html': '%sveltekit.head%%sveltekit.body%',
			...files
		};
		for (const [name, text] of Object.entries(app)) {
			mkdirSync(dirname(join(root, name)), { recursive: true });
			writeFileSync(join(root, name), text);
		}
		execFileSync(process.execPath, [resolve(fixture, 'node_modules/vite/bin/vite.js'), 'build'], { cwd: root, env, stdio: 'pipe' });
		const port = await freePort();
		let output = '';
		child = spawn(process.execPath, [join(root, 'build/index.js')], {
			cwd: root, env: { ...env, HOST: '127.0.0.1', PORT: String(port), ORIGIN: 'http://127.0.0.1:' + port }, stdio: ['ignore', 'pipe', 'pipe']
		});
		for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => { output += chunk; });
		await expect.poll(() => output, { timeout: 20000 }).toContain('Listening on');
		const answers = [];
		for (const path of paths) answers.push(await (await fetch(`http://127.0.0.1:${port}${path}`)).text());
		return answers;
	} finally {
		if (child?.exitCode === null) {
			child.kill('SIGKILL');
			await new Promise(done => child.once('close', done));
		}
		rmSync(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
	}
}

const kits = [
	['SvelteKit 2', 'test/fixture', false],
	// Its packages are installed by the SvelteKit 3 checks only.
	...(existsSync('test/fixtures/kit3/node_modules/vite/bin/vite.js') ? [['SvelteKit 3', 'test/fixtures/kit3', true]] : [])
];

describe.each(kits)('an app built with %s', (_name, fixture, kit3) => {
	it('runs src/instrumentation.server.js before the rest of the server', async () => {
		expect(await run(fixture, kit3, {
			'src/instrumentation.server.js': "globalThis.started = ['instrumentation'];\n",
			'src/hooks.server.js': "(globalThis.started ??= []).push('hooks');\n",
			'src/routes/started/+server.js': "export const GET = () => new Response(globalThis.started.join(' then '));\n"
		}, ['/started'])).toEqual(['instrumentation then hooks']);
	}, 120000);

	it('may import built-in modules that exist only with node: and a package whose optional part is missing', async () => {
		const optional = "try { part = require('missing-fast-part'); } catch { part = 'slow'; }\n";
		const files = {
			'node_modules/with-optional/package.json': '{"name":"with-optional","version":"1.0.0","main":"index.js"}',
			'node_modules/with-optional/index.js': `let part;\n${optional}exports.part = part;\nexports.later = () => import('missing-later-part').then(() => 'fast', () => 'slow');\n`,
			'src/routes/optional/+server.js': "import { part, later } from 'with-optional';\nexport const GET = async () => new Response(part + ' ' + await later());\n",
			'src/routes/sea/+server.js': "import { isSea } from 'node:sea';\nimport { mock } from 'node:test';\nexport const GET = () => new Response(isSea() + ' ' + typeof mock);\n"
		};
		const paths = ['/optional', '/sea'], answers = ['slow slow', 'false object'];
		// From Node 22.5 on.
		if (isBuiltin('node:sqlite')) {
			files['src/routes/sqlite/+server.js'] = "import { DatabaseSync } from 'node:sqlite';\nexport const GET = () => new Response(String(new DatabaseSync(':memory:').prepare('SELECT 41 + 1 AS n').get().n));\n";
			paths.push('/sqlite');
			answers.push('42');
		}
		expect(await run(fixture, kit3, files, paths)).toEqual(answers);
	}, 120000);
});
