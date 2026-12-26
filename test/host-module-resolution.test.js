import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { resolveHostModule } from '../src/index.js';

// Build tools the adapter does not depend on: found in its own graph, else in
// the application root, as with a strict pnpm or Plug'n'Play install.
let root;
beforeAll(() => {
	root = mkdtempSync(path.join(tmpdir(), 'ws-host-tool-'));
	const files = {
		'package.json': '{"name":"app","type":"module"}',
		'node_modules/rollup/package.json': '{"name":"rollup","type":"module","exports":"./index.js"}',
		'node_modules/rollup/index.js': 'export const rollup = null;\n',
		'node_modules/app-only-tool/package.json': '{"name":"app-only-tool","type":"module","exports":"./index.js"}',
		'node_modules/app-only-tool/index.js': "export const loadEnv = () => ({ FROM: 'app' });\n",
		'node_modules/broken-tool/package.json': '{"name":"broken-tool","type":"module","exports":"./index.js"}',
		'node_modules/broken-tool/index.js': "import 'broken-tool-dependency';\nexport const x = 1;\n",
		// Vite 5's shape: functions copied onto module.exports, which Node cannot list by name.
		'node_modules/cjs-tool/package.json': '{"name":"cjs-tool","type":"module","exports":{"import":"./index.js","require":"./index.cjs"}}',
		'node_modules/cjs-tool/index.js': 'export const loadEnv = () => null;\n',
		'node_modules/cjs-tool/index.cjs': "Object.assign(module.exports, { loadEnv: () => ({ FROM: 'cjs' }) });\n"
	};
	for (const [name, text] of Object.entries(files)) {
		mkdirSync(path.dirname(path.join(root, name)), { recursive: true });
		writeFileSync(path.join(root, name), text);
	}
});
afterAll(() => rmSync(root, { recursive: true, force: true }));

it('prefers the adapter graph and falls back to the application root', async () => {
	expect(typeof (await resolveHostModule('rollup', root)).rollup).toBe('function');
	expect((await resolveHostModule('app-only-tool', root)).loadEnv()).toEqual({ FROM: 'app' });
});

it('resolves to null only when the package itself is missing', async () => {
	expect(await resolveHostModule('absent-build-tool', root)).toBeNull();
	await expect(resolveHostModule('broken-tool', root)).rejects.toThrow('broken-tool-dependency');
	await expect(resolveHostModule('data:text/javascript,throw new Error("load failed")', root)).rejects.toThrow('load failed');
});

// Vitest lists every CommonJS export by name and Node does not, so these cases
// ask in plain Node. `ownCopy` is the source of the tool in the adapter's graph.
function answerInNode(specifier, ownCopy) {
	const data = (source) => 'data:text/javascript,' + encodeURIComponent(source);
	const own = path.join(root, 'own-copy.mjs');
	writeFileSync(own, ownCopy ?? '');
	const hooks = data('export const resolve = (specifier, context, next) => specifier === ' + JSON.stringify(specifier) +
		' ? { url: ' + JSON.stringify(pathToFileURL(own).href) + ', shortCircuit: true } : next(specifier, context);');
	const ask = (ownCopy === undefined ? '' : "import { register } from 'node:module';\nregister(" + JSON.stringify(hooks) + ');\n') +
		'const { resolveHostModule } = await import(' + JSON.stringify(new URL('../src/index.js', import.meta.url).href) + ');\n' +
		'console.log(await resolveHostModule(' + JSON.stringify(specifier) + ', ' + JSON.stringify(root) + ')' +
		".then((tool) => 'loaded from ' + tool.loadEnv().FROM, (error) => 'rejected: ' + error.message));\n";
	return execFileSync(process.execPath, ['--input-type=module', '-e', ask], { encoding: 'utf8' });
}

it('finds the functions of a tool whose application copy loads as CommonJS', () => {
	expect(answerInNode('cjs-tool')).toContain('loaded from cjs');
}, 20000);

// The application has a working copy, which must not hide the broken one. The
// missing package's name only starts with the tool's.
it.each([
	['Node', "import 'app-only-tool-helper';\n"],
	["Plug'n'Play", "throw Object.assign(new Error(\"app-only-tool tried to access app-only-tool-helper, but it isn't declared\"), { code: 'MODULE_NOT_FOUND', pnpCode: 'UNDECLARED_DEPENDENCY' });\n"]
])('rethrows a missing dependency of a tool in the adapter graph, as %s reports it', (_, source) => {
	expect(answerInNode('app-only-tool', source)).toMatch(/^rejected: .*app-only-tool-helper/);
}, 20000);
