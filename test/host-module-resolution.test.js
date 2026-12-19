import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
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
		'node_modules/broken-tool/index.js': "import 'broken-tool-dependency';\nexport const x = 1;\n"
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
