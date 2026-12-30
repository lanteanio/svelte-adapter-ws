import { execFileSync } from 'node:child_process';
import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import MarkdownIt from 'markdown-it';
import { compile } from 'svelte/compiler';
import ts from 'typescript';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { runNpm } from './helpers/run-npm.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const markdown = new MarkdownIt();
const extensions = 'svelte-adapter-uws-extensions';
const links = [];
let consumer;
let installed;

beforeAll(() => {
	// A consumer under the checkout can resolve a missing declaration from
	// the root install's self-link. Share only the other packages offline.
	consumer = mkdtempSync(join(tmpdir(), 'ws-examples-'));
	installed = join(consumer, 'node_modules', 'svelte-adapter-ws');
	mkdirSync(installed, { recursive: true });
	for (const entry of readdirSync(join(root, 'node_modules'), { withFileTypes: true })) {
		if ((!entry.isDirectory() && !entry.isSymbolicLink()) || entry.name.startsWith('.') ||
			entry.name === 'svelte-adapter-ws' || entry.name === extensions) continue;
		const target = join(consumer, 'node_modules', entry.name);
		symlinkSync(join(root, 'node_modules', entry.name), target, 'junction');
		links.push(target);
	}
	// The metrics guide uses the published Prometheus entry from the
	// extensions package. Copy just its runtime and metadata so #adapter
	// resolves against the isolated WS package, even from a linked checkout.
	const source = process.env.UWS_EXTENSIONS_SRC ||
		resolve(process.env.UWS_SRC || join(root, '..', 'svelte-adapter-uws'), '..', extensions);
	const target = join(consumer, 'node_modules', extensions);
	mkdirSync(target);
	for (const name of ['package.json', 'src']) cpSync(join(source, name), join(target, name), { recursive: true });
	writeFileSync(join(consumer, 'package.json'), JSON.stringify({
		private: true, type: 'module', imports: { '#lib/*': './src/lib/*' }
	}));
	const [packed] = JSON.parse(runNpm(['pack', '--json', '--pack-destination', consumer], {
		cwd: root, encoding: 'utf8', timeout: 120000
	}));
	// Git Bash's GNU tar interprets a Windows drive letter as a remote host.
	const tar = process.platform === 'win32' ? join(process.env.SystemRoot, 'System32', 'tar.exe') : 'tar';
	execFileSync(tar, ['-xzf', join(consumer, packed.filename), '-C', installed, '--strip-components=1']);
}, 180000);

afterAll(() => {
	for (const link of links) unlinkSync(link);
	if (consumer) rmSync(consumer, { recursive: true, force: true });
});

// The application normally supplies these parameters when the hooks run.
// Contextual types let checkJs catch a missing method inside a callback too.
function withHookTypes(source) {
	const file = ts.createSourceFile('hooks.js', source, ts.ScriptTarget.Latest, true);
	for (const node of [...file.statements].reverse()) {
		if (!ts.isFunctionDeclaration(node) || !node.name ||
			!node.modifiers?.some(m => m.kind === ts.SyntaxKind.ExportKeyword)) continue;
		const name = node.name.text;
		if (!['upgrade', 'open', 'message', 'init'].includes(name)) continue;
		const at = node.getStart(file);
		const type = `NonNullable<import('svelte-adapter-ws').WebSocketHandler<any>['${name}']>`;
		source = source.slice(0, at) + `/** @type {(...args: Parameters<${type}>) => ReturnType<${type}>} */ ` + source.slice(at);
	}
	return source;
}

const compilerOptions = {
	target: ts.ScriptTarget.ES2022,
	module: ts.ModuleKind.ESNext,
	moduleResolution: ts.ModuleResolutionKind.Bundler,
	moduleDetection: ts.ModuleDetectionKind.Force,
	strict: true,
	types: ['node'],
	allowJs: true,
	checkJs: true,
	skipLibCheck: true,
	noEmit: true
};

it('exposes the adapter factory and the public hook and commit types from the packed root', () => {
	const file = join(consumer, 'public-entry.mts');
	writeFileSync(file, `
		import adapter, { type WebSocketHandler, type PublishCommit, type BatchPublishCommit, type RelayCoalescedCommit, type DrainContext } from 'svelte-adapter-ws';
		import { onShutdown, type ShutdownListener } from 'svelte-adapter-ws/shutdown';
		const cleanup: ShutdownListener = async (reason, context) => {
			const signal: AbortSignal | null = context.signal;
			const deadline: number | null = context.deadline;
		};
		const dispose: () => void = onShutdown(cleanup);
		adapter();
		const hooks: WebSocketHandler = {
			drain(ws, { platform }: DrainContext) {
				platform.publish('events', 'new', null, { onCommit(commit: PublishCommit) { return commit.seq; } });
				platform.batch([], { onCommit(commit: BatchPublishCommit) { return commit.index; } });
				platform.relayCoalesced('events', 'new', null, null, { onCommit(commit: RelayCoalescedCommit) { return commit.relayed; } });
			}
		};
		// @ts-expect-error The package root does not expose build internals.
		import { serializeWsOptions } from 'svelte-adapter-ws';
	`);
	const host = ts.createCompilerHost(compilerOptions);
	const program = ts.createProgram([file], compilerOptions, host);
	expect(ts.getPreEmitDiagnostics(program).map(d => ts.formatDiagnostic(d, host))).toEqual([]);
	execFileSync(process.execPath, ['--input-type=module', '-e', `
		import assert from 'node:assert/strict';
		import * as entry from 'svelte-adapter-ws';
		assert.deepEqual(Object.keys(entry), ['default']);
		assert.equal(typeof entry.default().adapt, 'function');
	`], { cwd: consumer, stdio: 'pipe' });
}, 180000);

it('links both package introductions to runnable HTTP adapter examples', () => {
	const section = 'replace-adapter-node';
	for (const file of ['README.md', 'docs/entry-points.md']) {
		const tokens = markdown.parse(readFileSync(join(installed, file), 'utf8'), {});
		const destinations = tokens.flatMap(token => token.children ?? [])
			.filter(child => child.type === 'link_open')
			.map(child => child.attrGet('href'));
		expect(destinations).toContain((file === 'README.md' ? './' : '../') + 'MIGRATION.md#' + section);
	}
	const doc = readFileSync(join(installed, 'MIGRATION.md'), 'utf8');
	const tokens = markdown.parse(doc, {});
	const start = tokens.findIndex((token, i) => token.type === 'heading_open' &&
		tokens[i + 1].content.toLowerCase().replaceAll(' ', '-') === section);
	expect(start).toBeGreaterThan(-1);
	const examples = [];
	for (const token of tokens.slice(start + 1)) {
		if (token.type === 'heading_open' && token.tag === 'h2') break;
		if (token.type === 'fence' && token.info === 'js') examples.push(token.content);
	}
	expect(examples).toHaveLength(2);
	for (const [index, code] of examples.entries()) {
		const file = 'http-' + index + '.mjs';
		writeFileSync(join(consumer, file), code);
		execFileSync(process.execPath, ['--input-type=module', '-e', `
			import assert from 'node:assert/strict';
			import config from './${file}';
			if (${index} === 0) assert.equal(typeof config.kit.adapter.adapt, 'function');
			else assert.ok(config.plugins.length > 0);
		`], { cwd: consumer, stdio: 'pipe' });
	}
});

it('keeps examples in packed type comments independent of svelte-realtime', () => {
	const src = join(installed, 'src');
	const hooks = new Set();
	const problems = [];
	for (const file of readdirSync(src, { recursive: true })) {
		if (!file.endsWith('.d.ts')) continue;
		const source = readFileSync(join(src, file), 'utf8');
		for (const comment of source.matchAll(/\/\*\*[\s\S]*?\*\//g)) {
			const body = comment[0].slice(3, -2).replace(/^[ \t]*\* ?/gm, '');
			const hook = file === 'index.d.ts' && source.slice(comment.index + comment[0].length).match(/^\s*(init|shutdown)\?:/);
			for (const token of markdown.parse(body, {})) {
				if (token.type !== 'fence' || !/^(?:js|javascript|mjs|ts|typescript|svelte)\b/i.test(token.info.trim())) continue;
				if (hook) {
					hooks.add(hook[1]);
					if (hook[1] === 'init') expect(body).toContain('`realtime()`');
				}
				// Excerpts need not parse as complete modules. Scan only their imports.
				for (const { fileName } of ts.preProcessFile(token.content, true, true).importedFiles) {
					if (fileName !== 'svelte-realtime' && !fileName.startsWith('svelte-realtime/')) continue;
					const line = source.slice(0, comment.index).split('\n').length + token.map[0];
					problems.push(file + ':' + line + ' imports ' + fileName);
				}
			}
		}
	}
	expect(hooks).toEqual(new Set(['init', 'shutdown']));
	expect(problems).toEqual([]);
});

it('compiles README and guide examples and executes modules against the packed adapter', () => {
	const files = [];
	const modules = [];
	const guides = readdirSync(join(installed, 'docs'), { recursive: true })
		.filter(file => file.endsWith('.md')).map(file => 'docs/' + file.replaceAll('\\', '/'));
	for (const document of ['README.md', ...guides]) {
		const source = readFileSync(join(installed, document), 'utf8');
		for (const token of markdown.parse(source, {})) {
			// A fragment uses names of the text around it.
			if (token.type !== 'fence' || token.info.includes('fragment')) continue;
			const language = token.info.trim().split(/\s+/, 1)[0].toLowerCase();
			const name = document.replaceAll('/', '-') + '-' + (token.map[0] + 1);
			const add = (suffix, text) => {
				const file = join(consumer, name + suffix);
				writeFileSync(file, text);
				files.push(file);
			};
			if (language === 'svelte') {
				const { ast } = compile(token.content, { filename: name + '.svelte', generate: false, modernAst: true });
				for (const part of ['module', 'instance']) {
					const script = ast[part]?.content;
					if (script) add('-' + part + '.ts', token.content.slice(script.start, script.end));
				}
			} else if (['js', 'javascript', 'mjs'].includes(language)) {
				const js = withHookTypes(token.content);
				add('.mjs', js);
				// Wire the example registry into the application just as the Kit 3
				// imports map does, so the hook resolves the documented module.
				if (/\bexport\s+(?:const|let|var)\s+metrics\b/.test(js)) {
					const lib = join(consumer, 'src/lib/server');
					mkdirSync(lib, { recursive: true });
					writeFileSync(join(lib, 'metrics.js'), js);
				}
				modules.push('./' + name + '.mjs');
			} else if (['ts', 'typescript'].includes(language)) {
				add('.ts', token.content);
				const js = ts.transpileModule(token.content, { compilerOptions }).outputText;
				writeFileSync(join(consumer, name + '.mjs'), js);
				modules.push('./' + name + '.mjs');
			}
		}
	}

	// The Smooth tick runs inside a room owned by the application.
	const context = join(consumer, 'room.d.ts');
	writeFileSync(context, `
		declare const room: string;
		declare const apply: import('svelte-adapter-ws/plugins/smooth').SmoothApply;
		declare const platform: import('svelte-adapter-ws').Platform;
	`);
	files.push(context);
	const host = ts.createCompilerHost(compilerOptions);
	const program = ts.createProgram(files, compilerOptions, host);
	const diagnostics = ts.getPreEmitDiagnostics(program);
	expect(diagnostics.map(d => ts.formatDiagnostic(d, host))).toEqual([]);

	const setup = `
		import { createTestServer } from 'svelte-adapter-ws/testing';
		import { connect } from 'svelte-adapter-ws/client';
		const server = await createTestServer();
		Object.assign(globalThis, { room: 'demo', apply: state => state, platform: server.platform });
	`;
	execFileSync(process.execPath, ['--input-type=module', '-e', setup + `
		try {
			for (const file of process.argv.slice(1)) await import(file);
		} finally {
			// The URL-provider example starts the shared client. End its retry
			// timer before closing the temporary application.
			connect().close();
			await server.close();
		}
	`, ...modules], { cwd: consumer, timeout: 120000, stdio: 'pipe' });
}, 180000);
