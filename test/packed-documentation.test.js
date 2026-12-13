import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import MarkdownIt from 'markdown-it';
import { compile } from 'svelte/compiler';
import ts from 'typescript';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { runNpm } from './helpers/run-npm.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const markdown = new MarkdownIt();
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
		if (!entry.isDirectory() || entry.name.startsWith('.') || entry.name === 'svelte-adapter-ws') continue;
		const target = join(consumer, 'node_modules', entry.name);
		symlinkSync(join(root, 'node_modules', entry.name), target, 'junction');
		links.push(target);
	}
	writeFileSync(join(consumer, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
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
		if (!['upgrade', 'open', 'message'].includes(name)) continue;
		const at = node.getStart(file);
		const type = `NonNullable<import('svelte-adapter-ws').WebSocketHandler<any>['${name}']>`;
		source = source.slice(0, at) + `/** @type {${type}} */ ` + source.slice(at);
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
});

it.each(['README.md', 'docs/coalesced-delivery.md', 'docs/smooth-authority.md'])(
	'compiles the examples in %s and executes modules against the packed adapter',
	(document) => {
		const files = [];
		const modules = [];
		const source = readFileSync(join(installed, document), 'utf8');
		for (const token of markdown.parse(source, {})) {
			if (token.type !== 'fence') continue;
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
				add('.mjs', withHookTypes(token.content));
				modules.push('./' + name + '.mjs');
			} else if (['ts', 'typescript'].includes(language)) {
				add('.ts', token.content);
				const js = ts.transpileModule(token.content, { compilerOptions }).outputText;
				writeFileSync(join(consumer, name + '.mjs'), js);
				modules.push('./' + name + '.mjs');
			}
		}

		// The Smooth tick runs inside a room owned by the application.
		const room = document === 'docs/smooth-authority.md';
		if (room) {
			const context = join(consumer, 'room.d.ts');
			writeFileSync(context, `
				declare const room: string;
				declare const apply: import('svelte-adapter-ws/plugins/smooth').SmoothApply;
				declare const platform: import('svelte-adapter-ws').Platform;
			`);
			files.push(context);
		}
		const host = ts.createCompilerHost(compilerOptions);
		const program = ts.createProgram(files, compilerOptions, host);
		const diagnostics = ts.getPreEmitDiagnostics(program);
		expect(diagnostics.map(d => ts.formatDiagnostic(d, host))).toEqual([]);

		const setup = room ? `
			import { createTestServer } from 'svelte-adapter-ws/testing';
			const server = await createTestServer();
			Object.assign(globalThis, { room: 'demo', apply: state => state, platform: server.platform });
		` : 'const server = null;';
		execFileSync(process.execPath, ['--input-type=module', '-e', setup + `
			try {
				for (const file of process.argv.slice(1)) await import(file);
			} finally {
				await server?.close();
			}
		`, ...modules], { cwd: consumer, timeout: 120000, stdio: 'pipe' });
	}, 180000
);
