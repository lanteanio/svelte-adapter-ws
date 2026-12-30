// The export-subpath gate: this adapter is a drop-in replacement for svelte-adapter-uws
// adapter, so every subpath it declares must be one svelte-adapter-uws declares too, and
// must be spelled and shaped the way svelte-adapter-uws spells it. A subpath that exists
// only here is the break the family exists to prevent - an app that imports it
// cannot move back. Like the vendored parity gate, a missing lead checkout
// FAILS rather than skips: a parity gate without its oracle is not a gate.
//
// The other half is that a declared subpath must actually work. A types or
// default target that points at a file which is absent, or a module that
// throws on import, is a broken subpath that publint alone will not catch
// once the file exists but its own imports do not resolve.

import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import * as acorn from 'acorn';
import { describe, expect, it } from 'vitest';
import { hasLeadCheckout, LEAD, missingLeadFile, readLeadAtPin, repoRoot, uwsRoot } from './lead-pin.js';

const ours = JSON.parse(readFileSync(path.join(repoRoot, 'package.json'), 'utf8')).exports;

// The complete export map and every transitively reached runtime source come
// from one revision. A source comparison can carry individual sections, but
// those substitutions must never remove a public name from the contract.
const revision = LEAD.exportsRevision;
if (!revision) throw new Error('test/vendored-lead.json needs exportsRevision');
const leadPkg = readLeadAtPin(['package.json'], revision).get('package.json');
const targets = leadPkg == null ? [] : Object.values(JSON.parse(leadPkg).exports)
	.flatMap(condition => typeof condition === 'string' ? [condition] : Object.values(condition))
	.map(normalizeRel);
const leadSources = readLeadAtPin(targets, revision);

// Declarations carried from a later lead commit than the rest.
for (const [file, later] of Object.entries(LEAD.exportsFileRevisions ?? {})) {
	leadSources.set(file, readLeadAtPin([file], later).get(file) ?? null);
}

/** @param {string[]} files */
function readExportSources(files) {
	const missing = files.filter(file => !leadSources.has(file));
	for (const [file, source] of readLeadAtPin(missing, revision)) leadSources.set(file, source);
	return leadSources;
}

const transportOnly = {
	'./internal/native': 'The native addon loader belongs to the uWebSockets.js server.'
};

function leadExports() {
	expect(leadPkg, missingLeadFile('package.json', revision)).not.toBe(null);
	const exports = { ...JSON.parse(/** @type {string} */ (leadPkg)).exports };
	for (const subpath of Object.keys(transportOnly)) {
		expect(Object.hasOwn(exports, subpath), subpath + ' exception is stale').toBe(true);
		delete exports[subpath];
	}
	return exports;
}

// The root re-exports a native interface. The reference checkout needs no
// install, so keep the public socket declaration for its pinned dependency
// here. The facade names RecognizedString as SocketPayload, takes string
// topics for subscribe and publish and requires the same user data argument.
const socketDeclaration = `
type SocketPayload = string | ArrayBuffer | SharedArrayBuffer | ArrayBufferView;
export interface WebSocket<UserData> {
	send(message: SocketPayload, isBinary?: boolean, compress?: boolean): number;
	getBufferedAmount(): number;
	end(code?: number, message?: SocketPayload): void;
	close(): void;
	ping(message?: SocketPayload): number;
	subscribe(topic: string): boolean;
	unsubscribe(topic: SocketPayload): boolean;
	isSubscribed(topic: SocketPayload): boolean;
	getTopics(): string[];
	publish(topic: string, message: SocketPayload, isBinary?: boolean, compress?: boolean): boolean;
	cork(fn: () => void): WebSocket<UserData>;
	getRemoteAddress(): ArrayBuffer;
	getRemoteAddressAsText(): ArrayBuffer;
	getRemotePort(): number;
	getUserData(): UserData;
	sendFirstFragment(message: SocketPayload, isBinary?: boolean, compress?: boolean): number;
	sendFragment(message: SocketPayload, compress?: boolean): number;
	sendLastFragment(message: SocketPayload, compress?: boolean): number;
}
`;

// Compare complete declarations, including local option types and re-export
// targets. Sort named members stably so overload precedence stays observable.
function signatures(ts, file, source, native) {
	const tree = ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true);
	const printer = ts.createPrinter({ removeComments: true });
	const print = node => printer.printNode(ts.EmitHint.Unspecified, node, tree);
	const root = file === 'src/index.d.ts';
	const localOptions = new Map();
	if (root && !native) for (const node of tree.statements) {
		if (ts.isInterfaceDeclaration(node) && !node.modifiers && !node.heritageClauses && !node.typeParameters &&
			['PressureThresholds', 'UpgradeAdmissionOptions', 'WaitingRoomOptions'].includes(node.name.text)) {
			localOptions.set(node.name.text, node);
		}
	}
	const expand = context => {
		const visit = node => {
			if (ts.isTypeReferenceNode(node) && !node.typeArguments && localOptions.has(node.typeName.text)) {
				node = ts.factory.createTypeLiteralNode(localOptions.get(node.typeName.text).members);
			}
			return ts.visitEachChild(node, visit, context);
		};
		return node => ts.visitNode(node, visit);
	};
	const byName = (a, b) => (a.name?.getText(tree) ?? '').localeCompare(b.name?.getText(tree) ?? '');
	const result = [];
	for (let node of tree.statements) {
		if (localOptions.get(node.name?.text) === node) continue;
		if (root && ts.isInterfaceDeclaration(node)) {
			if (node.name.text === 'WebSocketOptions' && localOptions.size) {
				node = ts.transform(node, [expand]).transformed[0];
			}
			node = ts.factory.updateInterfaceDeclaration(node, node.modifiers, node.name, node.typeParameters,
				node.heritageClauses, [...node.members].sort(byName));
		}
		let text = print(node);
		if (root) {
			if (native && text === "import type { WebSocket } from 'uWebSockets.js';") continue;
			if (native && text === "export type { WebSocket } from 'uWebSockets.js';") {
				expect(JSON.parse(leadPkg).optionalDependencies['uWebSockets.js']).toBe(
					'https://github.com/uNetworking/uWebSockets.js/archive/refs/tags/v20.72.0.tar.gz'
				);
				for (const signature of signatures(ts, file, socketDeclaration, false)) {
					result.push([signature, signature]);
				}
				continue;
			}
			text = text.replace("from './egress.d.ts'", "from './egress.js'");
		} else if (native) {
			if (file === 'src/testing.d.ts') text = text.replaceAll("import('uWebSockets.js').WebSocket", "WebSocket");
			const socket = file.startsWith('src/plugins/') ? '../../index.js' : './index.js';
			text = text.replace("from 'uWebSockets.js'", "from '" + socket + "'")
				.replaceAll("import('uWebSockets.js').WebSocket", "import('" + socket + "').WebSocket");
		}
		result.push([ts.isFunctionDeclaration(node) ? node.name?.text ?? text : text, text]);
	}
	return result.sort(([a], [b]) => a.localeCompare(b)).map(([, text]) => text);
}

it('detects socket member additions, omissions and signature changes', async () => {
	const ts = await import('typescript');
	const file = 'src/index.d.ts';
	const local = readFileSync(path.join(repoRoot, file), 'utf8');
	const expected = signatures(ts, file, local, false);
	const method = 'getRemotePort(): number;';
	for (const change of ['', method + ' extra(): string;', 'getRemotePort(): string;', method + ' getRemotePort(index: number): number;']) {
		const altered = local.replace(method, change);
		expect(altered).not.toBe(local);
		expect(signatures(ts, file, altered, false)).not.toEqual(expected);
	}
});

it('matches every public declaration and the relative types it references', async () => {
	const ts = await import('typescript');
	const files = new Set(Object.values(leadExports()).filter(c => c.types).map(c => normalizeRel(c.types)));
	for (const file of files) {
		const reference = readExportSources([file]).get(file);
		expect(reference, missingLeadFile(file, LEAD.exportsFileRevisions?.[file] ?? revision)).not.toBeNull();
		const local = readFileSync(path.join(repoRoot, file), 'utf8');
		const expected = signatures(ts, file, reference, true);
		// Single declarations of the file that were carried from a later commit.
		const { rev, names = [] } = LEAD.exportsDeclarations?.[file] ?? {};
		const later = names.length > 0 ? signatures(ts, file, readLeadAtPin([file], rev).get(file), true) : [];
		for (const name of names) {
			const declares = text => new RegExp('^export (?:function|interface|type|class|const) ' + name + '\\b').test(text);
			const at = expected.findIndex(declares), taken = later.find(declares);
			expect([at >= 0, taken !== undefined], name + ' in ' + file).toEqual([true, true]);
			expect(taken, name + ' has not changed since, so its entry is stale').not.toBe(expected[at]);
			expected[at] = taken;
		}
		expect(signatures(ts, file, local, false), file).toEqual(expected);
		for (const { fileName } of ts.preProcessFile(reference).importedFiles) {
			if (fileName.startsWith('.')) files.add(resolveFrom(file, fileName).replace(/\.js$/, '.d.ts'));
		}
	}
});

describe('declared subpaths stay inside svelte-adapter-uws surface', () => {
	it('finds the svelte-adapter-uws checkout its oracle reads from', () => {
		expect(
			hasLeadCheckout,
			`svelte-adapter-uws checkout not found at ${uwsRoot}; set UWS_SRC to its path`
		).toBe(true);
		expect(leadPkg, missingLeadFile('package.json', revision)).not.toBe(null);
	});

	it('declares no subpath svelte-adapter-uws does not', () => {
		const lead = leadExports();
		const invented = Object.keys(ours).filter((subpath) => !(subpath in lead));
		expect(
			invented,
			'these subpaths exist only here; a consumer that imports them cannot ' +
			'move back to svelte-adapter-uws. Keep the code internal and propose the subpath ' +
			'on svelte-adapter-uws instead'
		).toEqual([]);
	});

	// The other direction, and the one a drift gate forgets: refusing invented
	// subpaths says nothing about MISSING ones, so the surface can shrink
	// silently. Deleting a subpath from the export map used to pass every
	// assertion in this file, which made "all of svelte-adapter-uws's subpaths ship" a
	// hand count wearing a test's clothes.
	it('declares every shared subpath svelte-adapter-uws declares', () => {
		const lead = leadExports();
		const missing = Object.keys(lead).filter((subpath) => !(subpath in ours));
		expect(
			missing,
			'svelte-adapter-uws declares these and this package does not; an app that imports ' +
			'one cannot move here, which is the same broken promise in the other ' +
			'direction'
		).toEqual([]);
	});

	it('points every shared subpath at the same relative targets as svelte-adapter-uws', () => {
		const lead = leadExports();
		for (const [subpath, condition] of Object.entries(ours)) {
			expect(condition, `${subpath} target shape`).toEqual(lead[subpath]);
			// ORDER, not just content. Node and TypeScript resolve export
			// conditions in declaration order and take the first match, so a
			// map with `default` ahead of `types` type-checks as `any` while
			// deep-equalling a correct one - toEqual cannot see it.
			expect(
				Object.keys(condition),
				`${subpath} condition order (first match wins at resolution time)`
			).toEqual(Object.keys(lead[subpath]));
		}
	});

	// An export map is only as good as the tarball behind it. `files` decides
	// what npm actually ships, and nothing else in this suite reads it: with
	// `src` dropped, every subpath above still resolves from the working tree
	// and every one of them 404s for an installed consumer.
	it('ships every declared target inside the packaged files', () => {
		const pkg = JSON.parse(readFileSync(path.join(repoRoot, 'package.json'), 'utf8'));
		const roots = (pkg.files ?? []).map((entry) => entry.replace(/^\.\//, '').replace(/\/$/, ''));
		const uncovered = [];
		for (const [subpath, condition] of Object.entries(ours)) {
			for (const target of typeof condition === 'string' ? [condition] : Object.values(condition)) {
				const rel = String(target).replace(/^\.\//, '');
				if (!roots.some((root) => rel === root || rel.startsWith(root + '/'))) {
					uncovered.push(`${subpath} -> ${target}`);
				}
			}
		}
		expect(
			uncovered,
			'these export targets are outside every `files` entry, so the published ' +
			'tarball would not contain them'
		).toEqual([]);
	});
});

describe('every declared subpath resolves', () => {
	for (const [subpath, condition] of Object.entries(ours)) {
		if (subpath === './package.json') {
			it('resolves the package manifest through the public name', () => {
				const require = createRequire(import.meta.url);
				expect(require('svelte-adapter-ws/package.json')).toEqual(
					JSON.parse(readFileSync(path.join(repoRoot, 'package.json'), 'utf8'))
				);
			});
			continue;
		}
		it(`${subpath} has both targets on disk and imports`, async () => {
			for (const target of Object.values(condition)) {
				expect(
					existsSync(path.join(repoRoot, target)),
					`${subpath} points at a missing file: ${target}`
				).toBe(true);
			}
			const mod = await import(
				pathToFileURL(path.join(repoRoot, condition.default)).href
			);
			expect(Object.keys(mod).length, `${subpath} exports nothing`).toBeGreaterThan(0);
		});
	}
});

// Follow runtime star re-exports with a JavaScript parser, including files
// with regular expressions and template literals.

/** @param {string} rel */
function normalizeRel(rel) {
	return rel.replace(/^\.\//, '').split(path.sep).join('/');
}

/** @param {string} from @param {string} spec */
function resolveFrom(from, spec) {
	return normalizeRel(path.posix.normalize(path.posix.join(path.posix.dirname(from), spec)));
}

/**
 * Names a JS module exports, plus the relative modules it re-exports wholesale.
 * @param {string} src
 * @param {string} label
 */
function runtimeExportNames(src, label) {
	let ast;
	try {
		ast = acorn.parse(src, { ecmaVersion: 'latest', sourceType: 'module', allowHashBang: true });
	} catch (err) {
		throw new Error(`${label}: cannot be parsed to read its exports - ${/** @type {Error} */ (err).message}`);
	}
	/** @type {Set<string>} */
	const names = new Set();
	/** @type {string[]} */
	const follow = [];
	for (const node of ast.body) {
		if (node.type === 'ExportDefaultDeclaration') {
			names.add('default');
		} else if (node.type === 'ExportNamedDeclaration') {
			const d = node.declaration;
			if (d) {
				if (d.type === 'FunctionDeclaration' || d.type === 'ClassDeclaration') {
					if (d.id) names.add(d.id.name);
				} else if (d.type === 'VariableDeclaration') {
					for (const decl of d.declarations) {
						if (decl.id.type === 'Identifier') names.add(decl.id.name);
					}
				}
			}
			for (const spec of node.specifiers) {
				const exported = spec.exported;
				const name = exported.type === 'Identifier' ? exported.name : exported.value;
				if (name) names.add(name);
			}
		} else if (node.type === 'ExportAllDeclaration') {
			if (node.exported) {
				const name = node.exported.type === 'Identifier' ? node.exported.name : node.exported.value;
				if (name) names.add(name);
			} else {
				follow.push(String(node.source.value));
			}
		}
	}
	return { names, follow };
}

/**
 * Every name a target exposes, following relative `export * from` chains.
 *
 * @param {(files: string[]) => Map<string, string | null>} readBatch
 * @param {string} entry
 */
function surfaceOf(readBatch, entry) {
	/** @type {Set<string>} */
	const names = new Set();
	const seen = new Set();
	let pending = [normalizeRel(entry)];
	while (pending.length > 0) {
		const batch = pending.filter((file) => !seen.has(file));
		for (const file of batch) seen.add(file);
		if (batch.length === 0) break;
		const sources = readBatch(batch);
		pending = [];
		for (const file of batch) {
			const src = sources.get(file);
			// A re-export chain that dead-ends is a broken surface, not an empty
			// one; name the file rather than silently comparing fewer names.
			expect(src, `cannot read ${file} to read its exports`).not.toBe(null);
			const { names: found, follow } = runtimeExportNames(/** @type {string} */ (src), file);
			for (const name of found) {
				if (name !== 'default' || file === normalizeRel(entry)) names.add(name);
			}
			for (const spec of follow) {
				if (spec.startsWith('.')) pending.push(resolveFrom(file, spec));
			}
		}
	}
	return names;
}

/** @param {string[]} files */
function readOursBatch(files) {
	return new Map(files.map((file) => {
		try {
			return [file, readFileSync(path.join(repoRoot, file), 'utf8')];
		} catch {
			return [file, null];
		}
	}));
}

it('documents processId with the same relay and external bus rules as the runtime contract', () => {
	const file = 'src/index.d.ts';
	const local = readFileSync(path.join(repoRoot, file), 'utf8');
	const reference = readExportSources([file]).get(file);
	expect(reference, missingLeadFile(file, revision)).toBeTruthy();
	const comment = (source) => {
		const end = source.indexOf('readonly processId:');
		const start = source.lastIndexOf('/**', end);
		expect(start).toBeGreaterThan(-1);
		return source.slice(start, end).replaceAll('\r\n', '\n');
	};
	expect(comment(local)).toBe(comment(reference).replaceAll('svelte-adapter-uws', 'svelte-adapter-ws'));
});

describe('runtime names match svelte-adapter-uws on every subpath', () => {
	const lead = leadExports();
	for (const [subpath, condition] of Object.entries(ours)) {
		if (subpath === './package.json') continue;
		it(`${subpath} exposes the same runtime names`, () => {
			const local = surfaceOf(readOursBatch, condition.default);
			const reference = surfaceOf(readExportSources, lead[subpath].default);
			expect([...local].sort()).toEqual([...reference].sort());
		});
	}
});

// The declaration gate itself, held from the suite rather than only from a
// `check:*` script an operator has to remember to run: every named runtime
// export in the map must carry a declaration in the paired `.d.ts`.
describe('every runtime export carries a declaration', () => {
	it('passes scripts/check-types.js', () => {
		expect(() =>
			execFileSync(process.execPath, [path.join(repoRoot, 'scripts', 'check-types.js')], {
				cwd: repoRoot,
				stdio: ['ignore', 'pipe', 'pipe']
			})
		, 'run: node scripts/check-types.js').not.toThrow();
	});
});
