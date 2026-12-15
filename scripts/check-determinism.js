#!/usr/bin/env node
// Framework clocks, entropy and scheduling must pass through the injectable
// runtime. Other files warn unless --strict is set. Use --verbose to see the
// individual warnings. Only a trailing // determinism-allow: <reason> comment
// on the same line exempts an intentional native boundary.
import { readdirSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { dirname, resolve, join, relative, posix } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse } from 'acorn';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const ALLOW_FILES = new Set(['src/runtime/runtime.js', 'src/client-runtime.js']);

const ENFORCE_EXCEPT = new Set([
	// The Vite dev plugin builds the dev-server platform, which is never replayed
	// by the deterministic harness, so its init-time timers and per-request UUIDs
	// are legitimate raw calls.
	'src/vite.js'
]);

function isEnforced(rel) {
	return rel.startsWith('src/') && !ENFORCE_EXCEPT.has(rel);
}

// Path segments that are never framework runtime source. Applied OUTSIDE the
// enforced src/ subtree only: under src/, a directory named like one of these
// (a future src/test/ or src/build/) would otherwise silently leave the scan,
// which is exactly the regression the structural ratchet exists to prevent.
const SKIP_SEGMENTS = new Set([
	'node_modules', 'test', 'tests', '__tests__', 'bench', 'benchmarks', 'scripts', 'probe',
	'fixture', 'fixtures', '.svelte-kit', 'dist', 'build', 'coverage', 'examples',
	'example', 'docs', '.git'
]);
// These two are skipped everywhere, src/ included - never first-party source.
const ALWAYS_SKIP_DIRS = new Set(['node_modules', '.git']);
// Suffix skips apply OUTSIDE src/ only, like the segment skips and for the
// same reason: a test or config file placed under src/ is enforced as source
// rather than silently leaving the ratchet. One entry per scanned extension.
const SKIP_SUFFIX = [
	'.test.js', '.test.mjs', '.test.cjs',
	'.spec.js', '.spec.mjs', '.spec.cjs',
	'.config.js', '.config.mjs', '.config.cjs'
];
const SCAN_EXT = ['.js', '.mjs', '.cjs'];

function isUnderSrc(rel) {
	return rel === 'src' || rel.startsWith('src/');
}

function shouldSkipPath(rel) {
	if (ALLOW_FILES.has(rel)) return true;
	if (isUnderSrc(rel)) return false;
	if (SKIP_SUFFIX.some((suf) => rel.endsWith(suf))) return true;
	return rel.split('/').some((s) => SKIP_SEGMENTS.has(s));
}

function walk(dir, out) {
	for (const entry of readdirSync(dir)) {
		const abs = join(dir, entry);
		let st;
		try { st = statSync(abs); } catch { continue; }
		// Normalize to forward slashes so the ENFORCED set (and the printed
		// report) read the same on Windows and POSIX. ENFORCED entries are
		// written with forward slashes; a raw backslash path would silently
		// skip enforcement on Windows.
		const rel = relative(root, abs).split('\\').join('/');
		if (st.isDirectory()) {
			if (ALWAYS_SKIP_DIRS.has(entry)) continue;
			if (!isUnderSrc(rel) && SKIP_SEGMENTS.has(entry)) continue;
			walk(abs, out);
		} else if (SCAN_EXT.some((e) => abs.endsWith(e)) && !shouldSkipPath(rel)) {
			out.push(rel);
		}
	}
}

// Value references count even when another line or module makes the call.
// A runtime import only exempts that binding, never another read on its line.
const MEMBERS = new Set([
	'Date.now', 'performance.now', 'Math.random', 'AbortSignal.timeout',
	'process.hrtime', 'process.nextTick', 'Bun.sleepSync', 'Bun.sleep', 'Bun.nanoseconds'
]);
const FUNCTIONS = new Set([
	'getRandomValues', 'randomUUID', 'randomBytes', 'randomInt',
	'setTimeout', 'setInterval', 'setImmediate', 'clearTimeout', 'clearInterval',
	'clearImmediate', 'queueMicrotask', 'requestAnimationFrame', 'cancelAnimationFrame'
]);

const NATIVE_MODULE = /^(?:node:)?(?:crypto|timers(?:\/promises)?)$/;

function nativeModule(node) {
	if (node?.type !== 'CallExpression' || node.callee.name !== 'require') return;
	const name = node.arguments[0]?.value;
	if (NATIVE_MODULE.test(name)) return name;
}

function bind(scope, id, init) {
	if (id.type === 'Identifier') scope.set(id.name, !!nativeModule(init));
	if (id.type === 'AssignmentPattern') bind(scope, id.left, id.right);
	if (id.type === 'ObjectPattern') for (const prop of id.properties) bind(scope, prop.value ?? prop.argument);
}

function memberName(node) {
	const key = node.property ?? node.key;
	return node.computed ? key.value : key.name ?? key.value;
}

export function scanSource(rel, text) {
	if (ALLOW_FILES.has(rel)) return [];
	const allowed = new Set();
	const tree = parse(text, {
		ecmaVersion: 'latest', sourceType: rel.endsWith('.cjs') ? 'commonjs' : 'module', locations: true,
		onComment(block, comment, _start, _end, loc) {
			if (!block && /^\s*determinism-allow:\s*\S/.test(comment)) allowed.add(loc.line);
		}
	});
	const bindings = new Map([...FUNCTIONS].map(name => [name, name]));
	const globals = new Set(['globalThis', 'window', 'self', 'crypto']);
	for (const node of tree.body) {
		if (node.type !== 'ImportDeclaration') continue;
		const runtime = node.source.value.startsWith('.') && posix.join(posix.dirname(rel), node.source.value) === 'src/runtime/runtime.js';
		for (const { local, imported } of node.specifiers) {
			if (runtime && imported?.name === 'randomBytes') bindings.delete(local.name);
			else if (FUNCTIONS.has(imported?.name)) bindings.set(local.name, imported.name);
			else if (!imported && NATIVE_MODULE.test(node.source.value)) globals.add(local.name);
		}
	}
	const lines = text.split(/\r?\n/);
	const findings = [];
	function report(node, primitive) {
		const line = node.loc.start.line;
		if (primitive && !allowed.has(line)) {
			findings.push({ rel, line, primitive, snippet: lines[line - 1].trimStart().slice(0, 80) });
		}
	}
	function member(node, source, scope) {
		const module = nativeModule(source);
		const object = module ?? (source?.type === 'MemberExpression' ? memberName(source) : source?.name);
		const key = memberName(node);
		const path = object + '.' + key;
		if (scope.get(object) === false && source?.type === 'Identifier') return;
		if (MEMBERS.has(path) || (FUNCTIONS.has(key) && (module || globals.has(object) || scope.get(object)))) {
			report(node, path);
		}
	}
	function visit(node, parent, scope = new Map()) {
		if (node.type === 'ImportDeclaration') return;
		if (node.type === 'ChainExpression') return visit(node.expression, parent, scope);
		// Record ordinary local bindings as well as native CommonJS namespaces.
		if (node.params || node.type === 'Program' || node.type === 'BlockStatement') {
			scope = new Map(scope);
			for (const param of node.params ?? []) bind(scope, param);
			if (Array.isArray(node.body)) for (const statement of node.body) {
				for (const { id, init } of statement.declarations ?? []) bind(scope, id, init);
				if (statement.type === 'FunctionDeclaration') bind(scope, statement.id);
			}
		}
		if (node.type === 'ObjectPattern') {
			for (const prop of node.properties) {
				if (prop.type === 'RestElement') continue;
				member(prop, parent.init ?? parent.right, scope);
				if (prop.computed) visit(prop.key, prop, scope);
				if (prop.value.type !== 'Identifier') visit(prop.value, prop, scope);
			}
			return;
		}
		if (node.type === 'MemberExpression' && parent.operator !== 'typeof') {
			member(node, node.object, scope);
		} else if (node.type === 'Identifier') {
			if (!parent.computed && (parent.property === node || parent.key === node)) return;
			if (scope.has(node.name) || parent.operator === 'typeof') return;
			if (node.name === 'Date' && parent.callee === node) {
				if (parent.type === 'CallExpression') report(node, 'Date');
				else if (parent.arguments.every(arg => arg.type === 'SpreadElement')) report(node, 'new Date');
			} else report(node, bindings.get(node.name));
		}
		for (const child of Object.values(node)) {
			if (Array.isArray(child)) {
				for (const item of child) if (item?.type) visit(item, node, scope);
			} else if (child?.type) visit(child, node, scope);
		}
	}
	visit(tree);
	return findings;
}

function main() {
	const strict = process.argv.includes('--strict');
	const verbose = process.argv.includes('--verbose');
	const files = [];
	walk(root, files);
	files.sort();

	const all = [];
	for (const rel of files) all.push(...scanSource(rel, readFileSync(join(root, rel), 'utf8')));

	const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
	console.log(`check-determinism: ${pkg.name}@${pkg.version}`);
	console.log(`  ${files.length} framework source file(s) scanned, ${all.length} raw native-primitive reference(s) found.`);

	const errors = all.filter((f) => strict || isEnforced(f.rel));
	const warnings = all.filter((f) => !errors.includes(f));

	// Per-file summary so CI output stays bounded; --verbose lists each site.
	const byFile = new Map();
	for (const f of warnings) byFile.set(f.rel, (byFile.get(f.rel) || 0) + 1);
	if (byFile.size) {
		console.log(`  warn (route these through runtime.js as their area is migrated):`);
		for (const [rel, n] of [...byFile.entries()].sort()) {
			console.log(`    ~ ${rel}: ${n}`);
			if (verbose) for (const f of warnings.filter((w) => w.rel === rel)) {
				console.log(`        ${f.line}: ${f.primitive}  ${f.snippet}`);
			}
		}
	}

	if (errors.length) {
		console.error(`\ncheck-determinism FAILED (${errors.length} enforced violation(s)):`);
		for (const f of errors) console.error(`  x ${f.rel}:${f.line}  ${f.primitive}  ${f.snippet}`);
		console.error(`  Route these through runtime.js, or annotate the line with "// determinism-allow: <reason>".`);
		process.exitCode = 1;
		return;
	}

	console.log(`  OK - no enforced violations${strict ? '' : ' (warn mode)'}.`);
}

if (import.meta.main ?? (process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url)))) main();
