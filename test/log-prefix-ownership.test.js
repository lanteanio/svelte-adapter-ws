// Server log lines name this adapter in their leading tag. The bare [ws],
// [tls], [primary] and [pressure] tags belong to svelte-adapter-uws in the
// family's shared prefix table, so a line printed here under one of them is
// attributed to the other package by every parser that follows that table.

import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse, tokTypes } from 'acorn';
import { describe, expect, it } from 'vitest';
import { parseDiagnostic } from '../src/observability.js';
import { ADAPTER_ERROR_REGISTRY, adapterConsoleLine } from '../src/runtime/error-registry.js';

const srcRoot = fileURLToPath(new URL('../src/', import.meta.url));
const BARE = /^\[(ws|tls|primary|pressure|adapter-ws\/testing)\] /;

/** @param {string} source */
function barePrefixes(source) {
	const lines = [];
	let previous;
	parse(source, {
		ecmaVersion: 'latest', sourceType: 'module', locations: true,
		onToken({ type, value, loc }) {
			// Only the first part of a template can begin the log line.
			const opening = type === tokTypes.string || (type === tokTypes.template && previous === tokTypes.backQuote);
			if (opening && BARE.test(value)) lines.push(loc.start.line);
			previous = type;
		}
	});
	return lines;
}

describe('server log prefixes', () => {
	it('recognizes escaped strings and template openings and ignores comments', () => {
		expect(barePrefixes([
			"// Avoid '[ws] ' in server logs.",
			"console.warn('\\x5btls] failed');",
			'console.warn(`[primary] ${reason}`);',
			'console.warn(`${name}[pressure] warning`);'
		].join('\n'))).toEqual([2, 3]);
	});

	it('keeps bare prefixes owned by another package out of server strings', () => {
		// Browser clients write to the browser console.
		const files = readdirSync(srcRoot, { recursive: true })
			.map(file => file.replaceAll('\\', '/'))
			.filter(file => file.endsWith('.js') && !/^(?:client(?:-[^/]+)?|plugins\/[^/]+\/client)\.js$/.test(file));
		expect(files.length).toBeGreaterThan(0);
		const offenders = [];
		for (const file of files) {
			const source = readFileSync(path.join(srcRoot, file), 'utf8');
			for (const line of barePrefixes(source)) offenders.push(file + ':' + line);
		}
		expect(offenders).toEqual([]);
	});

	it.each([
		['svelte-adapter-ws/runtime.websocket', 'runtime.websocket'],
		['svelte-adapter-ws/runtime.tls', 'runtime.tls'],
		['svelte-adapter-ws/runtime.primary', 'runtime.primary'],
		['svelte-adapter-ws/runtime.testing', 'runtime.testing']
	])('attributes [%s] lines to this adapter', (prefix, component) => {
		expect(parseDiagnostic(`[${prefix}] listener failed`, { defaultSeverity: 'warn' })).toMatchObject({
			format: 'legacy',
			record: { source: 'svelte-adapter-ws', component, event: 'diagnostic.legacy', severity: 'warn' }
		});
	});

	it('attributes every indexed console line to this adapter', () => {
		const consoleEntries = ADAPTER_ERROR_REGISTRY.filter((entry) => entry.emission === 'console');
		expect(consoleEntries.length).toBeGreaterThan(0);
		for (const entry of consoleEntries) {
			const parsed = parseDiagnostic(adapterConsoleLine(entry.id, ' detail'), { defaultSeverity: 'error' });
			expect(parsed?.record.source, entry.id).toBe('svelte-adapter-ws');
			expect(parsed?.record.attributes.legacyPrefix.startsWith('svelte-adapter-ws'), entry.id).toBe(true);
		}
	});
});
