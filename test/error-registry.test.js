// Every catalog entry must have a live emit site and real source paths.

import { existsSync, readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { missingLeadFile, readLeadAtPin } from './lead-pin.js';
import { ADAPTER_ERROR_IDS, ADAPTER_ERROR_REGISTRY, adapterConsoleLine } from '../src/runtime/error-registry.js';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const srcRoot = path.join(repoRoot, 'src');

/** @type {{ f: string, s: string }[]} */
const corpus = [];
const walk = (dir) => {
	for (const entry of readdirSync(dir, { withFileTypes: true })) {
		const abs = path.join(dir, entry.name);
		if (entry.isDirectory()) walk(abs);
		else if (entry.name.endsWith('.js') && !abs.includes('error-registry')) {
			corpus.push({ f: abs, s: readFileSync(abs, 'utf8') });
		}
	}
};
walk(srcRoot);

/** @param {any} entry */
function emitSites(entry) {
	const key = entry.id.replace('ADAPTER-ERR-', '').replace(/-/g, '_');
	const hits = new Set();
	for (const c of corpus) {
		if (entry.event && c.s.includes(`'${entry.event}'`)) hits.add(c.f);
		if (c.s.includes(entry.id)) hits.add(c.f);
		if (c.s.includes(`ADAPTER_ERROR_IDS.${key}`)) hits.add(c.f);
	}
	return hits;
}

describe('error catalog', () => {
	it('follows the pinned lead registry order', async () => {
		const leadSource = readLeadAtPin(['src/runtime/error-registry.js']).get('src/runtime/error-registry.js');
		expect(leadSource, missingLeadFile('src/runtime/error-registry.js')).toBeTypeOf('string');
		const lead = await import('data:text/javascript;base64,' + Buffer.from(leadSource).toString('base64'));
		// NATIVE_LOAD belongs to the native addon loader.
		const sharedOrder = lead.ADAPTER_ERROR_REGISTRY
			.filter(entry => entry.id !== lead.ADAPTER_ERROR_IDS.NATIVE_LOAD)
			.map(entry => entry.id);
		expect(sharedOrder.length).toBeGreaterThan(0);
		// Carried from a later lead commit than the rest of the file.
		const later = readLeadAtPin(['src/runtime/error-registry.js'], '4714fc95').get('src/runtime/error-registry.js');
		const { ADAPTER_ERROR_REGISTRY: laterEntries } = await import('data:text/javascript;base64,' + Buffer.from(later).toString('base64'));
		const loop = entry => entry.id === ADAPTER_ERROR_IDS.SUBSCRIBE_HOOK_LOOP;
		const added = laterEntries.find(loop);
		expect(ADAPTER_ERROR_REGISTRY.find(loop)).toEqual({ ...added, messagePrefix: added.messagePrefix.replace('svelte-adapter-uws', 'svelte-adapter-ws') });
		sharedOrder.splice(sharedOrder.indexOf(ADAPTER_ERROR_IDS.SUBSCRIBE_OPEN) + 1, 0, added.id);
		expect(ADAPTER_ERROR_REGISTRY.map(entry => entry.id)).toEqual(sharedOrder);
		const refusal = entry => entry.id === ADAPTER_ERROR_IDS.RELAY_FRAME_REFUSED;
		const reference = lead.ADAPTER_ERROR_REGISTRY.find(refusal);
		expect(ADAPTER_ERROR_REGISTRY.find(refusal)).toEqual({
			...reference,
			messagePrefix: reference.messagePrefix.replace('svelte-adapter-uws', 'svelte-adapter-ws')
		});
	});

	it('links the cluster configuration error to operator guidance', () => {
		expect(ADAPTER_ERROR_REGISTRY.find(entry => entry.id === ADAPTER_ERROR_IDS.CLUSTER_CONFIG_REUSEPORT).link).toBe('https://svti.me/cluster-mode');
	});

	it('has a live emit site for every entry', () => {
		const dead = ADAPTER_ERROR_REGISTRY
			.filter((entry) => emitSites(entry).size === 0)
			.map((entry) => entry.id);
		expect(
			dead,
			'catalog entries nothing under src/ can emit (delete the entry, or wire the site through the registry): ' + dead.join(', ')
		).toEqual([]);
	});

	it('names only source files that exist', () => {
		const missing = [];
		for (const entry of ADAPTER_ERROR_REGISTRY) {
			for (const source of entry.sources) {
				if (!existsSync(path.join(repoRoot, source))) missing.push(`${entry.id} -> ${source}`);
			}
		}
		expect(missing, missing.join('\n')).toEqual([]);
	});

	it('keeps ids, key names and anchors aligned', () => {
		expect(ADAPTER_ERROR_REGISTRY.length).toBe(Object.keys(ADAPTER_ERROR_IDS).length);
		for (const entry of ADAPTER_ERROR_REGISTRY) {
			expect(entry.anchor).toBe(entry.id.toLowerCase());
			expect(entry.help).toBe('docs/errors.md#' + entry.anchor);
		}
	});

	it('documents prefixes in the shape their emitter actually prints', () => {
		for (const entry of ADAPTER_ERROR_REGISTRY) {
			if (entry.emission === 'direct') {
				// emitOperationalEvent prints the family's canonical diagnostic
				// head; a prefix that starts any other way is a line nothing
				// prints, and one whose fields disagree with the entry's own
				// component/event/severity is a line grep can never match.
				expect(
					entry.messagePrefix.startsWith(
						`[lantean/diagnostic source=svelte-adapter-ws component=${entry.component} ` +
						`event=${entry.event} severity=${entry.severity}] `
					),
					`${entry.id} documents a prefix its emitter never prints: ${entry.messagePrefix}`
				).toBe(true);
			}
			if (entry.emission === 'console') {
				// Console lines are plain, never the lantean diagnostic head.
				expect(entry.messagePrefix.includes('lantean/diagnostic'), entry.id).toBe(false);
				expect(() => adapterConsoleLine(entry.id)).not.toThrow();
			}
		}
	});
});
