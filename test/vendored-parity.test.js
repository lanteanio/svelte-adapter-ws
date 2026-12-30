// The vendored-file parity gate: every file this adapter carries verbatim
// from svelte-adapter-uws is held byte-identical MECHANICALLY - content must
// equal svelte-adapter-uws's after the package-name substitution and the explicitly
// recorded adaptations below. Any other divergence fails, so a vendored copy
// cannot drift silently and an edit that belongs in svelte-adapter-uws cannot land
// only here. Like the platform parity gate, a missing lead checkout FAILS
// rather than skips: a drift gate without its oracle is not a gate.
//
// The manifest lives in test/vendored-manifest.json: one entry per vendored
// file, optionally with recorded `{ lead, ours }` adaptation hunks - `lead`
// is the exact text as it appears AFTER the package-name substitution, and
// `ours` is what this repo carries instead. Keep adaptations to what MUST
// differ (a header paragraph whose claim would be untrue here, an import
// path that has no counterpart); everything else stays verbatim so svelte-adapter-uws
// remains the single place the logic evolves.

import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { hasLeadCheckout, LEAD, missingLeadFile, readLeadAtPin, repoRoot, uwsRoot } from './lead-pin.js';


/**
 * @typedef {{ lead: string, ours: string }} Adaptation
 * @typedef {{ file: string, leadFile?: string, adaptations?: Adaptation[] }} VendoredEntry
 *   `file` is repo-relative and doubles as the path in svelte-adapter-uws unless
 *   `leadFile` overrides it.
 */

/** @type {VendoredEntry[]} */
const VENDORED = JSON.parse(
	readFileSync(path.join(repoRoot, 'test', 'vendored-manifest.json'), 'utf8')
);

/** @param {string} raw */
function normalize(raw) {
	return raw.replace(/\r\n/g, '\n');
}

/**
 * The package name, but not inside a `Symbol.for` key, which every package of
 * the process shares, and not svelte-adapter-uws-extensions, a package of its own.
 *
 * @param {string} source
 */
function withOurName(source) {
	return source.replace(/Symbol\.for\((['"`])[^'"`]*\1\)|svelte-adapter-uws(?!-extensions)/g,
		(found) => (found.startsWith('Symbol') ? found : 'svelte-adapter-ws'));
}

/** @type {Map<string, string | null>} */
const LEAD_SOURCES = readLeadAtPin([
	'src/safe-url.js',
	...VENDORED.map((entry) => entry.leadFile ?? entry.file)
]);

/** @param {string} leadRelativePath */
function leadSourceOf(leadRelativePath) {
	return LEAD_SOURCES.get(leadRelativePath.split(path.sep).join('/')) ?? null;
}

describe('vendored files stay byte-identical to svelte-adapter-uws', () => {
	it('finds the svelte-adapter-uws checkout its oracle reads from', () => {
		expect(
			hasLeadCheckout,
			`svelte-adapter-uws checkout not found at ${uwsRoot}; set UWS_SRC to its path`
		).toBe(true);
	});

	it('can read svelte-adapter-uws at the pinned revision', () => {
		expect(leadSourceOf('src/safe-url.js'), missingLeadFile('src/safe-url.js')).not.toBe(null);
	});

	it('names the commits a file is read from when one of them is missing', () => {
		expect(missingLeadFile('src/safe-url.js')).toContain(LEAD.fileRevisions['src/safe-url.js'] || LEAD.rev);
	});

	// The global symbol registry is shared by every package in the process, so
	// the package-name substitution must not reach its keys.
	it('keeps svelte-adapter-uws\'s spelling of every Symbol.for key', () => {
		const renamed = [];
		for (const entry of VENDORED) {
			if (!entry.file.startsWith('src/')) continue;
			const lead = leadSourceOf(entry.leadFile ?? entry.file) ?? '';
			const ours = readFileSync(path.join(repoRoot, entry.file), 'utf8');
			for (const [, key] of lead.matchAll(/Symbol\.for\('([^']+)'\)/g)) {
				const substituted = key.replace(/svelte-adapter-uws/g, 'svelte-adapter-ws');
				if (substituted !== key && ours.includes(`Symbol.for('${substituted}')`)) renamed.push(entry.file + ' ' + substituted);
			}
		}
		expect(renamed).toEqual([]);
	});

	for (const entry of VENDORED) {
		it(`${entry.file} matches svelte-adapter-uws modulo the recorded adaptations`, () => {
			const leadRelative = entry.leadFile ?? entry.file;
			const oursPath = path.join(repoRoot, entry.file);
			const leadSource = leadSourceOf(leadRelative);
			expect(leadSource, missingLeadFile(leadRelative)).not.toBe(null);
			expect(existsSync(oursPath), `vendored file missing: ${oursPath}`).toBe(true);

			let expected = withOurName(normalize(/** @type {string} */ (leadSource)));
			for (const adaptation of entry.adaptations ?? []) {
				expect(
					expected.includes(adaptation.lead),
					`recorded adaptation no longer matches svelte-adapter-uws in ${entry.file}; ` +
					're-derive it from the current lead source'
				).toBe(true);
				// `all` marks a hunk that recurs (a renamed type used many
				// times); default is exactly-once so an unexpected repeat of a
				// single-site hunk still fails.
				expected = adaptation.all
					? expected.replaceAll(adaptation.lead, () => adaptation.ours)
					: expected.replace(adaptation.lead, () => adaptation.ours);
			}
			expect(normalize(readFileSync(oursPath, 'utf8'))).toBe(expected);
		});
	}
});
