// Reading svelte-adapter-uws at the revision this repo vendored from.
//
// Every parity gate reads svelte-adapter-uws at THAT commit, not from its working tree:
// that checkout may have edits of its own, and a file saved there half done
// would turn a gate red for a change that is not ours and is not even
// committed. Pinning also makes "carried from svelte-adapter-uws" reproducible - the same
// two checkouts give the same verdict on any machine, today and next month.
//
// Moving to a newer lead is deliberate: bump `rev` in test/vendored-lead.json,
// re-derive every vendored file against it, read what changed, and commit the
// pin with the re-vendored files. A fileRevisions entry pins a separately
// carried contract without changing the revision used by other source gates.

import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
export const uwsRoot = process.env.UWS_SRC || path.resolve(repoRoot, '..', 'svelte-adapter-uws');

export const LEAD = JSON.parse(
	readFileSync(path.join(repoRoot, 'test', 'vendored-lead.json'), 'utf8')
);

/**
 * Every lead file is read through git at its pin, so any checkout with a
 * repository serves, whatever branch its working tree is on.
 */
export const hasLeadCheckout = existsSync(path.join(uwsRoot, '.git'));

/**
 * What to do about a lead file readLeadAtPin returned null for, naming the
 * commits that file is read from.
 *
 * @param {string} file
 * @param {string} [revision] the single revision it was read at, if one was passed
 */
export function missingLeadFile(file, revision) {
	const section = revision ? undefined : LEAD.fileSections?.[file]?.rev;
	return `${file} is pinned to ${revision || LEAD.fileRevisions?.[file] || LEAD.rev}` +
		(section ? ` with line ranges from ${section}` : '') +
		`, which the svelte-adapter-uws checkout at ${uwsRoot} does not have; ` +
		`fetch the svelte-adapter-uws branch that contains ${section ? 'both commits' : 'the commit'}`;
}

/**
 * Every requested file's content at the pinned lead revision, read in ONE
 * `git cat-file --batch` pass. A `git show` per entry is the obvious spelling
 * and costs a process per file - around a minute of pure spawn overhead across
 * the vendored manifest, paid on every suite run.
 *
 * The batch protocol answers each request line with `<sha> <type> <size>` and
 * then exactly `size` BYTES followed by a newline, or `<request> missing`. The
 * size is in bytes, so the payload has to be sliced out of a Buffer and decoded
 * after - slicing a decoded string would desynchronise the reader on the first
 * file containing any multi-byte character.
 *
 * @param {string[]} leadRelativePaths
 * @param {string} [revision] Read this single revision without per-file or section overrides.
 * @returns {Map<string, string | null>} null value = absent at that revision
 */
export function readLeadAtPin(leadRelativePaths, revision) {
	/** @type {Map<string, string | null>} */
	const out = new Map();
	const requests = leadRelativePaths.map((p) => p.split(path.sep).join('/'));
	if (requests.length === 0) return out;

	// A codec and its callers can share a file with a separately versioned
	// command path. Fetch both immutable sources in the same Git batch.
	const requestsWithSections = revision ? [] : [...new Set(requests.filter((p) => LEAD.fileSections?.[p]))];
	const sources = requests.map((p) => `${revision || LEAD.fileRevisions?.[p] || LEAD.rev}:${p}`);
	for (const p of requestsWithSections) sources.push(`${LEAD.fileSections[p].rev}:${p}`);

	let stdout;
	try {
		stdout = execFileSync('git', ['-C', uwsRoot, 'cat-file', '--batch'], {
			input: sources.join('\n') + '\n',
			maxBuffer: 512 * 1024 * 1024,
			stdio: ['pipe', 'pipe', 'ignore']
		});
	} catch {
		for (const p of requests) out.set(p, null);
		return out;
	}

	let at = 0;
	for (const [index, request] of requests.concat(requestsWithSections).entries()) {
		const newline = stdout.indexOf(0x0a, at);
		if (newline === -1) { out.set(request, null); continue; }
		const header = stdout.toString('utf8', at, newline);
		if (header.endsWith(' missing')) { out.set(request, null); at = newline + 1; continue; }
		const size = Number(header.slice(header.lastIndexOf(' ') + 1));
		const start = newline + 1;
		const source = stdout.toString('utf8', start, start + size);
		at = start + size + 1; // trailing newline the batch writer appends
		if (index < requests.length) {
			out.set(request, source);
			continue;
		}
		const base = out.get(request);
		if (base == null) continue;
		// Each row replaces [first, end) with [from, to), using one-based
		// line numbers in the two pinned blobs. Later edits cannot shift
		// the coordinates of earlier ones.
		const lines = base.split('\n');
		// The development plugin builds its platform one level shallower.
		// Preserve every token in the shared method while moving the block.
		for (const [first, end] of LEAD.fileSections[request].unindent ?? []) {
			if (first < 1 || first >= end || end > lines.length) throw new Error('Invalid indentation range for ' + request);
			for (let i = first - 1; i < end - 1; i++) {
				if (!lines[i].startsWith('\t')) throw new Error('Expected an indented block in ' + request);
				lines[i] = lines[i].slice(1);
			}
		}
		const donor = source.split('\n');
		let limit = lines.length;
		for (const [first, end, from, to] of [...LEAD.fileSections[request].ranges].reverse()) {
			if (first < 1 || first > end || end > limit || from < 1 || from >= to || to > donor.length) {
				throw new Error('Invalid lead source range for ' + request);
			}
			lines.splice(first - 1, end - first, ...donor.slice(from - 1, to - 1));
			limit = first;
		}
		out.set(request, lines.join('\n'));
	}
	return out;
}
