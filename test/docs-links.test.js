// Every link from one of our documents to another leads to a file and a heading that exist.
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';

const root = fileURLToPath(new URL('..', import.meta.url));
const documents = ['.', 'docs'].flatMap((dir) => readdirSync(path.join(root, dir)).filter((file) => file.endsWith('.md')).map((file) => path.join(root, dir, file)));

/** The lines of a document outside its code blocks, code in a line taken out. */
function prose(file) {
	let fence = null;
	return readFileSync(file, 'utf8').split(/\r?\n/).map((line) => {
		const mark = /^\s*(`{3,}|~{3,})/.exec(line)?.[1];
		if (mark && (fence === null || mark.startsWith(fence))) { fence = fence === null ? mark : null; return ''; }
		return fence === null ? line : '';
	});
}

/** The names GitHub gives the headings of a document, and the ones it sets itself. */
function anchors(file) {
	const names = new Set(), seen = new Map();
	for (const line of prose(file)) {
		for (const [, id] of line.matchAll(/<a (?:id|name)="([^"]+)"/g)) names.add(id);
		const heading = /^#{1,6}\s+(.*?)\s*#*$/.exec(line)?.[1];
		if (heading === undefined) continue;
		const text = heading.replace(/\[([^\]]*)\]\([^)]*\)/g, '$1').replace(/<[^>]+>/g, '');
		const slug = text.toLowerCase().replace(/[^\p{L}\p{N}\p{M} _-]/gu, '').replace(/ /g, '-');
		const count = seen.get(slug) ?? 0;
		seen.set(slug, count + 1);
		names.add(count ? slug + '-' + count : slug);
	}
	return names;
}

it('links between the documents lead to a heading', () => {
	const known = new Map(), dead = [];
	for (const file of documents) {
		prose(file).forEach((line, i) => {
			for (const [, target] of line.replace(/`[^`]*`/g, '').matchAll(/\]\(([^)\s]+)\)/g)) {
				if (/^[a-z]+:/.test(target)) continue;
				const [name, anchor] = target.split('#'), to = name ? path.resolve(path.dirname(file), name) : file;
				let found = existsSync(to);
				if (found && anchor && to.endsWith('.md')) {
					if (!known.has(to)) known.set(to, anchors(to));
					found = known.get(to).has(anchor);
				}
				if (!found) dead.push(path.relative(root, file) + ':' + (i + 1) + ' ' + target);
			}
		});
	}
	expect(dead).toEqual([]);
});
