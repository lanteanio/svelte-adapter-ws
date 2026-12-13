// Check the facts operators search for in docs/errors.md. The explanations,
// headings and order of entries can change independently of the runtime.
import { readFileSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import MarkdownIt from 'markdown-it';
import { ADAPTER_ERROR_REGISTRY } from '../src/runtime/error-registry.js';
import { scanEmittedEvents, findGhostRegistryEntries, findUnindexedFailures, validateErrorRegistry } from './error-event-coverage.js';

const markdown = new MarkdownIt();
const spans = (children) => children.filter(child => child.type === 'code_inline').map(child => child.content);
const links = (children) => children.filter(child => child.type === 'link_open').map(child => child.attrGet('href'));
const text = (children) => children.map(child => child.content).join('');

// Read rendered cells, including prefixes that contain pipes or backticks.
// Each reverse lookup belongs to one list, keyed by event or console prefix.
function readIndex(index, errors) {
	const rows = new Map();
	const lookups = new Map();
	const destinations = new Set();
	let row;
	let list;
	for (const token of markdown.parse(index, {})) {
		if (token.type === 'tr_open') row = [];
		if (token.type === 'th_open') row = undefined;
		if (token.type === 'tr_close') {
			if (row?.length) {
				const key = text(row[0]);
				if (rows.has(key)) errors.push('Duplicate index row: ' + key);
				rows.set(key, row);
			}
			row = undefined;
		}
		if (token.type === 'bullet_list_open') list = new Set();
		if (token.type === 'bullet_list_close') list = undefined;
		if (token.type !== 'inline') continue;
		const children = token.children;
		for (const link of links(children)) destinations.add(link);
		if (row) row.push(children);
		if (!list) continue;
		const anchor = links(children).find(link => link.startsWith('#adapter-err-'));
		if (!anchor) continue;
		if (lookups.has(anchor)) errors.push('Duplicate reverse lookup: ' + anchor);
		lookups.set(anchor, { children, list });
	}
	return { rows, lookups, destinations };
}

export function validateErrorReference(document, entries = ADAPTER_ERROR_REGISTRY, scan = scanEmittedEvents()) {
	const errors = [
		...validateErrorRegistry(entries),
		...findGhostRegistryEntries(entries, scan),
		...findUnindexedFailures(scan, entries)
	];
	const [index, ...parts] = document.split(/<a id="(adapter-err-[^"]+)"><\/a>/);
	const sections = new Map();
	for (let i = 0; i < parts.length; i += 2) {
		if (sections.has(parts[i])) errors.push('Duplicate help anchor: ' + parts[i]);
		sections.set(parts[i], parts[i + 1]);
	}

	const { rows, lookups, destinations } = readIndex(index, errors);
	for (const entry of entries) {
		const anchor = '#' + entry.anchor;
		const code = entry.code || entry.event;
		const [key = [], event = [], prefix = []] = rows.get(entry.id) ?? [];
		if (!links(key).includes(anchor) || text(event) !== code || !spans(event).includes(code) ||
			text(prefix) !== entry.messagePrefix || !spans(prefix).includes(entry.messagePrefix)) {
			errors.push(entry.id + ': missing or incorrect index link, code or message prefix');
		}
		rows.delete(entry.id);
		const lookup = lookups.get(anchor);
		const consoleLine = entry.emission === 'console';
		const search = consoleLine ? entry.messagePrefix : entry.event;
		if (!lookup || !text(lookup.children).includes(entry.id) || !spans(lookup.children).includes(search)) {
			errors.push(entry.id + ': missing event or console prefix in reverse lookup');
		} else {
			lookup.list.add(consoleLine);
			if (lookup.list.size > 1) errors.push(entry.id + ': console lines mixed with diagnostic events');
		}
		lookups.delete(anchor);

		const section = sections.get(entry.anchor);
		if (!section) {
			errors.push(entry.id + ': missing help section');
			continue;
		}
		sections.delete(entry.anchor);
		const tokens = markdown.parse(section, {});
		const children = tokens.flatMap(token => token.children || []);
		const values = new Set(spans(children));
		for (const value of [entry.id, code, entry.messagePrefix, entry.help, entry.link]) {
			if (value && !values.has(value)) errors.push(entry.id + ': missing help value ' + value);
		}
		const sources = new Set(links(children));
		for (const source of entry.sources) {
			if (!sources.has('../' + source.replace(/\\/g, '/'))) errors.push(entry.id + ': missing source ' + source);
		}

		// In addition to code, prefix, help, sources and an optional shortlink,
		// operators need a cause, consequence, recovery and next action.
		const labels = new Set();
		for (const token of tokens) {
			if (token.type !== 'inline') continue;
			const end = token.children.findIndex(child => child.type === 'strong_close');
			if (end > 0 && text(token.children.slice(end + 1)).trim()) {
				labels.add(text(token.children.slice(0, end)).trim().toLowerCase());
			}
		}
		const metadata = [code, entry.messagePrefix, entry.help, entry.sources, entry.link].filter(Boolean);
		if (labels.size < metadata.length + 4) errors.push(entry.id + ': incomplete operator guidance');
	}
	for (const key of sections.keys()) errors.push('Unregistered help section: ' + key);
	for (const key of lookups.keys()) errors.push('Unregistered reverse lookup: ' + key);

	// Informational rows are examples. Check those that appear without
	// asking authors to maintain a full list of debug and trace messages.
	const indexed = new Set(entries.map(entry => entry.event));
	const informational = new Map(scan.events.filter(event => !indexed.has(event.event)).map(event => [event.event, event]));
	for (const [name, [, components = [], levels = [], sources = []]] of rows) {
		const record = informational.get(name);
		if (!record || !record.components.every(value => spans(components).includes(value)) ||
			!record.severities.every(value => text(levels).split(/,\s*/).includes(value)) ||
			!record.sources.every(source => links(sources).includes('../' + source))) {
			errors.push(name + ': unknown or incorrect informational event');
		}
	}
	for (const repo of ['svelte-realtime', 'svelte-adapter-uws-extensions']) {
		if (!['dev', 'main'].some(ref => destinations.has('https://github.com/lanteanio/' + repo + '/blob/' + ref + '/docs/errors.md'))) {
			errors.push('Missing error reference for ' + repo);
		}
	}
	return errors;
}

if (import.meta.main ?? (process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url)))) {
	const document = readFileSync(new URL('../docs/errors.md', import.meta.url), 'utf8');
	const errors = validateErrorReference(document);
	if (errors.length) {
		console.error(errors.join('\n'));
		process.exitCode = 1;
	} else {
		console.log('Checked ' + ADAPTER_ERROR_REGISTRY.length + ' entries in docs/errors.md.');
	}
}
