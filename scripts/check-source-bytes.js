// Shared Git index and text helpers for the source encoding check.
import { execFileSync } from 'node:child_process';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const MAX_BUFFER = 64 * 1024 * 1024;

/** Tab and newline are the control characters source may hold anywhere; CR only before LF. */
const ALLOWED = new Set([0x09, 0x0a]);

/**
 * The multi-byte UTF-8 sequences that are refused, keyed by their code point.
 * U+0080..U+009F are the C1 controls (0xC2 0x80..0xC2 0x9F); U+200B, U+2028
 * and U+2029 are 0xE2 0x80 0x8B/0xA8/0xA9; U+FEFF is 0xEF 0xBB 0xBF.
 */
const INVISIBLE = new Map([
	[0x200b, [0xe2, 0x80, 0x8b]],
	[0x2028, [0xe2, 0x80, 0xa8]],
	[0x2029, [0xe2, 0x80, 0xa9]],
	[0xfeff, [0xef, 0xbb, 0xbf]]
]);

/**
 * What git records for each tracked path: the committed classification, the
 * working-copy classification, and the attribute that path resolves to.
 *
 * @param {string} [rootDirectory]
 * @returns {{ path: string, index: string, worktree: string, attr: string }[]}
 */
export function trackedEol(rootDirectory = root) {
	// -z: a path with a space or a non-ASCII character is printed as it is,
	// where the line form quotes and escapes it into a spelling no file has -
	// and a path the scan cannot open would count as scanned and clean.
	const output = execFileSync('git', ['ls-files', '--eol', '-z'], {
		cwd: rootDirectory, encoding: 'utf8', maxBuffer: MAX_BUFFER
	});
	const rows = [];
	for (const line of output.split('\0')) {
		if (!line.trim()) continue;
		// The attribute field holds SEVERAL space-separated attributes - this
		// repository's `* text=auto eol=lf` prints as `attr/text=auto eol=lf` - so
		// it runs up to the tab before the path, not to the first space. The
		// working-copy field is EMPTY for a path missing from disk, and that path
		// still has a staged blob to judge, so `w/` may match nothing. The path
		// runs to the end of the record, newline included: git allows one in
		// a name, and a dropped row would undercount rather than refuse.
		const match = /^i\/(\S+)\s+w\/(\S*)\s+attr\/([^\t]*?)\s*\t([\s\S]*)$/.exec(line);
		if (match) rows.push({ index: match[1], worktree: match[2], attr: match[3], path: match[4] });
	}
	return rows;
}

/**
 * The tracked paths whose working copy differs from the index, so the staged
 * blob has to be read on its own. A path deleted on disk is included: what is
 * staged is still what a commit would write.
 *
 * @param {string} [rootDirectory]
 * @returns {Set<string>}
 */
export function divergentPaths(rootDirectory = root) {
	const output = execFileSync('git', ['diff-files', '--name-only', '-z'], {
		cwd: rootDirectory, encoding: 'utf8', maxBuffer: MAX_BUFFER
	});
	return new Set(output.split('\0').filter(Boolean));
}

/**
 * The staged blob of each path, read in one `git cat-file --batch` so a tree
 * with many modified files costs one process rather than one per path. A path
 * git cannot resolve in the index maps to null.
 *
 * @param {Iterable<string>} paths
 * @param {string} [rootDirectory]
 * @returns {Map<string, Uint8Array | null>}
 */
export function indexBlobs(paths, rootDirectory = root) {
	const list = [...paths];
	const blobs = new Map();
	if (list.length === 0) return blobs;
	const output = execFileSync('git', ['cat-file', '--batch'], {
		cwd: rootDirectory, input: list.map((path) => `:${path}\n`).join(''), maxBuffer: MAX_BUFFER
	});
	let offset = 0;
	for (const path of list) {
		const end = output.indexOf(0x0a, offset);
		if (end === -1) { blobs.set(path, null); continue; }
		const header = output.subarray(offset, end).toString('utf8').split(' ');
		offset = end + 1;
		if (header[header.length - 1] === 'missing' || header.length < 3) { blobs.set(path, null); continue; }
		const size = Number(header[2]);
		blobs.set(path, output.subarray(offset, offset + size));
		// The object body is followed by one LF that is not part of it.
		offset += size + 1;
	}
	return blobs;
}

/** Does .gitattributes declare this path binary, so a binary blob is intended? */
export function declaredBinary(attr) {
	return /(^|\s)(-text|binary)(\s|$)/.test(attr);
}

/**
 * Where the disallowed control characters are in `bytes`, so the report can
 * name them. At most eight: one is enough to act on, and a file full of them
 * is an encoding accident whose first hit says so just as well.
 *
 * @param {Uint8Array} bytes
 * @returns {{ line: number, code: number }[]}
 */
export function controlCharacters(bytes) {
	const hits = [];
	let line = 1;
	for (let i = 0; i < bytes.length; i++) {
		const byte = bytes[i];
		if (byte === 0x0a) { line++; continue; }
		if (ALLOWED.has(byte)) continue;
		if (byte === 0x0d) {
			if (bytes[i + 1] === 0x0a) continue;
			hits.push({ line, code: byte });
		} else if (byte < 0x20 || byte === 0x7f) {
			hits.push({ line, code: byte });
		} else if (byte === 0xc2 && bytes[i + 1] >= 0x80 && bytes[i + 1] <= 0x9f) {
			hits.push({ line, code: bytes[i + 1] });
			i += 1;
		} else if (byte === 0xe2 || byte === 0xef) {
			const code = invisibleAt(bytes, i);
			if (code === 0) continue;
			hits.push({ line, code });
			i += 2;
		} else {
			continue;
		}
		if (hits.length >= 8) break;
	}
	return hits;
}

/** The refused three-byte code point starting at `i`, or 0 when the bytes are something else. */
function invisibleAt(bytes, i) {
	for (const [code, sequence] of INVISIBLE) {
		if (bytes[i] === sequence[0] && bytes[i + 1] === sequence[1] && bytes[i + 2] === sequence[2]) return code;
	}
	return 0;
}
