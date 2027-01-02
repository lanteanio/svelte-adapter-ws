// Substituted by the adapter's build step; free identifiers until then.
/* global PRECOMPRESS */
/* global STATIC_DOTFILES */
/* global STATIC_LAST_MODIFIED */
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { appPath, base, prerendered } from '../manifest-bridge.js';
import { excludedDotPath } from '../utils/dot-path.js';
import { mimeLookup } from '../utils/mime.js';
import { contentDispositionValue, mergeStaticHeaders, resolveStaticCacheControl } from '../utils/static-headers.js';
import { parseRange } from '../utils/byte-range.js';
import { parseHttpDate } from '../utils/http-date.js';
import { negotiateEncoding } from '../utils/content-coding.js';
import { locationTarget } from '../utils/location-target.js';
import { revalidationHeaders } from '../utils/revalidation-headers.js';
import { monotonicNow, now } from '../runtime.js';
import { staticLastModifiedTime } from './static-last-modified.js';
import { staticCache, prerenderedDirStyle, decodeCache } from './state.js';
import { emitOperationalEvent } from '../diagnostic.js';
import { markOutputPending, send400, wireValue } from './http-helpers.js';
import { releaseHttpReadIfFull } from './read-turn.js';

// File extensions that browsers cannot render inline. Serving these with
// Content-Disposition: attachment prompts a download dialog instead of
// showing a blank or error page.
const DOWNLOAD_EXTENSIONS = new Set([
	'.zip', '.tar', '.tgz', '.gz', '.br', '.zst', '.bz2', '.xz', '.7z', '.rar',
	'.exe', '.msi', '.dmg', '.pkg', '.deb', '.rpm', '.apk', '.ipa',
	'.iso', '.img', '.bin'
]);

// Every static representation varies on Accept-Encoding: the coding negotiated
// for one client must never be replayed from a shared cache to another. Also
// written on 304 responses, which update a stored entry and must not erase the
// dimension that entry is keyed on.
const VARY_ON = 'Accept-Encoding';

const NON_ASCII = /[^\x00-\x7f]/;

// This module sits one level below the runtime payload root (in handler/), but
// the client/ and prerendered/ asset directories the build emits live at that
// root next to the entry, so resolve up one level from this file's own location.
const __dirname = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');

/**
 * Normalize a canonical directory path for `visitedDirs` membership checks.
 * Windows filesystems are case-insensitive, so junctions pointing at the same
 * directory with different drive or segment casing collapse to one key.
 * @param {string} p
 * @returns {string}
 */
function dirVisitKey(p) {
	return process.platform === 'win32' ? p.toLowerCase() : p;
}

/**
 * Return the POSIX-style relative path of `targetReal` within `rootReal` when
 * `targetReal` is confined to `rootReal` and allowed under `STATIC_DOTFILES`,
 * or `null` if it escapes `rootReal` or targets a dot-excluded path.
 * @param {string} rootReal
 * @param {string} targetReal
 * @returns {string | null}
 */
function confinedRelative(rootReal, targetReal) {
	const rel = path.relative(rootReal, targetReal);
	if (rel !== '' && (rel === '..' || rel.startsWith('..' + path.sep) || rel.startsWith('../') || path.isAbsolute(rel))) {
		return null;
	}
	const posixRel = rel.replace(/\\/g, '/');
	if (!STATIC_DOTFILES && posixRel !== '' && excludedDotPath(posixRel)) {
		return null;
	}
	return posixRel;
}

/**
 * Resolve `filePath` to a regular file confined within `rootReal`, or null if
 * missing, a directory/non-file, a broken symlink, pointing outside `rootReal`,
 * or targeting a dot-excluded path when `STATIC_DOTFILES` is disabled.
 * @param {string} filePath
 * @param {string} rootReal
 * @returns {string | null}
 */
function resolveConfinedFile(filePath, rootReal) {
	let lstat;
	try {
		lstat = fs.lstatSync(filePath);
	} catch {
		return null;
	}
	if (lstat.isSymbolicLink()) {
		let targetReal;
		try {
			targetReal = fs.realpathSync(filePath);
		} catch {
			return null;
		}
		if (confinedRelative(rootReal, targetReal) === null) return null;
		try {
			return fs.statSync(targetReal).isFile() ? targetReal : null;
		} catch {
			return null;
		}
	}
	return lstat.isFile() ? filePath : null;
}

/**
 * Recursively walk a directory and call fn for each confined regular file.
 * Resolves the root once, skips broken, out-of-root, or dot-excluded symlink
 * targets, and tracks every visited real directory globally so symlink cycles,
 * dense cliques, and diamond DAGs run in O(V + E). Real directories are always
 * walked before deferred symlinked directories so a symlink cannot shadow a
 * canonical directory path.
 * @param {string} rootDir
 * @param {(relPath: string, absPath: string, rootReal: string, resolvedPath: string, stat: import('node:fs').Stats) => void} fn
 */
function walk(rootDir, fn) {
	let rootReal;
	try {
		rootReal = fs.realpathSync(rootDir);
	} catch {
		return;
	}
	let rootStat;
	try {
		rootStat = fs.statSync(rootReal);
	} catch {
		return;
	}
	if (!rootStat.isDirectory()) return;

	/** @type {Set<string>} */
	const visitedDirs = new Set([dirVisitKey(rootReal)]);
	/** @type {{ targetReal: string, rel: string }[]} */
	const deferredSymlinkDirs = [];

	/**
	 * @param {string} dir
	 * @param {string} prefix
	 */
	function visit(dir, prefix) {
		let entries;
		try {
			entries = fs.readdirSync(dir);
		} catch {
			return;
		}
		for (const entry of entries) {
			const rel = prefix ? `${prefix}/${entry}` : entry;
			// Dot-segment paths never enter the index, so the request path has
			// nothing to bypass - the cache simply has no entry, and an encoded
			// traversal decodes to a key that is not there. A refused directory is
			// not descended into either, so an unpacked .git is never even read.
			// `.well-known` stays served; excludedDotPath carries the exact rule,
			// and the build warns about every path this skips.
			if (!STATIC_DOTFILES && excludedDotPath(rel)) continue;
			const abs = path.join(dir, entry);
			let lstat;
			try {
				lstat = fs.lstatSync(abs);
			} catch {
				continue;
			}
			if (lstat.isSymbolicLink()) {
				let targetReal;
				try {
					targetReal = fs.realpathSync(abs);
				} catch {
					continue;
				}
				if (confinedRelative(rootReal, targetReal) === null) continue;
				let targetStat;
				try {
					targetStat = fs.statSync(targetReal);
				} catch {
					continue;
				}
				if (targetStat.isDirectory()) {
					deferredSymlinkDirs.push({ targetReal, rel });
				} else if (targetStat.isFile()) {
					fn(rel, abs, rootReal, targetReal, targetStat);
				}
			} else if (lstat.isDirectory()) {
				let dirReal;
				try {
					dirReal = fs.realpathSync(abs);
				} catch {
					continue;
				}
				if (confinedRelative(rootReal, dirReal) === null) continue;
				const key = dirVisitKey(dirReal);
				if (visitedDirs.has(key)) continue;
				visitedDirs.add(key);
				visit(dirReal, rel);
			} else if (lstat.isFile()) {
				fn(rel, abs, rootReal, abs, lstat);
			}
		}
	}

	visit(rootReal, '');
	for (let i = 0; i < deferredSymlinkDirs.length; i++) {
		const { targetReal, rel } = deferredSymlinkDirs[i];
		const key = dirVisitKey(targetReal);
		if (visitedDirs.has(key)) continue;
		visitedDirs.add(key);
		visit(targetReal, rel);
	}
}

/**
 * The validator for one content-coding of an asset.
 *
 * A content-coding produces a DISTINCT representation, and distinct
 * representations need distinct validators (RFC 9110 8.8). Sharing the identity
 * ETag across codings makes a compressed copy and an uncompressed copy claim to
 * be the same octets, so a client resuming its compressed download with
 * If-Range gets a match and is handed identity bytes at offsets it computed
 * against the compressed stream - a silently corrupt file. Suffixing the coding
 * keeps each representation independently cacheable and turns a
 * cross-representation If-Range into a mismatch, which is the safe outcome.
 * This is the validator half only: what makes the offsets themselves right is
 * serveStatic cutting the range out of the representation it negotiated.
 *
 * The identity tag is a digest of the bytes served, which makes it strong. A
 * coded tag names the same digest with the coding inside the closing quote and
 * stays weak: the next build's encoder may produce other bytes for it.
 * Immutable assets carry no validator at all.
 *
 * @param {string} baseEtag - the identity ETag, '' for immutable assets
 * @param {'zstd' | 'br' | 'gzip'} encoding
 * @returns {string}
 */
function representationEtag(baseEtag, encoding) {
	if (!baseEtag) return '';
	return `W/${baseEtag.slice(0, -1)}-${encoding}"`;
}

/**
 * Derive the response headers for one content-coding of an asset, once at index
 * time. Only the validator differs from the identity tuples, plus the
 * Content-Encoding that names the coding.
 *
 * `accept-ranges: bytes` is deliberately kept: a byte range is served from
 * whichever representation the request negotiated, so the coded copy really can
 * satisfy one, in its own coordinates.
 *
 * @param {[string, string][]} base - identity tuples, already merged with staticHeaders
 * @param {string} variantEtag - this coding's validator, '' for immutable assets
 * @param {'zstd' | 'br' | 'gzip'} encoding
 * @returns {[string, string][]}
 */
function variantHeaders(base, variantEtag, encoding) {
	/** @type {[string, string][]} */
	const out = [];
	for (let i = 0; i < base.length; i++) {
		if (base[i][0] === 'etag') {
			out.push(['etag', variantEtag]);
			continue;
		}
		out.push([base[i][0], base[i][1]]);
	}
	out.push(['content-encoding', encoding]);
	return out;
}

/**
 * The flat [k1, v1, k2, v2, ...] array node's writeHead accepts for a 304:
 * the representation's revalidation tuples and nothing else. Baked once per
 * representation at index time, as the 200 arrays are.
 *
 * @param {[string, string][]} tuples - the representation's 200 tuples
 * @returns {string[]}
 */
function flattenRevalidation(tuples) {
	const kept = revalidationHeaders(tuples);
	/** @type {string[]} */
	const flat = [];
	for (let i = 0; i < kept.length; i++) {
		flat.push(kept[i][0], kept[i][1]);
	}
	return flat;
}

/**
 * Flatten header tuples plus content-type and content-length into the flat
 * [k1, v1, k2, v2, ...] array node's writeHead accepts. Precomputed once per
 * representation at index time so the per-request 200 path is one writeHead
 * with zero allocation.
 *
 * @param {[string, string][]} tuples
 * @param {string} contentType
 * @param {number} contentLength
 * @returns {(string | number)[]}
 */
function flattenHeaders(tuples, contentType, contentLength) {
	/** @type {(string | number)[]} */
	const flat = ['content-type', contentType];
	for (let i = 0; i < tuples.length; i++) {
		flat.push(tuples[i][0], tuples[i][1]);
	}
	// Last: node re-encodes a content-disposition stored after a content-length
	// as latin1, which takes apart the UTF-8 bytes wireValue spelled for it.
	flat.push('content-length', contentLength);
	return flat;
}

// Only generated clean-path aliases need ownership metadata. If a real name
// is indexed later, remove its alias and the alias's redirect style together;
// otherwise a decomposed directory could make a real composed file redirect.
/** @type {Map<string, { entry: import('./state.js').StaticEntry, directory: boolean }>} */
const cleanAliases = new Map();

/** @param {string} name */
function removeCleanAlias(name) {
	const previous = cleanAliases.get(name);
	if (previous !== undefined) {
		const key = previous.directory ? name + '/' : name;
		if (staticCache.get(key) === previous.entry) staticCache.delete(key);
		if (previous.directory) prerenderedDirStyle.delete(name);
		cleanAliases.delete(name);
	}
}

/**
 * Register a prerendered page's canonical clean path and optional NFC alias.
 * @param {string} name - bare directory path, or canonical file-style path
 * @param {import('./state.js').StaticEntry} entry
 * @param {boolean} directory
 */
function cacheCleanPath(name, entry, directory) {
	removeCleanAlias(name);
	// A literal file from the client directory owns its path in either indexing order.
	if (staticCache.has(name) || staticCache.has(name + '/')) return;
	staticCache.set(directory ? name + '/' : name, entry);
	cleanAliases.set(name, { entry, directory });
	if (directory) prerenderedDirStyle.add(name);

	const composed = name.normalize('NFC');
	if (composed === name || !NON_ASCII.test(composed) ||
		staticCache.has(composed) || staticCache.has(composed + '/') ||
		prerenderedDirStyle.has(composed)) return;
	staticCache.set(directory ? composed + '/' : composed, entry);
	if (directory) prerenderedDirStyle.add(composed);
	cleanAliases.set(composed, { entry, directory });
}

// Static bodies are written as views of the startup cache, and a plain socket
// keeps a reference to the bytes it has not sent yet, so a reader that stops
// reading retains no copy of them. A TLS socket instead encrypts whatever it
// is handed into its own output buffer at once, which for a whole body would
// hold one encrypted copy per stalled reader. So a TLS socket is handed a
// large cached body one slice at a time, the next once the last has been
// written; the response itself still ends at once, exactly as before.
// One MiB amortizes TLS callbacks while keeping each socket's encrypted backlog bounded.
const STATIC_BACKPRESSURE_THRESHOLD = 1024 * 1024;

/** The allocations of cached bodies larger than one slice. */
/** @type {WeakSet<ArrayBufferLike>} */
const pacedBodies = new WeakSet();

/** @param {import('./state.js').StaticBody | undefined} buffer */
function paceLargeBody(buffer) {
	if (Buffer.isBuffer(buffer) && buffer.byteLength > STATIC_BACKPRESSURE_THRESHOLD) pacedBodies.add(buffer.buffer);
}

/** @param {unknown} chunk */
function pacedChunk(chunk) {
	return chunk instanceof Uint8Array && chunk.byteLength > STATIC_BACKPRESSURE_THRESHOLD && pacedBodies.has(chunk.buffer);
}

/**
 * Hand a TLS socket's writes of large cached bodies over a slice at a time.
 * Every other write passes through unchanged, as one write.
 * @param {any} socket
 */
function paceSocketWrites(socket) {
	const writeGeneric = socket._writeGeneric;
	if (typeof writeGeneric !== 'function') return;
	/**
	 * @param {boolean} writev
	 * @param {any} data
	 * @param {string} encoding
	 * @param {(error?: Error | null) => void} cb
	 */
	const pacedWrite = function(writev, data, encoding, cb) {
		/** @type {{ chunk: any, encoding: string }[] | null} */
		let entries = null;
		if (writev) {
			for (let i = 0; i < data.length; i++) {
				if (pacedChunk(data[i].chunk)) { entries = data; break; }
			}
		} else if (pacedChunk(data)) {
			entries = [{ chunk: data, encoding }];
		}
		if (entries === null) return writeGeneric.call(this, writev, data, encoding, cb);

		// Each part ends with at most one slice of a paced body; the entries
		// before it ride along, as they would have in one write.
		/** @type {{ chunk: any, encoding: string }[][]} */
		const parts = [];
		/** @type {{ chunk: any, encoding: string }[]} */
		let part = [];
		for (const entry of entries) {
			if (!pacedChunk(entry.chunk)) { part.push(entry); continue; }
			const body = entry.chunk;
			for (let offset = 0; offset < body.byteLength; offset += STATIC_BACKPRESSURE_THRESHOLD) {
				part.push({ chunk: body.subarray(offset, offset + STATIC_BACKPRESSURE_THRESHOLD), encoding: 'buffer' });
				parts.push(part);
				part = [];
			}
		}
		if (part.length > 0) parts.push(part);
		let next = 0;
		let writing = false;
		let waiting = false;
		let settled = false;
		/** @param {Error | null} [error] */
		const writeNext = (error) => {
			if (settled) return;
			if (error) { settled = true; cb(error); return; }
			waiting = false;
			// A socket may complete a write synchronously. Let this loop
			// advance it without growing the stack for every body slice.
			if (writing) return;
			writing = true;
			while (!waiting && !settled) {
				if (next === parts.length) { settled = true; cb(); break; }
				const current = parts[next++];
				waiting = true;
				if (current.length === 1 && Buffer.isBuffer(current[0].chunk)) {
					writeGeneric.call(this, false, current[0].chunk, 'buffer', writeNext);
				} else {
					const batch = /** @type {any} */ (current);
					batch.allBuffers = current.every((entry) => Buffer.isBuffer(entry.chunk));
					writeGeneric.call(this, true, batch, '', writeNext);
				}
			}
			writing = false;
		};
		writeNext();
	};
	socket._writeGeneric = pacedWrite;
}

/**
 * Pace the large cached bodies written to every connection of a TLS server.
 * @param {import('node:https').Server} server
 */
export function paceStaticTlsWrites(server) {
	server.on('secureConnection', paceSocketWrites);
}

const MAX_STATIC_MEMORY_FILE_BYTES = 4 * 1024 * 1024;
const MAX_STATIC_MEMORY_TOTAL_BYTES = 64 * 1024 * 1024;
const DISK_CHUNK = 64 * 1024;

// Count a representation only once even when several clean paths point at it.
export function staticMemoryBytes() {
	let used = 0;
	for (const entry of new Set(staticCache.values())) {
		for (const body of [entry.buffer, entry.brBuffer, entry.gzBuffer, entry.zstBuffer]) {
			if (Buffer.isBuffer(body)) used += body.byteLength;
		}
	}
	return used;
}

/** @param {import('./state.js').StaticBody} body */
function staticDigest(body) {
	const hash = createHash('sha256');
	if (Buffer.isBuffer(body)) return hash.update(body).digest('base64url');
	const scratch = Buffer.allocUnsafe(DISK_CHUNK);
	const fd = fs.openSync(body.filePath, 'r');
	try {
		for (;;) {
			const n = fs.readSync(fd, scratch, 0, scratch.length, null);
			if (n === 0) return hash.digest('base64url');
			hash.update(n === scratch.length ? scratch : scratch.subarray(0, n));
		}
	} finally { fs.closeSync(fd); }
}

/**
 * Load a directory into the static cache.
 * @param {string} dir
 * @param {string} urlPrefix
 * @param {boolean} immutable
 * @param {Record<string, string> | null} [staticHeaders] - app-configured
 *   headers merged into every static (and prerendered) response. See
 *   `mergeStaticHeaders`; reserved transfer/caching headers are never
 *   overridden.
 * @param {{ pattern: string, cacheControl: string }[] | null} [staticCacheControl]
 *   prevalidated path-specific cache policies, resolved once per file.
 * @param {{ maxFileBytes?: number, maxTotalBytes?: number } | null} [memoryLimits]
 */
export function cacheDir(dir, urlPrefix, immutable, staticHeaders = null, staticCacheControl = null, memoryLimits = null) {
	const maxFile = memoryLimits?.maxFileBytes ?? MAX_STATIC_MEMORY_FILE_BYTES;
	const maxTotal = memoryLimits?.maxTotalBytes ?? MAX_STATIC_MEMORY_TOTAL_BYTES;
	let used = staticMemoryBytes();
	function indexBody(filePath, stat) {
		if (maxFile && stat.size <= maxFile && used + stat.size <= maxTotal) {
			const bytes = fs.readFileSync(filePath);
			used += bytes.byteLength;
			return bytes;
		}
		return { filePath, byteLength: stat.size, ino: stat.ino, dev: stat.dev, mtimeMs: stat.mtimeMs };
	}

	// The directory walker starts below base; appPath still includes it.
	const immutablePrefix = `${appPath.slice(base.length)}/immutable/`;
	walk(dir, (relPath, absPath, rootReal, resolvedPath, stat) => {
		if (PRECOMPRESS && (
			((relPath.endsWith('.br') || relPath.endsWith('.gz')) && resolveConfinedFile(absPath.slice(0, -3), rootReal) !== null) ||
			(relPath.endsWith('.zst') && resolveConfinedFile(absPath.slice(0, -4), rootReal) !== null)
		)) return;

		const urlPath = `${urlPrefix}/${relPath}`;
		const contentType = mimeLookup(relPath);
		removeCleanAlias(urlPath);
		if (staticCache.delete(urlPath)) used = staticMemoryBytes();
		const buffer = indexBody(resolvedPath, stat);

		/** @type {[string, string][]} */
		const headers = [
			['x-content-type-options', 'nosniff'],
			['vary', VARY_ON],
			['accept-ranges', 'bytes']
		];
		let etag = '';
		let lastModifiedMs;
		let lastModified;
		if (immutable && relPath.startsWith(immutablePrefix)) {
			headers.push(['cache-control', 'public, max-age=31536000, immutable']);
		} else {
			// Hash the indexed bytes once. Encoders can produce different bytes
			// for equivalent content, so each coding keeps its own weak tag.
			etag = '"' + staticDigest(buffer) + '"';
			const configuredCacheControl = resolveStaticCacheControl(relPath, staticCacheControl);
			// Future and pre-1900 file times cannot supply an HTTP date.
			if (STATIC_LAST_MODIFIED) lastModifiedMs = staticLastModifiedTime(stat.mtimeMs, now());
			if (lastModifiedMs !== undefined) {
				lastModified = new Date(lastModifiedMs).toUTCString(); // determinism-allow: formats a held file time
			}
			headers.push(['cache-control', configuredCacheControl || 'no-cache'], ['etag', etag]);
			if (lastModified !== undefined) headers.push(['last-modified', lastModified]);
		}

		const ext = path.extname(relPath).toLowerCase();
		if (DOWNLOAD_EXTENSIONS.has(ext)) {
			// The rule lives in utils/static-headers.js rather than here, so a unit
			// test can drive THIS and not a copy of it: this module imports the
			// build's manifest placeholder and cannot be imported by one.
			headers.push(['content-disposition', contentDispositionValue(path.basename(relPath))]);
		}

		// Spelled once, here, as the bytes the native tier writes: a value past
		// ASCII - a download's file name, a configured header - goes to node as
		// its UTF-8 bytes. See wireValue.
		//
		// A configured Trailer is left out. Every static answer is framed by its
		// length and carries no trailers, and node's writeHead throws on the
		// header there, out of the request listener.
		const merged = mergeStaticHeaders(headers, staticHeaders)
			.filter(([name]) => name !== 'trailer')
			.map(([name, value]) => /** @type {[string, string]} */ ([name, wireValue(value)]));
		/** @type {import('./state.js').StaticEntry} */
		const entry = {
			buffer,
			hasPercentInName: urlPath.includes('%'),
			contentType,
			etag,
			lastModifiedMs,
			lastModified,
			headers: merged,
			headersFlat: flattenHeaders(merged, contentType, buffer.byteLength),
			revalidationHeadersFlat: flattenRevalidation(merged)
		};

		if (PRECOMPRESS) {
			const brPath = resolveConfinedFile(absPath + '.br', rootReal);
			const gzPath = resolveConfinedFile(absPath + '.gz', rootReal);
			const zstPath = resolveConfinedFile(absPath + '.zst', rootReal);
			if (brPath !== null) {
				const stat = fs.statSync(brPath);
				if (stat.size < buffer.byteLength) entry.brBuffer = indexBody(brPath, stat);
			}
			if (gzPath !== null) {
				const stat = fs.statSync(gzPath);
				if (stat.size < buffer.byteLength) entry.gzBuffer = indexBody(gzPath, stat);
			}
			if (zstPath !== null) {
				const stat = fs.statSync(zstPath);
				if (stat.size < buffer.byteLength) entry.zstBuffer = indexBody(zstPath, stat);
			}
			// Bake each available coding's validator and headers now, beside the
			// buffer they belong to: serving a coded response then costs the same
			// single writeHead identity costs, and a conditional request compares
			// against a string that already exists.
			if (entry.brBuffer) {
				entry.brEtag = representationEtag(etag, 'br');
				entry.brHeaders = variantHeaders(entry.headers, entry.brEtag, 'br');
				entry.brHeadersFlat = flattenHeaders(entry.brHeaders, contentType, entry.brBuffer.byteLength);
				entry.brRevalidationHeadersFlat = flattenRevalidation(entry.brHeaders);
			}
			if (entry.gzBuffer) {
				entry.gzEtag = representationEtag(etag, 'gzip');
				entry.gzHeaders = variantHeaders(entry.headers, entry.gzEtag, 'gzip');
				entry.gzHeadersFlat = flattenHeaders(entry.gzHeaders, contentType, entry.gzBuffer.byteLength);
				entry.gzRevalidationHeadersFlat = flattenRevalidation(entry.gzHeaders);
			}
			if (entry.zstBuffer) {
				entry.zstEtag = representationEtag(etag, 'zstd');
				entry.zstHeaders = variantHeaders(entry.headers, entry.zstEtag, 'zstd');
				entry.zstHeadersFlat = flattenHeaders(entry.zstHeaders, contentType, entry.zstBuffer.byteLength);
				entry.zstRevalidationHeadersFlat = flattenRevalidation(entry.zstHeaders);
			}
		}
		paceLargeBody(entry.buffer);
		paceLargeBody(entry.brBuffer);
		paceLargeBody(entry.gzBuffer);
		paceLargeBody(entry.zstBuffer);

		staticCache.set(urlPath, entry);
		// Also under its composed form, as SvelteKit's Node adapter keys its
		// files: a name written decomposed, as some macOS tools write it, is found
		// for the composed spelling a browser sends. Never over a key a file
		// already holds, and a file's own name replaces such an alias, so a name
		// that normalizes onto another file's never shadows it. Only a composed
		// form that is still not ASCII: a target is ASCII, so such an alias is
		// reached through its encoded spelling alone, and a name that composes
		// to plain ASCII (a Kelvin sign) is not served for a target that is not
		// its name.
		const composed = urlPath.normalize('NFC');
		if (composed !== urlPath && NON_ASCII.test(composed) && !staticCache.has(composed)) staticCache.set(composed, entry);

		// Prerendered pages: register clean pathname aliases for the static fast
		// path and tryPrerendered().
		//
		// SvelteKit writes directory-style output (about/index.html) when
		// trailingSlash is 'always', and file-style (about.html) otherwise.
		// builder.prerendered.paths always lists "/about" (no trailing slash).
		//
		// For directory-style pages we register the trailing-slash form in
		// staticCache (served on the fast path) and track the bare path in
		// prerenderedDirStyle so tryPrerendered() can redirect /about -> /about/.
		// For file-style pages we register the bare path (no trailing slash).
		if (!immutable) {
			if (relPath === 'index.html') {
				if (urlPrefix) {
					// Base root with non-empty base: /base/ is canonical
					cacheCleanPath(urlPrefix, entry, true);
				} else {
					// Site root: / is already canonical
					cacheCleanPath('/', entry, false);
				}
			} else if (relPath.endsWith('/index.html')) {
				// Directory-style: trailing slash is canonical
				const cleanPath = `${urlPrefix}/${relPath.slice(0, -'/index.html'.length)}`;
				cacheCleanPath(cleanPath, entry, true);
			} else if (relPath.endsWith('.html')) {
				// File-style: bare path is canonical
				cacheCleanPath(`${urlPrefix}/${relPath.slice(0, -'.html'.length)}`, entry, false);
			}
		}
	});
}

export const clientDir = path.join(__dirname, 'client');

export const prerenderedDir = path.join(__dirname, 'prerendered');

export const _t_static = monotonicNow();

/**
 * The 304 response for a validated representation. A 304 repeats the header
 * set the 200 would have carried, less the fields that describe the body it
 * does not have (RFC 9110 15.4.5), baked per representation at index time.
 * The validator and Vary name WHICH stored representation was validated -
 * without them a shared cache can attach the 304 to the wrong variant and hand
 * a coded body to a client that asked for identity - Cache-Control names the
 * policy it is stored under, and the app-configured headers ride along, since
 * a client that revalidates on every navigation would otherwise see its
 * transport-security and content-security policy only once. Node writes the
 * Date itself.
 *
 * @param {import('node:http').ServerResponse} res
 * @param {string[]} revalidation - the representation's baked 304 array
 */
function sendNotModified(res, revalidation) {
	res.writeHead(304, revalidation);
	res.end();
	releaseHttpReadIfFull(res);
}

/**
 * Whether an ETag list header names `tag`, by OPAQUE EQUALITY. `*` matches any
 * existing representation. The coded validators are weak, and strict strong
 * comparison would answer 412 to a client echoing the exact validator the
 * server handed it. The weak spelling of a strong tag is accepted too: earlier
 * releases issued it for the same bytes, and a proxy that compresses a response
 * weakens the tag it passes on. The list splits on commas, which no issued
 * validator can contain.
 *
 * @param {string} header
 * @param {string} tag - the issued validator, empty for an immutable entry
 * @returns {boolean}
 */
function etagListHas(header, tag) {
	if (header === '*') return true;
	if (!tag) return false;
	let start = 0;
	while (start < header.length) {
		let comma = header.indexOf(',', start);
		if (comma === -1) comma = header.length;
		const held = header.slice(start, comma).trim();
		if (held === tag || (tag[0] === '"' && held === 'W/' + tag)) return true;
		start = comma + 1;
	}
	return false;
}

/**
 * If-None-Match uses weak comparison: only the quoted opaque tag matters.
 * The common echoed validator avoids list parsing. Walk quoted members on the
 * list path because a different valid opaque tag can itself contain commas.
 * If-Match retains the independent exact-issued-validator policy above.
 * @param {string} header
 * @param {string} tag
 * @returns {boolean}
 */
function weakEtagListHas(header, tag) {
	if (header === '*') return true;
	if (!tag) return false;
	if (header === tag) return true;
	const opaque = tag.startsWith('W/') ? tag.slice(2) : tag;
	if (header === opaque) return true;
	let start = 0;
	while (start < header.length) {
		while (header[start] === ' ' || header[start] === '\t' || header[start] === ',') start++;
		if (header.startsWith('W/', start)) start += 2;
		if (header[start] !== '"') return false;
		const end = header.indexOf('"', start + 1);
		if (end === -1) return false;
		let next = end + 1;
		while (header[next] === ' ' || header[next] === '\t') next++;
		if (next < header.length && header[next] !== ',') return false;
		if (header.slice(start, end + 1) === opaque) return true;
		start = next + 1;
	}
	return false;
}

/**
 * Evaluate the request's preconditions against an existing entry, in the RFC's
 * order (RFC 9110 13.2.2): If-Match first, If-Unmodified-Since only in its
 * absence, then If-None-Match, then If-Modified-Since only when no entity
 * validator was sent - so a failed If-Match is never converted into a 304 by
 * a validator later in the chain.
 *
 * If-Match compares against ANY validator the lane issued for this asset
 * (identity, br, gzip, zstd): the client may hold whichever representation an
 * earlier negotiation gave it, and which one this request would select is a
 * property of today's Accept-Encoding, not of what the client holds.
 * If-None-Match weakly compares the SELECTED representation's validator: a
 * 304 says "what you hold is current", and that is only true of the bytes
 * this request would otherwise receive.
 *
 * The date validators use the entry's stored whole-second time, so `<=` and
 * `>` are exact against the HTTP-date the client echoes; an unparseable date
 * is an ignored header, never a refusal.
 *
 * Immutable entries carry no ETag or Last-Modified. A wildcard still tests
 * their existence; specific entity tags cannot match an absent validator.
 * Pure and exported for the case table.
 *
 * @param {import('./state.js').StaticEntry} entry
 * @param {string} repEtag - the selected representation's validator
 * @param {string} ifMatch
 * @param {string} ifUnmodifiedSince
 * @param {string} ifNoneMatch
 * @param {string} ifModifiedSince
 * @returns {0 | 304 | 412} 0 = serve
 */
/**
 * Compare two validators with RFC 9110's STRONG comparison function: equal,
 * and neither one weak.
 *
 * `If-Range` is the one precondition that requires it. The client is asking to
 * splice bytes onto a prefix it already holds, so the question is not 'is this
 * the same resource' but 'is this the same OCTETS' - and a weak validator
 * answers only the first. Two representations that differ can legitimately
 * share one, which is what makes weak tags right for cache revalidation and
 * unusable here: splicing across a weak match produces a corrupt body under a
 * 206 that says it is fine.
 *
 * The identity validator is strong and resumes. A coded one is weak, and an
 * `If-Range` carrying it falls through to the full representation, as a
 * malformed or multi-range header does.
 * A plain `Range` with no `If-Range` is unaffected: it makes no consistency
 * claim to break, and it is what a resuming download manager actually sends.
 *
 * @param {string} a
 * @param {string} b
 * @returns {boolean}
 */
function strongMatch(a, b) {
	if (!a || !b) return false;
	if (a.startsWith('W/') || b.startsWith('W/')) return false;
	return a === b;
}

export function staticPreconditions(entry, repEtag, ifMatch, ifUnmodifiedSince, ifNoneMatch, ifModifiedSince) {
	if (ifMatch !== '') {
		const held = etagListHas(ifMatch, entry.etag) ||
			(entry.brEtag !== undefined && etagListHas(ifMatch, entry.brEtag)) ||
			(entry.gzEtag !== undefined && etagListHas(ifMatch, entry.gzEtag)) ||
			(entry.zstEtag !== undefined && etagListHas(ifMatch, entry.zstEtag));
		if (!held) return 412;
	} else if (ifUnmodifiedSince !== '' && entry.lastModifiedMs !== undefined) {
		const t = ifUnmodifiedSince === entry.lastModified ? entry.lastModifiedMs : parseHttpDate(ifUnmodifiedSince);
		if (!Number.isNaN(t) && entry.lastModifiedMs > t) return 412;
	}
	if (ifNoneMatch !== '') {
		if (weakEtagListHas(ifNoneMatch, repEtag)) return 304;
	} else if (ifModifiedSince !== '' && entry.lastModifiedMs !== undefined) {
		const t = ifModifiedSince === entry.lastModified ? entry.lastModifiedMs : parseHttpDate(ifModifiedSince);
		if (!Number.isNaN(t) && entry.lastModifiedMs <= t) return 304;
	}
	return 0;
}

/** The disk bodies already reported as changed. @type {WeakSet<object>} */
const reportedChanges = new WeakSet();

/** @param {import('./state.js').DiskBody} body - an indexed file, never a part of the request */
function reportChangedFile(body) {
	if (reportedChanges.has(body)) return;
	reportedChanges.add(body);
	emitOperationalEvent({
		source: 'svelte-adapter-ws',
		component: 'runtime.static',
		event: 'runtime.static.file-changed',
		severity: 'error',
		dataClass: 'operational',
		message: 'A static file changed on disk since the start; restart the server to serve it.',
		attributes: { file: path.relative(__dirname, body.filePath) }
	});
}

// Hand the first slice to Node in the request turn so a later pipelined
// request cannot overtake the response. The ReadStream owns the descriptor
// from then on and follows the socket's backpressure.
/** @param {import('./state.js').DiskBody} body */
function streamDiskStatic(res, status, headers, body, start, end) {
	let fd;
	try {
		fd = fs.openSync(body.filePath, 'r');
		const stat = fs.fstatSync(fd);
		// Never send a replacement file under the old representation's headers.
		if (!stat.isFile() || stat.dev !== body.dev || stat.ino !== body.ino ||
			stat.size !== body.byteLength || stat.mtimeMs !== body.mtimeMs) {
			reportChangedFile(body);
			throw new Error('Static file changed since indexing');
		}
		const size = end - start + 1;
		const first = Buffer.allocUnsafe(Math.min(size, DISK_CHUNK));
		const n = fs.readSync(fd, first, 0, first.length, start);
		if (n !== first.length) throw new Error('Short static file read');
		res.writeHead(status, headers);
		if (n === size) {
			res.end(first);
		} else {
			markOutputPending(res);
			const tail = fs.createReadStream(body.filePath, { fd, start: start + n, end, highWaterMark: 256 * 1024 });
			fd = undefined;
			res.once('close', () => tail.destroy());
			tail.on('error', () => res.destroy());
			tail.once('end', () => {
				if (tail.bytesRead === size - n) res.end();
				else res.destroy();
			});
			const send = () => tail.pipe(res, { end: false });
			if (res.write(first)) send();
			else res.once('drain', send);
		}
	} catch {
		if (res.headersSent) res.destroy();
		else res.writeHead(500, { 'content-length': '0' }).end();
	} finally {
		if (fd !== undefined) fs.closeSync(fd);
	}
	releaseHttpReadIfFull(res);
}

/**
 * @param {import('node:http').ServerResponse} res
 * @param {import('./state.js').StaticEntry} entry
 * @param {string} acceptEncoding
 * @param {string} ifNoneMatch
 * @param {boolean} headOnly
 * @param {string} [rangeHeader]
 * @param {string} [ifRangeHeader]
 * @param {string} [ifMatch]
 * @param {string} [ifUnmodifiedSince]
 * @param {string} [ifModifiedSince]
 */
export function serveStatic(res, entry, acceptEncoding, ifNoneMatch, headOnly = false, rangeHeader = '', ifRangeHeader = '', ifMatch = '', ifUnmodifiedSince = '', ifModifiedSince = '') {
	// Negotiation runs FIRST and everything downstream is expressed in the
	// chosen representation's own terms. A content-coding is a distinct
	// representation with its own octet sequence, so the validator compared, the
	// offsets a range names, the total length quoted in Content-Range and the
	// bytes written all have to come from the same one. Measuring a range
	// against the identity file while a coded body was negotiated - which is
	// what a resuming download manager asks for, usually without If-Range -
	// hands back a slice of a representation the client never held: no status
	// code reports it and nothing on the wire catches it, the saved file is just
	// wrong. The choice honours the header's weights (negotiateEncoding), so a
	// coding the client refused with `q=0` is never the one selected.
	let headers = entry.headers;
	let headersFlat = entry.headersFlat;
	let revalidation = entry.revalidationHeadersFlat;
	let body = entry.buffer;
	let repEtag = entry.etag;
	const encoding = negotiateEncoding(acceptEncoding, entry.brBuffer !== undefined, entry.gzBuffer !== undefined, entry.zstBuffer !== undefined);
	if (encoding === 'br') {
		headers = /** @type {[string, string][]} */ (entry.brHeaders);
		headersFlat = /** @type {(string | number)[]} */ (entry.brHeadersFlat);
		revalidation = /** @type {string[]} */ (entry.brRevalidationHeadersFlat);
		body = /** @type {import('./state.js').StaticBody} */ (entry.brBuffer);
		repEtag = /** @type {string} */ (entry.brEtag);
	} else if (encoding === 'gzip') {
		headers = /** @type {[string, string][]} */ (entry.gzHeaders);
		headersFlat = /** @type {(string | number)[]} */ (entry.gzHeadersFlat);
		revalidation = /** @type {string[]} */ (entry.gzRevalidationHeadersFlat);
		body = /** @type {import('./state.js').StaticBody} */ (entry.gzBuffer);
		repEtag = /** @type {string} */ (entry.gzEtag);
	} else if (encoding === 'zstd') {
		headers = /** @type {[string, string][]} */ (entry.zstHeaders);
		headersFlat = /** @type {(string | number)[]} */ (entry.zstHeadersFlat);
		revalidation = /** @type {string[]} */ (entry.zstRevalidationHeadersFlat);
		body = /** @type {import('./state.js').StaticBody} */ (entry.zstBuffer);
		repEtag = /** @type {string} */ (entry.zstEtag);
	}

	// Preconditions are evaluated before Range (RFC 9110 13.2.1), in the
	// RFC's own order and against the validator of the representation this
	// request would actually receive - matching the identity ETag for a
	// client that negotiated brotli would answer 304 for bytes that client
	// never held. Immutable entries also evaluate entity conditions: a wildcard
	// tests their existence even though they carry no validator.
	if (ifNoneMatch !== '' || ifMatch !== '' || ifUnmodifiedSince !== '' || ifModifiedSince !== '') {
		const verdict = staticPreconditions(entry, repEtag, ifMatch, ifUnmodifiedSince, ifNoneMatch, ifModifiedSince);
		if (verdict === 412) {
			// The precondition the caller staked the request on does not hold.
			// Minimal on purpose: a 412 updates no stored response. The zero
			// length is written because node builds the header block at
			// writeHead, and without it answers an empty GET chunked and a HEAD
			// with no length at all; uWS writes the length for a bare end(), as
			// every fixed answer here does.
			res.writeHead(412, { 'content-length': '0' });
			res.end();
			releaseHttpReadIfFull(res);
			return;
		}
		if (verdict === 304) {
			sendNotModified(res, revalidation);
			return;
		}
	}

	// An immutable asset (_app/immutable/*) has no validator and needs none: its
	// URL names its content, so every range of it belongs to the same file. Media
	// imported through Vite lives there, and a player can only seek when its
	// ranges are honoured. An If-Range has nothing to compare with there and gets
	// the whole file, as does a range the file cannot satisfy. Multi-range (bytes=0-499,600-700) is not supported - RFC 9110
	// lets a server ignore multiple ranges and respond with the full content. A
	// Range header that cannot be honoured (malformed, multi-range, stale
	// If-Range) falls through to a normal negotiated 200 rather than costing the
	// client its compression.
	/** @type {{ start: number, end: number } | null | false} */
	let range = false;
	if (rangeHeader && (!ifRangeHeader || strongMatch(ifRangeHeader, repEtag)) && !rangeHeader.includes(',')) {
		range = parseRange(rangeHeader, body.byteLength);
		if (range === null && !repEtag) range = false;
	}

	if (range === null) {
		// Syntactically valid but unsatisfiable against the representation this
		// request selected - a start past its end, or a zero-length suffix
		// (`bytes=-0`) - so that representation's length is the one to quote.
		res.writeHead(416, { 'content-range': `bytes */${body.byteLength}`, 'content-length': '0' });
		res.end();
		releaseHttpReadIfFull(res);
		return;
	}

	if (range !== false) {
		// Valid range - partial content cut from the selected representation, in
		// that representation's coordinates. `headers` already carries its
		// validator and, for a coded one, its content-encoding, so the client can
		// see which octet sequence these offsets belong to.
		const { start, end } = range;
		/** @type {(string | number)[]} */
		const flat = [
			'content-type', entry.contentType,
			'content-range', `bytes ${start}-${end}/${body.byteLength}`
		];
		for (let i = 0; i < headers.length; i++) {
			flat.push(headers[i][0], headers[i][1]);
		}
		// Last, as in flattenHeaders.
		flat.push('content-length', end - start + 1);
		if (!headOnly && !Buffer.isBuffer(body)) return streamDiskStatic(res, 206, flat, body, start, end);
		res.writeHead(206, flat);
		// node drops the body of a HEAD reply on its own; not handing it the
		// slice keeps the HEAD answer from depending on that.
		if (headOnly) res.end();
		else res.end(body.subarray(start, end + 1));
		releaseHttpReadIfFull(res);
		return;
	}

	// Pre-computed flat header array for the representation being served - one
	// writeHead, no per-request allocation, and the validator written here is
	// that representation's own. Node adds the Date header itself (cached
	// per-second internally).
	if (!headOnly && !Buffer.isBuffer(body)) return streamDiskStatic(res, 200, headersFlat, body, 0, body.byteLength - 1);
	res.writeHead(200, headersFlat);
	if (headOnly) {
		res.end();
	} else {
		res.end(body);
	}
	releaseHttpReadIfFull(res);
}

// Bounded cache for decoded URI pathnames. Avoids repeated decodeURIComponent
// calls for the same encoded path. Evicts the oldest insertion (FIFO); a cache hit does not refresh it.
export const DECODE_CACHE_MAX = 256;

/**
 * Decode a URI-encoded pathname, returning a cached result when available.
 * Returns null if the pathname is malformed (invalid percent-encoding).
 * @param {string} pathname
 * @returns {string | null}
 */
function decodePath(pathname) {
	if (!pathname.includes('%')) return pathname;
	let result = decodeCache.get(pathname);
	if (result !== undefined) return result;
	try {
		result = decodeURIComponent(pathname.replace(/%(2f)/gi, '%25$1'));
	} catch {
		result = null;
	}
	if (decodeCache.size >= DECODE_CACHE_MAX) {
		decodeCache.delete(decodeCache.keys().next().value);
	}
	decodeCache.set(pathname, result);
	return result;
}

/** Whether tryPrerendered answers this path, for a trace that names who did. @param {string} pathname */
export function answersPrerendered(pathname) {
	const decoded = decodePath(pathname);
	const target = decoded ?? pathname;
	const alt = target.endsWith('/') ? target.slice(0, -1) : target + '/';
	return (prerendered.has(target) && (prerenderedDirStyle.has(target) || staticCache.has(target))) ||
		prerendered.has(alt) || (decoded === null && !staticCache.has(pathname));
}

/**
 * @param {import('node:http').ServerResponse} res
 * @param {string} pathname
 * @param {string} search
 * @param {string} acceptEncoding
 * @param {string} ifNoneMatch
 * @param {boolean} headOnly
 * @param {string} [rangeHeader]
 * @param {string} [ifRangeHeader]
 * @param {string} [ifMatch]
 * @param {string} [ifUnmodifiedSince]
 * @param {string} [ifModifiedSince]
 * @returns {boolean}
 */
export function tryPrerendered(res, pathname, search, acceptEncoding, ifNoneMatch, headOnly = false, rangeHeader = '', ifRangeHeader = '', ifMatch = '', ifUnmodifiedSince = '', ifModifiedSince = '') {
	const decoded = decodePath(pathname);
	const target = decoded ?? pathname;

	if (prerendered.has(target)) {
		// Directory-style page: bare path is not canonical, redirect to trailing slash
		if (prerenderedDirStyle.has(target)) {
			res.writeHead(308, { location: locationTarget(target + '/', search), 'content-length': '0' });
			res.end();
			releaseHttpReadIfFull(res);
			return true;
		}
		const entry = staticCache.get(target);
		if (entry) {
			serveStatic(res, entry, acceptEncoding, ifNoneMatch, headOnly, rangeHeader, ifRangeHeader, ifMatch, ifUnmodifiedSince, ifModifiedSince);
			return true;
		}
	}

	// Check the alternate trailing-slash form
	const alt = target.endsWith('/') ? target.slice(0, -1) : target + '/';
	if (prerendered.has(alt)) {
		// Request has trailing slash, prerendered path doesn't - if the prerendered
		// path is directory-style, the trailing-slash form is canonical: serve it
		if (prerenderedDirStyle.has(alt) && target.endsWith('/')) {
			const entry = staticCache.get(target);
			if (entry) {
				serveStatic(res, entry, acceptEncoding, ifNoneMatch, headOnly, rangeHeader, ifRangeHeader, ifMatch, ifUnmodifiedSince, ifModifiedSince);
				return true;
			}
		}
		// Otherwise redirect to the prerendered path (the canonical form),
		// percent-encoded: the lookup matched on the target spelling, and node
		// writes a header value as Latin-1 and refuses a character past it.
		res.writeHead(308, { location: locationTarget(alt, search), 'content-length': '0' });
		res.end();
		releaseHttpReadIfFull(res);
		return true;
	}

	if (decoded === null && !staticCache.has(pathname)) {
		send400(res);
		return true;
	}

	return false;
}

/**
 * The static file a percent-encoded target names, for a file whose name a
 * browser encodes - a space, a non-ASCII letter. The fast path matches the
 * target as sent against the file's own name, which the encoded spelling
 * never is, and the raw bytes of a non-ASCII name are refused as a target.
 *
 * A quoted slash stays within its segment.
 *
 * @param {string} pathname  a target carrying a `%`
 * @returns {import('./state.js').StaticEntry | undefined}
 */
export function encodedStaticEntry(pathname) {
	const name = decodePath(pathname);
	return name === null || name === pathname ? undefined : staticCache.get(name);
}
