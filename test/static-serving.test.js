import { createHash } from 'node:crypto';
import { gzipSync, brotliCompressSync } from 'node:zlib';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const IDENTITY = '<svg>' + 'identity-payload-'.repeat(64) + '</svg>';
const BR = brotliCompressSync(Buffer.from(IDENTITY));
const GZ = gzipSync(Buffer.from(IDENTITY));

/** @type {ReturnType<typeof buildRuntime>} */
let payload;
/** @type {Awaited<ReturnType<typeof bootRuntime>>} */
let rt;

beforeAll(async () => {
	payload = buildRuntime({
		replace: { STATIC_LAST_MODIFIED: 'true' },
		files: {
			'client/_app/immutable/chunk-abc.js': 'export const immutable = true;',
			'client/logo.svg': IDENTITY,
			'client/logo.svg.br': BR,
			'client/logo.svg.gz': GZ,
			'client/download.zip': 'PK-fake-zip-bytes',
			'client/my file.txt': 'space-named payload',
			'client/über.txt': 'umlaut payload',
			'client/.env': 'SECRET=1',
			'client/.well-known/security.txt': 'Contact: mailto:security@example.com',
			'client/hello.txt': 'hello from read()',
			'prerendered/about.html': '<html>about page</html>',
			'prerendered/docs/index.html': '<html>docs index</html>',
			'prerendered/café.html': '<html>café page</html>',
			'prerendered/über/index.html': '<html>über index</html>',
			'prerendered/łódź.html': '<html>łódź page</html>',
			'prerendered/żółw/index.html': '<html>żółw index</html>'
		},
		manifestSource: [
			"import { Server } from './index.js';",
			"export const server = new Server({ appPath: '_app' });",
			"export const appPath = '_app';",
			"export const prerendered = new Set(['/about', '/docs', '/café', '/über', '/łódź', '/żółw']);",
			"export const base = ''; export const routePatterns = [];"
		].join('\n')
	});
	rt = await bootRuntime(payload);
});

afterAll(async () => {
	await rt.close();
	payload.cleanup();
});

/** @param {string} path @param {Record<string, string>} [headers] */
function get(path, headers = {}) {
	return fetch(rt.origin + path, { headers, redirect: 'manual' });
}

describe('static serving', () => {
	it('serves a mutable asset with validator, vary and hardening headers', async () => {
		const res = await get('/logo.svg', { 'accept-encoding': 'identity' });
		expect(res.status).toBe(200);
		expect(await res.text()).toBe(IDENTITY);
		expect(res.headers.get('content-type')).toBe('image/svg+xml');
		expect(res.headers.get('x-content-type-options')).toBe('nosniff');
		expect(res.headers.get('vary')).toBe('Accept-Encoding');
		expect(res.headers.get('accept-ranges')).toBe('bytes');
		expect(res.headers.get('cache-control')).toBe('no-cache');
		expect(res.headers.get('etag')).toBe('W/"' + createHash('sha256').update(IDENTITY).digest('base64url') + '"');
		expect(res.headers.get('content-length')).toBe(String(Buffer.byteLength(IDENTITY)));
	});

	it('serves the immutable tree with a year-long cache policy and no validator', async () => {
		const res = await get('/_app/immutable/chunk-abc.js', { 'accept-encoding': 'identity' });
		expect(res.status).toBe(200);
		expect(res.headers.get('cache-control')).toBe('public, max-age=31536000, immutable');
		expect(res.headers.get('etag')).toBeNull();
	});

	it('negotiates brotli with a per-representation validator', async () => {
		const res = await get('/logo.svg', { 'accept-encoding': 'br, gzip' });
		expect(res.status).toBe(200);
		expect(res.headers.get('content-encoding')).toBe('br');
		const etag = res.headers.get('etag');
		expect(etag?.endsWith('-br"')).toBe(true);
		// fetch() transparently decompresses; equality with the identity bytes
		// proves the brotli representation decoded back to the original.
		expect(await res.text()).toBe(IDENTITY);
		expect(res.headers.get('content-length')).toBe(String(BR.byteLength));
	});

	it('falls back to gzip when brotli is not accepted', async () => {
		const res = await get('/logo.svg', { 'accept-encoding': 'gzip' });
		expect(res.headers.get('content-encoding')).toBe('gzip');
		expect(res.headers.get('etag')?.endsWith('-gzip"')).toBe(true);
		expect(await res.text()).toBe(IDENTITY);
		expect(res.headers.get('content-length')).toBe(String(GZ.byteLength));
	});

	it('answers 304 against the representation validator, not the identity one', async () => {
		const first = await get('/logo.svg', { 'accept-encoding': 'br' });
		const brEtag = /** @type {string} */ (first.headers.get('etag'));
		await first.arrayBuffer();

		const revalidated = await get('/logo.svg', { 'accept-encoding': 'br', 'if-none-match': brEtag });
		expect(revalidated.status).toBe(304);
		expect(revalidated.headers.get('etag')).toBe(brEtag);
		expect(revalidated.headers.get('vary')).toBe('Accept-Encoding');
		expect(revalidated.headers.get('cache-control')).toBe('no-cache');

		// The identity client presenting the brotli validator must NOT get a 304
		const cross = await get('/logo.svg', { 'accept-encoding': 'identity', 'if-none-match': brEtag });
		expect(cross.status).toBe(200);
		expect(cross.headers.get('content-encoding')).toBeNull();
		expect(cross.headers.get('etag')?.endsWith('-br"')).toBe(false);
		expect(await cross.text()).toBe(IDENTITY);
	});

	it('answers 304 for the gzip representation with its own validator', async () => {
		const first = await get('/logo.svg', { 'accept-encoding': 'gzip' });
		const gzEtag = /** @type {string} */ (first.headers.get('etag'));
		await first.arrayBuffer();
		expect(gzEtag.endsWith('-gzip"')).toBe(true);

		const revalidated = await get('/logo.svg', { 'accept-encoding': 'gzip', 'if-none-match': gzEtag });
		expect(revalidated.status).toBe(304);
		expect(revalidated.headers.get('etag')).toBe(gzEtag);
		expect(revalidated.headers.get('vary')).toBe('Accept-Encoding');
		expect(revalidated.headers.get('content-encoding')).toBeNull();
	});

	it('serves single byte ranges in the negotiated representation coordinates', async () => {
		const res = await get('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=0-4' });
		expect(res.status).toBe(206);
		expect(await res.text()).toBe(IDENTITY.slice(0, 5));
		expect(res.headers.get('content-range')).toBe(`bytes 0-4/${Buffer.byteLength(IDENTITY)}`);
	});

	it('serves suffix and open-ended ranges', async () => {
		const size = Buffer.byteLength(IDENTITY);
		const suffix = await get('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=-6' });
		expect(suffix.status).toBe(206);
		expect(await suffix.text()).toBe(IDENTITY.slice(-6));
		const open = await get('/logo.svg', { 'accept-encoding': 'identity', range: `bytes=${size - 3}-` });
		expect(open.status).toBe(206);
		expect(await open.text()).toBe(IDENTITY.slice(-3));
	});

	it('ignores malformed and multi-ranges (full 200), refuses unsatisfiable (416)', async () => {
		for (const range of ['bytes=1oops-4', 'bytes=0-4,10-14', 'chars=0-4', 'bytes=4-2']) {
			const res = await get('/logo.svg', { 'accept-encoding': 'identity', range });
			expect(res.status, range).toBe(200);
			expect(res.headers.get('content-range'), range).toBeNull();
			expect(await res.text(), range).toBe(IDENTITY);
		}
		const res = await get('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=999999-' });
		expect(res.status).toBe(416);
		expect(res.headers.get('content-range')).toBe(`bytes */${Buffer.byteLength(IDENTITY)}`);
	});

	it('falls back to a full 200 when If-Range names a stale validator', async () => {
		const res = await get('/logo.svg', {
			'accept-encoding': 'identity',
			range: 'bytes=0-4',
			'if-range': 'W/"stale"'
		});
		expect(res.status).toBe(200);
		expect(res.headers.get('content-range')).toBeNull();
		expect(await res.text()).toBe(IDENTITY);
	});

	it('never serves ranges from immutable (validator-less) assets', async () => {
		const res = await get('/_app/immutable/chunk-abc.js', { 'accept-encoding': 'identity', range: 'bytes=0-4' });
		expect(res.status).toBe(200);
		expect(res.headers.get('content-range')).toBeNull();
		expect(res.headers.get('cache-control')).toBe('public, max-age=31536000, immutable');
		expect(res.headers.get('accept-ranges')).toBe('bytes');
		expect(await res.text()).toBe('export const immutable = true;');
	});

	it('answers HEAD with headers and no body', async () => {
		const res = await fetch(rt.origin + '/logo.svg', {
			method: 'HEAD',
			headers: { 'accept-encoding': 'identity' }
		});
		expect(res.status).toBe(200);
		expect(res.headers.get('content-length')).toBe(String(Buffer.byteLength(IDENTITY)));
		expect((await res.arrayBuffer()).byteLength).toBe(0);
	});

	it('marks non-renderable downloads as attachments', async () => {
		const res = await get('/download.zip', { 'accept-encoding': 'identity' });
		expect(res.headers.get('content-disposition')).toBe('attachment; filename="download.zip"');
		await res.arrayBuffer();
	});

	it('refuses dotfiles but serves a top-level .well-known', async () => {
		// The dotfile never entered the index, so the request falls through to
		// SSR - proving static serving does not expose it.
		const dot = await get('/.env');
		expect(await dot.text()).toBe('SSR:/.env');

		const wellKnown = await get('/.well-known/security.txt', { 'accept-encoding': 'identity' });
		expect(wellKnown.status).toBe(200);
		expect(await wellKnown.text()).toContain('security@example.com');
	});
});

describe('prerendered pages', () => {
	it('serves a file-style page on its bare path and redirects the slash form', async () => {
		const page = await get('/about');
		expect(page.status).toBe(200);
		expect(await page.text()).toBe('<html>about page</html>');

		const redirected = await get('/about/?q=1');
		expect(redirected.status).toBe(308);
		expect(redirected.headers.get('location')).toBe('/about?q=1');
	});

	it('serves a directory-style page on its slash path and redirects the bare form', async () => {
		const page = await get('/docs/');
		expect(page.status).toBe(200);
		expect(await page.text()).toBe('<html>docs index</html>');

		const redirected = await get('/docs?a=b');
		expect(redirected.status).toBe(308);
		expect(redirected.headers.get('location')).toBe('/docs/?a=b');
	});

	it('serves an encoded spelling of a prerendered path through the decoded lookup', async () => {
		// Misses the raw-key fast path, decodes to /about, found in the
		// prerendered set - the lane tryPrerendered exists for.
		const res = await get('/ab%6Fut');
		expect(res.status).toBe(200);
		expect(await res.text()).toBe('<html>about page</html>');
	});

	it('serves an encoded directory-style slash path and redirects its encoded bare form', async () => {
		const page = await get('/d%6Fcs/');
		expect(page.status).toBe(200);
		expect(await page.text()).toBe('<html>docs index</html>');

		const redirected = await get('/ab%6Fut/');
		expect(redirected.status).toBe(308);
		expect(redirected.headers.get('location')).toBe('/about');
	});

	// The lookup matches the DECODED path, so the canonical spelling it
	// redirects to is decoded too; the Location carries it percent-encoded,
	// the bytes a browser sends for that route, never the raw characters.
	it('percent-encodes the Location of a redirect to a non-ASCII page', async () => {
		const fileStyle = await get('/caf%C3%A9/?x=%C3%A9');
		expect(fileStyle.status).toBe(308);
		expect(fileStyle.headers.get('location')).toBe('/caf%C3%A9?x=%C3%A9');

		const dirStyle = await get('/%C3%BCber?y=1');
		expect(dirStyle.status).toBe(308);
		expect(dirStyle.headers.get('location')).toBe('/%C3%BCber/?y=1');

		// Past Latin-1 the decoded name cannot be written into a header at all:
		// node refuses it with ERR_INVALID_CHAR, thrown out of the request
		// listener.
		const pastLatin1 = await get('/%C5%82%C3%B3d%C5%BA/');
		expect(pastLatin1.status).toBe(308);
		expect(pastLatin1.headers.get('location')).toBe('/%C5%82%C3%B3d%C5%BA');

		const pastLatin1Dir = await get('/%C5%BC%C3%B3%C5%82w?q=%C5%82');
		expect(pastLatin1Dir.status).toBe(308);
		expect(pastLatin1Dir.headers.get('location')).toBe('/%C5%BC%C3%B3%C5%82w/?q=%C5%82');

		const landed = await get('/%C3%BCber/');
		expect(landed.status).toBe(200);
		expect(await landed.text()).toBe('<html>über index</html>');
	});

	it('refuses malformed percent-encoding with 400', async () => {
		const res = await get('/%zz');
		expect(res.status).toBe(400);
	});

	it('serves a static entry under an encoded spelling of its name', async () => {
		// The raw fast path misses, the decoded second chance hits - the same
		// decode-before-lookup the lead adapter's static layer performs.
		const res = await get('/logo%2Esvg', { 'accept-encoding': 'identity' });
		expect(res.status).toBe(200);
		expect(await res.text()).toBe(IDENTITY);
		expect(res.headers.get('content-type')).toBe('image/svg+xml');
	});

	it('serves files whose names have no unencoded URL spelling', async () => {
		// A space and a non-ASCII name can ONLY be requested percent-encoded;
		// without the decoded lookup these files are unreachable despite being
		// in the build output.
		const spaced = await get('/my%20file.txt');
		expect(spaced.status).toBe(200);
		expect(await spaced.text()).toBe('space-named payload');

		const umlaut = await get('/%C3%BCber.txt');
		expect(umlaut.status).toBe(200);
		expect(await umlaut.text()).toBe('umlaut payload');
	});

	it('gives an encoded traversal no decoded second chance', async () => {
		// '/..%2Flogo.svg' decodes to '/../logo.svg': dot segments never enter
		// the index, so the decoded lookup misses too and the request falls
		// through to SvelteKit instead of any file read.
		const res = await get('/..%2Flogo.svg');
		expect(await res.text()).not.toBe(IDENTITY);
	});
});

describe('If-Modified-Since', () => {
	it('emits Last-Modified beside the ETag and honors the date validator', async () => {
		const first = await get('/logo.svg', { 'accept-encoding': 'identity' });
		const lastModified = first.headers.get('last-modified');
		expect(lastModified).toMatch(/GMT$/);
		await first.arrayBuffer();

		const revalidated = await get('/logo.svg', {
			'accept-encoding': 'identity',
			'if-modified-since': /** @type {string} */ (lastModified)
		});
		expect(revalidated.status).toBe(304);
		expect(revalidated.headers.get('last-modified')).toBe(lastModified);
		expect(revalidated.headers.get('vary')).toBe('Accept-Encoding');
	});

	it('answers 200 for a date before the file changed and for unparseable dates', async () => {
		const stale = await get('/logo.svg', {
			'accept-encoding': 'identity',
			'if-modified-since': 'Thu, 01 Jan 1970 00:00:00 GMT'
		});
		expect(stale.status).toBe(200);
		await stale.arrayBuffer();

		const garbled = await get('/logo.svg', {
			'accept-encoding': 'identity',
			'if-modified-since': 'not-a-date'
		});
		expect(garbled.status).toBe(200);
		await garbled.arrayBuffer();
	});

	it('ignores If-Modified-Since when If-None-Match is present (RFC 9110 13.1.3)', async () => {
		const first = await get('/logo.svg', { 'accept-encoding': 'identity' });
		const lastModified = /** @type {string} */ (first.headers.get('last-modified'));
		await first.arrayBuffer();

		// A stale entity tag with a matching date: the entity tag decides, 200.
		const res = await get('/logo.svg', {
			'accept-encoding': 'identity',
			'if-none-match': 'W/"different"',
			'if-modified-since': lastModified
		});
		expect(res.status).toBe(200);
		await res.arrayBuffer();
	});

	it('gives the immutable tree no date validator, matching its missing ETag', async () => {
		const res = await get('/_app/immutable/chunk-abc.js', { 'accept-encoding': 'identity' });
		expect(res.headers.get('last-modified')).toBeNull();
		await res.arrayBuffer();
	});
});

// A 304 repeats the 200's header set less the fields that describe the body
// (RFC 9110 15.4.5): a configured header reaches a client that only ever
// revalidates, and a download's disposition does not ride a bodiless answer.
describe('304 revalidation headers', () => {
	/** @type {ReturnType<typeof buildRuntime>} */
	let configured;
	/** @type {Awaited<ReturnType<typeof bootRuntime>>} */
	let configuredRt;

	beforeAll(async () => {
		configured = buildRuntime({
			files: {
				'prerendered/about.html': '<html>about page</html>',
				'client/logo.svg': IDENTITY,
				'client/logo.svg.br': BR,
				'client/download.zip': 'PK-fake-zip-bytes'
			},
			replace: {
				STATIC_HEADERS: JSON.stringify({
					'x-frame-options': 'DENY',
					'strict-transport-security': 'max-age=63072000'
				})
			}
		});
		configuredRt = await bootRuntime(configured);
	});

	afterAll(async () => {
		await configuredRt.close();
		configured.cleanup();
	});

	/** @param {string} path @param {Record<string, string>} headers */
	const fetchConfigured = (path, headers) => fetch(configuredRt.origin + path, { headers });

	it.each(['GET', 'HEAD'])('uses content tags on prerendered pages with and without file dates for %s', async (method) => {
		const headers = { 'accept-encoding': 'identity' };
		const page = await fetch(configuredRt.origin + '/about', { method, headers });
		const tag = page.headers.get('etag');
		expect(page.status).toBe(200);
		expect(tag).toBeTruthy();
		expect(page.headers.has('last-modified')).toBe(false);
		expect(await page.text()).toBe(method === 'GET' ? '<html>about page</html>' : '');

		const dated = await fetch(rt.origin + '/about', { method, headers });
		expect(dated.status).toBe(200);
		expect(dated.headers.get('etag')).toBe(tag);
		const date = dated.headers.get('last-modified');
		expect(date).toMatch(/GMT$/);
		await dated.arrayBuffer();

		for (const [origin, expected] of [[configuredRt.origin, 200], [rt.origin, 304]]) {
			const conditional = await fetch(origin + '/about', {
				method, headers: { ...headers, 'if-modified-since': /** @type {string} */ (date) }
			});
			expect(conditional.status).toBe(expected);
			await conditional.arrayBuffer();
			const cached = await fetch(origin + '/about', {
				method, headers: { ...headers, 'if-none-match': /** @type {string} */ (tag) }
			});
			expect(cached.status).toBe(304);
			expect(cached.headers.get('etag')).toBe(tag);
			expect(cached.headers.get('last-modified')).toBe(expected === 304 ? date : null);
		}
	});

	it('repeats the configured headers and the validator set on a coded 304', async () => {
		const first = await fetchConfigured('/logo.svg', { 'accept-encoding': 'br' });
		const etag = /** @type {string} */ (first.headers.get('etag'));
		await first.arrayBuffer();
		expect(first.headers.get('x-frame-options')).toBe('DENY');

		const res = await fetchConfigured('/logo.svg', { 'accept-encoding': 'br', 'if-none-match': etag });
		expect(res.status).toBe(304);
		expect(res.headers.get('x-frame-options')).toBe('DENY');
		expect(res.headers.get('strict-transport-security')).toBe('max-age=63072000');
		expect(res.headers.get('x-content-type-options')).toBe('nosniff');
		expect(res.headers.get('etag')).toBe(etag);
		expect(res.headers.get('vary')).toBe('Accept-Encoding');
		expect(res.headers.get('cache-control')).toBe('no-cache');
		expect(res.headers.get('last-modified')).toBe(first.headers.get('last-modified'));
		expect(res.headers.get('date')).toBeTruthy();
		expect(res.headers.get('content-encoding')).toBeNull();
		expect(res.headers.get('content-type')).toBeNull();
	});

	it('leaves the download disposition off the 304', async () => {
		const first = await fetchConfigured('/download.zip', { 'accept-encoding': 'identity' });
		const etag = /** @type {string} */ (first.headers.get('etag'));
		await first.arrayBuffer();
		expect(first.headers.get('content-disposition')).toBe('attachment; filename="download.zip"');

		const res = await fetchConfigured('/download.zip', { 'accept-encoding': 'identity', 'if-none-match': etag });
		expect(res.status).toBe(304);
		expect(res.headers.get('content-disposition')).toBeNull();
		expect(res.headers.get('x-frame-options')).toBe('DENY');
	});
});

describe('Accept-Encoding q-values', () => {
	it('honors an explicit q=0 refusal of a coding', async () => {
		const res = await get('/logo.svg', { 'accept-encoding': 'gzip, br;q=0' });
		expect(res.headers.get('content-encoding')).toBe('gzip');
		await res.arrayBuffer();

		const identityOnly = await get('/logo.svg', { 'accept-encoding': 'br;q=0, gzip;q=0' });
		expect(identityOnly.headers.get('content-encoding')).toBeNull();
		expect(await identityOnly.text()).toBe(IDENTITY);
	});

	it('ranks codings by weight and matches names as whole tokens in any case', async () => {
		const preferred = await get('/logo.svg', { 'accept-encoding': 'gzip;q=1.0, br;q=0.5' });
		expect(preferred.headers.get('content-encoding')).toBe('gzip');
		await preferred.arrayBuffer();

		const upper = await get('/logo.svg', { 'accept-encoding': 'BR' });
		expect(upper.headers.get('content-encoding')).toBe('br');
		await upper.arrayBuffer();

		const lookalike = await get('/logo.svg', { 'accept-encoding': 'x-gzip, xbr' });
		expect(lookalike.headers.get('content-encoding')).toBeNull();
		expect(await lookalike.text()).toBe(IDENTITY);
	});

	it('accepts gzip through the wildcard alone, and reads a weight above 1 as no weight', async () => {
		const wildcard = await get('/logo.svg', { 'accept-encoding': 'br;q=0, *' });
		expect(wildcard.headers.get('content-encoding')).toBe('gzip');
		await wildcard.arrayBuffer();

		// Not a qvalue, so gzip keeps the default 1: brotli wins a tie at 1 and
		// loses to gzip at 0.5, where a refusal would have handed it the win. The
		// weight on br keeps the header off the weightless-brotli fast path.
		const outOfRange = await get('/logo.svg', { 'accept-encoding': 'gzip;q=1.5, br;q=1' });
		expect(outOfRange.headers.get('content-encoding')).toBe('br');
		await outOfRange.arrayBuffer();
		const notARefusal = await get('/logo.svg', { 'accept-encoding': 'gzip;q=1.5, br;q=0.5' });
		expect(notARefusal.headers.get('content-encoding')).toBe('gzip');
		await notARefusal.arrayBuffer();
	});

	it('accepts a coding through the wildcard member', async () => {
		const res = await get('/logo.svg', { 'accept-encoding': '*' });
		expect(res.headers.get('content-encoding')).toBe('br');
		await res.arrayBuffer();

		const refusedAll = await get('/logo.svg', { 'accept-encoding': '*;q=0, gzip' });
		expect(refusedAll.headers.get('content-encoding')).toBe('gzip');
		await refusedAll.arrayBuffer();
	});
});
