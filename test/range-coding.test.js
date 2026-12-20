// Byte-exact assertions for ranges cut from negotiated representations - the
// invariant a resuming download manager depends on. Raw node:http requests,
// never fetch(): undici transparently decompresses coded bodies, which is
// exactly the wrong instrument for asserting coded bytes.

import http from 'node:http';
import { brotliCompressSync, gzipSync } from 'node:zlib';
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
		files: {
			'client/logo.svg': IDENTITY,
			'client/_app/immutable/logo.svg': IDENTITY,
			'client/logo.svg.br': BR,
			'client/logo.svg.gz': GZ,
			'client/empty.txt': '',
			'prerendered/about.html': '<html>about page</html>',
			'prerendered/docs/index.html': '<html>docs index</html>'
		}
	});
	rt = await bootRuntime(payload);
});

afterAll(async () => {
	await rt.close();
	payload.cleanup();
});

/**
 * Raw request: exact bytes, no client-side decoding.
 * @param {string} reqPath
 * @param {Record<string, string>} headers
 * @param {string} [method]
 * @returns {Promise<{ status: number, headers: import('node:http').IncomingHttpHeaders, body: Buffer }>}
 */
function raw(reqPath, headers = {}, method = 'GET') {
	return new Promise((resolve, reject) => {
		const req = http.request(
			{ host: '127.0.0.1', port: rt.port, path: reqPath, method, headers },
			(res) => {
				/** @type {Buffer[]} */
				const chunks = [];
				res.on('data', (c) => chunks.push(c));
				res.on('end', () => resolve({
					status: /** @type {number} */ (res.statusCode),
					headers: res.headers,
					body: Buffer.concat(chunks)
				}));
			}
		);
		req.on('error', reject);
		req.end();
	});
}

for (const path of ['/logo.svg', '/_app/immutable/logo.svg']) {
	it('serves mixed-case and arbitrarily long decimal ranges for ' + path, async () => {
		const huge = '9'.repeat(310);
		const bytes = Buffer.from(IDENTITY);
		const full = await raw(path);
		const tag = full.headers.etag;
		expect(Boolean(tag)).toBe(path === '/logo.svg');
		for (const [range, start, end] of [
			['ByTeS=10-19', 10, 19],
			['BYTES=-3', bytes.length - 3, bytes.length - 1],
			['bytes=3-' + huge, 3, bytes.length - 1],
			['Bytes=-' + huge, 0, bytes.length - 1]
		]) {
			const res = await raw(path, { range });
			expect(res.status, range).toBe(206);
			expect(res.headers['content-range']).toBe(`bytes ${start}-${end}/${bytes.length}`);
			expect(res.body).toEqual(bytes.subarray(start, end + 1));
		}
		for (const range of ['unknown=10-19', 'bytes=3-' + huge + 'x', 'BYTES=1-2,4-5', 'Bytes=4-2']) {
			const res = await raw(path, { range });
			expect(res.status, range).toBe(200);
			expect(res.headers['content-range']).toBeUndefined();
			expect(res.body).toEqual(bytes);
		}
		const past = await raw(path, { range: 'ByTeS=' + huge + '-' });
		expect(past.status).toBe(tag ? 416 : 200);
		expect(past.headers['content-range']).toBe(tag ? 'bytes */' + bytes.length : undefined);
		expect(past.body).toEqual(tag ? Buffer.alloc(0) : bytes);
		const strong = tag ?? '"absent"';
		for (const validator of [strong, 'W/' + strong, '"stale"']) {
			const res = await raw(path, { range: 'ByTeS=10-19', 'if-range': validator });
			const partial = validator === tag;
			expect(res.status).toBe(partial ? 206 : 200);
			expect(res.body).toEqual(partial ? bytes.subarray(10, 20) : bytes);
		}
	});
}

describe('ranges over coded representations', () => {
	it('cuts a brotli range from the brotli bytes, quoting the brotli length', async () => {
		const first = await raw('/logo.svg', { 'accept-encoding': 'br' });
		const brEtag = /** @type {string} */ (first.headers.etag);
		expect(first.headers['content-encoding']).toBe('br');
		expect(first.body.equals(BR)).toBe(true);

		const res = await raw('/logo.svg', { 'accept-encoding': 'br', range: 'bytes=0-4' });
		expect(res.status).toBe(206);
		expect(res.headers['content-encoding']).toBe('br');
		expect(res.headers['content-range']).toBe(`bytes 0-4/${BR.byteLength}`);
		expect(res.headers['content-length']).toBe('5');
		expect(res.body.equals(BR.subarray(0, 5))).toBe(true);
		expect(res.headers.etag).toBe(brEtag);
	});

	it('cuts a gzip range from the gzip bytes', async () => {
		const res = await raw('/logo.svg', { 'accept-encoding': 'gzip', range: `bytes=${GZ.byteLength - 4}-` });
		expect(res.status).toBe(206);
		expect(res.headers['content-range']).toBe(`bytes ${GZ.byteLength - 4}-${GZ.byteLength - 1}/${GZ.byteLength}`);
		expect(res.body.equals(GZ.subarray(GZ.byteLength - 4))).toBe(true);
	});

	it('refuses a range past the end of the SELECTED representation', async () => {
		// Valid against the identity length, but past the end of the brotli copy.
		const res = await raw('/logo.svg', { 'accept-encoding': 'br', range: `bytes=${BR.byteLength + 10}-` });
		expect(res.status).toBe(416);
		expect(res.headers['content-range']).toBe(`bytes */${BR.byteLength}`);
	});

	it('answers a cross-representation If-Range with the full negotiated body', async () => {
		const identity = await raw('/logo.svg', { 'accept-encoding': 'identity' });
		const identityEtag = /** @type {string} */ (identity.headers.etag);

		const res = await raw('/logo.svg', {
			'accept-encoding': 'br',
			range: 'bytes=0-4',
			'if-range': identityEtag
		});
		expect(res.status).toBe(200);
		expect(res.headers['content-encoding']).toBe('br');
		expect(res.headers['content-range']).toBeUndefined();
		expect(res.body.equals(BR)).toBe(true);
	});

	it('refuses a range whose If-Range carries a weak validator, even the matching one', async () => {
		// RFC 9110 s13.1.5 evaluates If-Range with the STRONG comparison, and a
		// weak validator never strong-matches. Encoded representations use weak
		// validators, so an If-Range with one cannot authorise a
		// splice - and authorising one anyway is how a client joins a slice onto
		// a prefix of different octets that happened to share a tag, ending up
		// with a corrupt body under a 206 that says it is fine. Selecting the
		// right representation and being allowed to splice it are different
		// questions, and this case pins both answers.
		const first = await raw('/logo.svg', { 'accept-encoding': 'br' });
		const brEtag = /** @type {string} */ (first.headers.etag);
		expect(brEtag.startsWith('W/'), 'Brotli uses a weak validator').toBe(true);
		const res = await raw('/logo.svg', { 'accept-encoding': 'br', range: 'bytes=0-4', 'if-range': brEtag });
		expect(res.status).toBe(200);
		expect(res.headers['content-encoding']).toBe('br');
		expect(res.headers['content-range']).toBeUndefined();
		expect(res.body.equals(BR)).toBe(true);
	});

	it('still resumes on a plain Range, which is what a download manager sends', async () => {
		// The other half, and the reason the refusal above costs little: a Range
		// with no If-Range makes no consistency claim, so it is honoured.
		const res = await raw('/logo.svg', { 'accept-encoding': 'br', range: 'bytes=0-4' });
		expect(res.status).toBe(206);
		expect(res.body.equals(BR.subarray(0, 5))).toBe(true);
	});

	it('clamps an over-long end and serves a whole-file suffix over-ask', async () => {
		const size = Buffer.byteLength(IDENTITY);
		const overEnd = await raw('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=0-999999' });
		expect(overEnd.status).toBe(206);
		expect(overEnd.headers['content-range']).toBe(`bytes 0-${size - 1}/${size}`);
		expect(overEnd.body.toString()).toBe(IDENTITY);

		const overSuffix = await raw('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=-999999' });
		expect(overSuffix.status).toBe(206);
		expect(overSuffix.headers['content-range']).toBe(`bytes 0-${size - 1}/${size}`);
	});

	it('treats a dash-less spec and a bare dash as ignorable (full 200)', async () => {
		for (const range of ['bytes=', 'bytes=-']) {
			const res = await raw('/logo.svg', { 'accept-encoding': 'identity', range });
			expect(res.status, range).toBe(200);
			expect(res.body.toString(), range).toBe(IDENTITY);
			expect(res.headers['content-range'], range).toBeUndefined();
		}
	});

	// RFC 9110 14.2: a suffix range is satisfiable only with a non-zero length,
	// so `bytes=-0` asks for nothing and the whole body is the one answer it
	// must not get. The length quoted is the negotiated representation's.
	it('answers a zero suffix with 416 against the negotiated representation', async () => {
		const identity = await raw('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=-0' });
		expect(identity.status).toBe(416);
		expect(identity.headers['content-range']).toBe(`bytes */${Buffer.byteLength(IDENTITY)}`);
		expect(identity.body.byteLength).toBe(0);

		const br = await raw('/logo.svg', { 'accept-encoding': 'br', range: 'bytes=-0' });
		expect(br.status).toBe(416);
		expect(br.headers['content-range']).toBe(`bytes */${BR.byteLength}`);
		expect(br.body.byteLength).toBe(0);
	});

	it('answers 416 with bytes */0 for a range into an empty file', async () => {
		const res = await raw('/empty.txt', { 'accept-encoding': 'identity', range: 'bytes=0-4' });
		expect(res.status).toBe(416);
		expect(res.headers['content-range']).toBe('bytes */0');
	});

	it('serves HEAD with Range as a bodiless 206', async () => {
		const res = await raw('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=0-4' }, 'HEAD');
		expect(res.status).toBe(206);
		expect(res.headers['content-range']).toBe(`bytes 0-4/${Buffer.byteLength(IDENTITY)}`);
		expect(res.body.byteLength).toBe(0);
	});

	it('serves HEAD with If-None-Match as a 304', async () => {
		const first = await raw('/logo.svg', { 'accept-encoding': 'identity' });
		const res = await raw('/logo.svg', { 'accept-encoding': 'identity', 'if-none-match': /** @type {string} */ (first.headers.etag) }, 'HEAD');
		expect(res.status).toBe(304);
	});
});

// node builds the header block at writeHead, so an empty fixed answer written
// without a length goes out chunked on GET and with no length at all on HEAD;
// uWS writes Content-Length: 0 for a bare end(). The static lane's 308, 412
// and 416 carry the length themselves.
describe('empty fixed answers are length-framed', () => {
	/**
	 * @param {Awaited<ReturnType<typeof raw>>} res
	 * @param {string} label
	 */
	function expectFramed(res, label) {
		expect(res.headers['content-length'], label).toBe('0');
		expect(res.headers['transfer-encoding'], label).toBeUndefined();
		expect(res.body.byteLength, label).toBe(0);
	}

	it('frames the 416, the 412 and both trailing-slash 308s, on GET and HEAD', async () => {
		const first = await raw('/logo.svg', { 'accept-encoding': 'identity' });
		expect(first.headers.etag).toBeTruthy();
		for (const method of ['GET', 'HEAD']) {
			const unsatisfiable = await raw('/logo.svg', { 'accept-encoding': 'identity', range: 'bytes=-0' }, method);
			expect(unsatisfiable.status).toBe(416);
			expectFramed(unsatisfiable, `${method} 416`);

			const failed = await raw('/logo.svg', { 'accept-encoding': 'identity', 'if-match': 'W/"not-this-one"' }, method);
			expect(failed.status).toBe(412);
			expectFramed(failed, `${method} 412`);

			const redirected = await raw('/about/', {}, method);
			expect(redirected.status).toBe(308);
			expect(redirected.headers.location).toBe('/about');
			expectFramed(redirected, `${method} 308`);

			const toSlash = await raw('/docs', {}, method);
			expect(toSlash.status).toBe(308);
			expect(toSlash.headers.location).toBe('/docs/');
			expectFramed(toSlash, `${method} directory 308`);
		}
	});
});
