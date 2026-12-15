import { symlinkSync } from 'node:fs';
import path from 'node:path';
import { gzipSync } from 'node:zlib';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

describe.each([true, false])('static index with precompression %s', precompress => {
	let payload, runtime;
	const text = 'packaged asset '.repeat(60);
	const gzip = gzipSync(text);
	beforeAll(async () => {
		payload = buildRuntime({
			replace: { PRECOMPRESS: String(precompress) },
			manifestSource: `import { Server } from './index.js';
				export const server = new Server(), base = '/site', appPath = 'site/_app';
				export const prerendered = new Set(), routePatterns = [];`,
			files: {
				'client/site/_app/immutable/chunk.js': 'asset',
				'client/site/assets/label.txt': text,
				'client/site/assets/label.txt.gz': gzip,
				'client/site/assets/label.txt.zst': text + 'larger',
				'client/site/archive.zst': 'independent file',
				'client/site/assets/label.txt.br/notes.txt': 'archive notes',
				'client/site/archive.gz': gzip,
				'client/site/group%2Fname.txt': 'literal separator',
				'client/site/group/name.txt': 'nested file',
				'client/site/label%20name.txt': 'literal escape',
				'client/site/label name.txt': 'space'
			}
		});
		const root = path.join(payload.dir, 'client', 'site');
		symlinkSync(path.join(root, 'assets'), path.join(root, 'alias'), process.platform === 'win32' ? 'junction' : 'dir');
		runtime = await bootRuntime(payload);
	});
	afterAll(async () => { await runtime?.close(); payload?.cleanup(); });
	function get(name, encoding = 'identity') {
		return fetch(runtime.origin + '/site/' + name, { headers: { 'accept-encoding': encoding } });
	}
	it('serves distinct escaped filenames and immutable assets under the configured base', async () => {
		expect(await (await get('group%2Fname.txt')).text()).toBe('literal separator');
		expect(await (await get('group/name.txt')).text()).toBe('nested file');
		expect(await (await get('label%20name.txt')).text()).toBe('space');
		expect(await (await get('label%2520name.txt')).text()).toBe('literal escape');
		expect((await get('_app/immutable/chunk.js')).headers.get('cache-control')).toBe('public, max-age=31536000, immutable');
	});
	it('keeps standalone .zst downloads and skips a sibling larger than the original', async () => {
		const archive = await get('archive.zst');
		expect(archive.headers.get('content-disposition')).toContain('attachment');
		expect(await archive.text()).toBe('independent file');
		const original = await get('assets/label.txt', 'zstd');
		expect(original.headers.get('content-encoding')).toBeNull();
		expect(await original.text()).toBe(text);
		expect(await (await get('assets/label.txt.zst')).text()).toBe(precompress ? 'SSR:/site/assets/label.txt.zst' : text + 'larger');
	});
	it('loads companions and standalone archives under their real directory only', async () => {
		expect(await (await get('alias/label.txt')).text()).toBe('SSR:/site/alias/label.txt');
		const encoded = await get('assets/label.txt', 'br,gzip');
		expect(encoded.headers.get('content-encoding')).toBe(precompress ? 'gzip' : null);
		expect(await encoded.text()).toBe(text);
		expect(await (await get('assets/label.txt.br/notes.txt')).text()).toBe('archive notes');
		expect(Buffer.from(await (await get('archive.gz')).arrayBuffer())).toEqual(gzip);
		const companion = await get('assets/label.txt.gz');
		if (precompress) expect(await companion.text()).toBe('SSR:/site/assets/label.txt.gz');
		else expect(Buffer.from(await companion.arrayBuffer())).toEqual(gzip);
	});
});

describe('dynamic response representations', () => {
	let payload, runtime;
	beforeAll(async () => {
		payload = buildRuntime({ serverSource: `export class Server {
			async init() {}
			respond(req) {
				const url = new URL(req.url);
				return new Response('z'.repeat(Number(url.searchParams.get('size'))), {
					headers: {
						etag: url.searchParams.has('weak') ? 'W/"revision"' : '"revision"',
						'content-type': url.searchParams.has('html') ? 'text/html' : 'text/plain'
					}
				});
			}
		}` });
		runtime = await bootRuntime(payload);
	});
	afterAll(async () => { await runtime?.close(); payload?.cleanup(); });
	it.each([
		[102400, 'gzip', '&html=1', 'gzip', 'W/"revision"'],
		[1048576, 'gzip', '', 'gzip', 'W/"revision"'],
		[1048576, 'br', '&weak=1', 'br', 'W/"revision"'],
		[1048577, 'gzip', '', null, '"revision"'],
		[1048576, 'identity', '', null, '"revision"']
	])('selects content coding and validator for %s bytes with %s%s', async (size, accept, query, encoding, tag) => {
		const res = await fetch(runtime.origin + '/text?size=' + size + query, { headers: { 'accept-encoding': accept } });
		expect(res.headers.get('content-encoding')).toBe(encoding);
		expect(res.headers.get('etag')).toBe(tag);
		expect(await res.text()).toBe('z'.repeat(size));
	});
});

describe('static roots reached through a link', () => {
	let payload, runtime;
	beforeAll(async () => {
		payload = buildRuntime({
			serverSource: `export class Server {
				async init() {}
				respond(req) {
					return new Response('SSR:' + new URL(req.url).pathname, { headers: { 'content-type': 'text/plain' } });
				}
			}`,
			files: {
				'assets/client/hello.txt': 'linked client',
				'assets/prerendered/about.html': 'linked prerendered',
				'outside/secret.txt': 'outside'
			}
		});
		const type = process.platform === 'win32' ? 'junction' : 'dir';
		const assets = path.join(payload.dir, 'assets');
		symlinkSync(path.join(assets, 'client'), path.join(payload.dir, 'client'), type);
		symlinkSync(path.join(assets, 'prerendered'), path.join(payload.dir, 'prerendered'), type);
		symlinkSync(path.join(payload.dir, 'outside'), path.join(assets, 'client', 'out'), type);
		runtime = await bootRuntime(payload);
	});
	afterAll(async () => { await runtime?.close(); payload?.cleanup(); });
	it('serves the files of a linked client and prerendered root', async () => {
		const file = await fetch(runtime.origin + '/hello.txt');
		expect(file.status).toBe(200);
		expect(await file.text()).toBe('linked client');
		const page = await fetch(runtime.origin + '/about');
		expect(page.status).toBe(200);
		expect(await page.text()).toBe('linked prerendered');
	});
	it('keeps links inside a linked root confined to the directory it resolves to', async () => {
		expect(await (await fetch(runtime.origin + '/out/secret.txt')).text()).toBe('SSR:/out/secret.txt');
	});
});
