import { get } from 'node:http';
import fs, { writeFileSync } from 'node:fs';
import { connect } from 'node:net';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as zlib from 'node:zlib';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

let payload, runtime, files, staticCache, cacheDir, staticMemoryBytes;
const plain = Buffer.from('public file '.repeat(24000));
const br = zlib.brotliCompressSync(plain);
const gzip = zlib.gzipSync(plain);
const zstd = zlib.zstdCompressSync?.(plain);
const variants = [['identity', plain], ['br', br], ['gzip', gzip]];
if (zstd) variants.push(['zstd', zstd]);

beforeAll(async () => {
	payload = buildRuntime({ files: {
		'client/large.bin': Buffer.alloc(4 * 1024 * 1024 + 1, 42),
		'copies/page.txt': plain,
		'copies/page.txt.br': br,
		'copies/page.txt.gz': gzip,
		...(zstd && { 'copies/page.txt.zst': zstd }),
		'assets/empty.txt': '',
		'assets/change.txt': 'original',
		'budget/small.txt': '12345678'
	} });
	runtime = await bootRuntime(payload);
	const load = file => import(pathToFileURL(join(payload.dir, 'handler', file)).href);
	({ staticCache } = await load('state.js'));
	({ cacheDir, staticMemoryBytes } = await load('static-assets.js'));
	files = join(payload.dir, 'assets');
	cacheDir(files, '/disk', false, null, null, { maxFileBytes: 0 });
	cacheDir(join(payload.dir, 'copies'), '/disk', false, null, null, { maxFileBytes: 0 });
});

afterAll(async () => { await runtime?.close(); payload?.cleanup(); });

function read(route, headers = {}, method = 'GET') {
	return new Promise((resolve, reject) => {
		get(runtime.origin + route, { headers, method }, res => {
			const chunks = [];
			res.on('data', chunk => chunks.push(chunk));
			res.on('error', reject);
			res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
		}).on('error', reject);
	});
}

it('bounds resident bytes and reclaims an overwritten entry before testing the budget', async () => {
	expect(staticMemoryBytes()).toBe(0);
	const options = { maxTotalBytes: 8 };
	const dir = join(payload.dir, 'budget');
	for (const prefix of ['/cached', '/cached', '/overflow']) cacheDir(dir, prefix, false, null, null, options);
	expect(staticMemoryBytes()).toBe(8);
	expect(Buffer.isBuffer(staticCache.get('/cached/small.txt').buffer)).toBe(true);
	expect(Buffer.isBuffer(staticCache.get('/overflow/small.txt').buffer)).toBe(false);
	expect((await read('/overflow/small.txt')).body.toString()).toBe('12345678');
	const large = await read('/large.bin');
	expect(large.body.equals(Buffer.alloc(4 * 1024 * 1024 + 1, 42))).toBe(true);
});

it.each(variants)('serves %s bytes, validators and ranges from disk', async (coding, bytes) => {
	const headers = { 'accept-encoding': coding };
	const full = await read('/disk/page.txt', headers);
	expect(full.status).toBe(200);
	expect(full.body.equals(bytes)).toBe(true);
	expect(full.headers['content-encoding'] ?? 'identity').toBe(coding);
	const partial = await read('/disk/page.txt', { ...headers, range: 'bytes=3-' });
	expect(partial.status).toBe(206);
	expect(partial.headers['content-range']).toBe(`bytes 3-${bytes.length - 1}/${bytes.length}`);
	expect(partial.body.equals(bytes.subarray(3))).toBe(true);
	const head = await read('/disk/page.txt', headers, 'HEAD');
	expect(head.body.length).toBe(0);
	expect(Number(head.headers['content-length'])).toBe(bytes.length);
	expect((await read('/disk/page.txt', { ...headers, 'if-none-match': full.headers.etag })).status).toBe(304);
	const unsatisfiable = await read('/disk/page.txt', { ...headers, range: 'bytes=' + bytes.length + '-' });
	expect(unsatisfiable.status).toBe(416);
	expect(unsatisfiable.headers['content-range']).toBe('bytes */' + bytes.length);
	const weak = await read('/disk/page.txt', { ...headers, range: 'bytes=3-', 'if-range': full.headers.etag });
	expect(weak.status).toBe(200);
	expect(weak.body.equals(bytes)).toBe(true);
});

it.runIf(zstd !== undefined)('counts each cached variant and leaves the last one on disk when the budget is full', async () => {
	const used = staticMemoryBytes();
	const all = plain.length + br.length + gzip.length + zstd.length;
	const dir = join(payload.dir, 'copies');
	cacheDir(dir, '/memory', false, null, null, { maxTotalBytes: used + all });
	expect(staticMemoryBytes()).toBe(used + all);
	cacheDir(dir, '/mixed', false, null, null, { maxTotalBytes: used + 2 * all - 1 });
	expect(staticMemoryBytes()).toBe(used + 2 * all - zstd.length);
	for (const site of ['memory', 'mixed']) {
		const encoded = await read('/' + site + '/page.txt', { 'accept-encoding': 'br, zstd' });
		expect(encoded.headers['content-encoding']).toBe('zstd');
		expect(zlib.zstdDecompressSync(encoded.body).equals(plain)).toBe(true);
	}
});

it('ends an empty file and refuses changed bytes under an old validator', async () => {
	const empty = await read('/disk/empty.txt');
	expect(empty.status).toBe(200);
	expect(empty.body.length).toBe(0);
	writeFileSync(join(files, 'change.txt'), 'replacement');
	expect((await read('/disk/change.txt')).status).toBe(500);
	expect((await read('/disk/page.txt')).body.equals(plain)).toBe(true);
});

it('closes the file when the client leaves during a disk transfer', async () => {
	const open = new Set();
	const { openSync, closeSync, close } = fs;
	fs.openSync = (file, ...rest) => {
		const fd = openSync(file, ...rest);
		if (String(file).startsWith(payload.dir)) open.add(fd);
		return fd;
	};
	fs.closeSync = fd => { open.delete(fd); return closeSync(fd); };
	fs.close = (fd, ...rest) => { open.delete(fd); return close(fd, ...rest); };
	try {
		let held = 0;
		await new Promise(resolve => {
			const socket = connect(runtime.port, '127.0.0.1', () => socket.write('GET /large.bin HTTP/1.1\r\nHost: localhost\r\n\r\n'));
			socket.once('data', () => { held = open.size; socket.destroy(); });
			socket.on('error', () => {});
			socket.on('close', resolve);
		});
		expect(held).toBe(1);
		await expect.poll(() => open.size).toBe(0);
	} finally {
		Object.assign(fs, { openSync, closeSync, close });
	}
});
