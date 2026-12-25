import { execFile } from 'node:child_process';
import { symlinkSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { brotliCompressSync } from 'node:zlib';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

// node refuses a Trailer header on an answer framed by its length, and throws
// from writeHead. A `trailer` in staticHeaders must not reach that call: the
// throw would leave the request listener and end the process at the first
// static file a visitor asks for. The server runs in a process of its own,
// so its exit is the child's exit.

const run = promisify(execFile);
let payload, runner;
beforeAll(() => {
	const script = 'console.log("plain");'.repeat(200);
	payload = buildRuntime({
		replace: { STATIC_HEADERS: JSON.stringify({ trailer: 'x-checksum', 'x-frame-options': 'DENY' }) },
		files: {
			'client/test.txt': 'static file kept in memory',
			'client/app.js': script,
			'client/app.js.br': brotliCompressSync(script),
			'client/large.bin': Buffer.alloc(4 * 1024 * 1024 + 1, 0x41),
			'prerendered/about.html': '<html>prerendered</html>'
		}
	});
	// Plain child processes resolve the emitted payload's ordinary dependencies.
	symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), path.join(payload.dir, 'node_modules'), 'junction');
	runner = path.join(payload.dir, 'static-trailer-runner.mjs');
	writeFileSync(runner, `
import * as handler from './handler.js';
await handler.start('127.0.0.1', 0);
const origin = 'http://127.0.0.1:' + handler.server.address().port;
const requests = [
	['memory', '/test.txt', {}],
	['head', '/test.txt', { method: 'HEAD' }],
	['range', '/test.txt', { headers: { range: 'bytes=0-3' } }],
	['not-modified', '/test.txt', { headers: { 'if-none-match': '*' } }],
	['precompressed', '/app.js', { headers: { 'accept-encoding': 'br' } }],
	['disk', '/large.bin', {}],
	['prerendered', '/about', {}]
];
const seen = [];
try {
	for (const [name, target, init] of requests) {
		const response = await fetch(origin + target, init);
		await response.arrayBuffer();
		seen.push([name, response.status, response.headers.get('trailer'), response.headers.get('x-frame-options')]);
	}
} finally {
	console.log('STATIC_TRAILER_RESULT ' + JSON.stringify(seen));
	await handler.shutdown({ timeoutMs: 1000 });
}
`, 'utf8');
}, 60000);
afterAll(() => payload?.cleanup());

it('serves static files when staticHeaders names a Trailer, and leaves the Trailer out', async () => {
	const env = { ...process.env };
	delete env.VITEST;
	const result = await run(process.execPath, [runner], { env, timeout: 20000, maxBuffer: 1024 * 1024 }).catch(error => error);
	expect(result.stderr).not.toContain('ERR_HTTP_TRAILER_INVALID');
	expect(result.code ?? 0, result.stderr).toBe(0);
	const line = result.stdout.split(/\r?\n/).find(value => value.startsWith('STATIC_TRAILER_RESULT '));
	expect(line, result.stdout + result.stderr).toBeDefined();
	expect(JSON.parse(line.slice('STATIC_TRAILER_RESULT '.length))).toEqual([
		['memory', 200, null, 'DENY'],
		['head', 200, null, 'DENY'],
		['range', 206, null, 'DENY'],
		['not-modified', 304, null, 'DENY'],
		['precompressed', 200, null, 'DENY'],
		['disk', 200, null, 'DENY'],
		['prerendered', 200, null, 'DENY']
	]);
}, 30000);
