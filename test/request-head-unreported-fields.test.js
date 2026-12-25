import { execFile } from 'node:child_process';
import { symlinkSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

// node's parser frames a request by every field it read. A node before
// 22.23.2, 24.18.1 and 26.5.1 reports only the first 1000 of them in
// req.headers, so a Content-Length behind those is one the request head
// reader cannot see. Its content must never be read as the next request line:
// behind a proxy that reuses its connection, the next request is another
// client's, and would run with that line's method and target.

const run = promisify(execFile);
let payload, runner;
beforeAll(() => {
	payload = buildRuntime();
	// Plain child processes resolve the emitted payload's ordinary dependencies.
	symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), path.join(payload.dir, 'node_modules'), 'junction');
	runner = path.join(payload.dir, 'unreported-fields-runner.mjs');
	writeFileSync(runner, `
import net from 'node:net';
import { IncomingMessage } from 'node:http';
const shape = process.argv[2];
if (shape === 'cut') {
	// Report two fields of every head, as an older node does past its 1000th.
	const addHeaderLines = IncomingMessage.prototype._addHeaderLines;
	IncomingMessage.prototype._addHeaderLines = function(headers, n) {
		return addHeaderLines.call(this, headers, this.complete ? n : Math.min(n, 4));
	};
}
const handler = await import('./handler.js');
await handler.start('127.0.0.1', 0);
const port = handler.server.address().port;
const socket = net.connect(port, '127.0.0.1');
let raw = '';
let closed = false;
socket.on('data', chunk => { raw += chunk.toString('latin1'); });
socket.on('error', () => {});
socket.on('close', () => { closed = true; });
await new Promise(resolve => socket.once('connect', resolve));
// A whole length-framed answer, or the close that ends a refusal.
const answered = (text) => {
	const end = text.indexOf('\\r\\n\\r\\n');
	const length = end === -1 ? null : /\\r\\ncontent-length: (\\d+)/i.exec(text.slice(0, end + 2));
	return length !== null && text.length >= end + 4 + Number(length[1]);
};
const settled = (from) => new Promise((resolve) => {
	const deadline = Date.now() + 5000;
	const timer = setInterval(() => {
		if (!closed && !answered(raw.slice(from)) && Date.now() < deadline) return;
		clearInterval(timer);
		resolve();
	}, 10);
});
const content = 'DELETE /api/echo?taken HTTP/1.1\\r\\n';
const fields = shape === 'cut' ? 'A: 1\\r\\n' : 'a:\\r\\n'.repeat(999);
try {
	// Any method but POST, PUT and PATCH: those are framed from the bytes.
	socket.write('OPTIONS /first HTTP/1.1\\r\\nHost: x\\r\\n' + fields + 'Content-Length: ' + content.length + '\\r\\n\\r\\n' + content);
	await settled(0);
	const first = raw;
	if (!closed) {
		socket.write('GET /api/echo?own HTTP/1.1\\r\\nHost: x\\r\\n\\r\\n');
		await settled(first.length);
	}
	console.log('UNREPORTED_RESULT ' + JSON.stringify({ first, second: raw.slice(first.length), closed }));
} finally {
	socket.destroy();
	await handler.shutdown({ timeoutMs: 1000 });
}
`, 'utf8');
}, 60000);
afterAll(() => payload?.cleanup());

it.each([
	['cut', 'a Content-Length node did not report'],
	['whole', 'a Content-Length behind 1000 fields']
])('%s: never reads the content behind %s as a request line', async (shape) => {
	const env = { ...process.env };
	delete env.VITEST;
	const { stdout, stderr } = await run(process.execPath, [runner, shape], { env, timeout: 15000, maxBuffer: 1024 * 1024 });
	const line = stdout.split(/\r?\n/).find(value => value.startsWith('UNREPORTED_RESULT '));
	expect(line, stdout + stderr).toBeDefined();
	const { first, second, closed } = JSON.parse(line.slice('UNREPORTED_RESULT '.length));
	// The request is refused and its connection ends: 400 from the reader, or
	// 431 from a node that refuses that many fields itself.
	expect(first, first).toMatch(/^HTTP\/1\.1 4(00|31) /);
	expect(first.match(/HTTP\/1\.1 \d{3}/g)).toHaveLength(1);
	expect(closed).toBe(true);
	expect(second).toBe('');
	expect(first + second).not.toContain('taken');
}, 20000);
