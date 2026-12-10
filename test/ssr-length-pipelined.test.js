// A ready SSR body that disagrees with its declared Content-Length is cut.
// When another request follows it in the same read, that cut runs while the
// read is still held. The built runtime runs in a child process, so a worker
// that stops answering fails the case at its deadline instead of stalling the
// test process along with it.

import { spawn } from 'node:child_process';
import { rmdirSync, symlinkSync, writeFileSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

const serverSource = `export class Server {
	async init() {}
	respond(request) {
		const kind = new URL(request.url).pathname.slice(1);
		const length = { long: '4', short: '8' }[kind] ?? '6';
		return new Response('ABCDEF', { headers: { 'content-type': 'text/plain', 'content-length': length } });
	}
}`;

const manifestSource = `import { Server } from './index.js';
export const server = new Server(), base = '', appPath = '_app', prerendered = new Set();
export const routePatterns = [];`;

// How long a client waits for an answer or a close before calling the
// exchange stuck.
const DEADLINE_MS = 3000;

// The payload lives under the temp directory, where a spawned process cannot
// resolve the runtime's packages; a link back to the repo's node_modules is
// enough. Removed as a LINK before the payload is deleted, so nothing ever
// deletes through it into the real packages.
const repoNodeModules = fileURLToPath(new URL('../node_modules', import.meta.url));

/** @type {{ dir: string, cleanup: () => void } | null} */
let payload = null;
/** @type {string | null} */
let link = null;
/** @type {string} */
let entry = '';
/** @type {{ proc: import('node:child_process').ChildProcess, output: string } | null} */
let child = null;

beforeAll(() => {
	payload = buildRuntime({ serverSource, manifestSource });
	link = path.join(payload.dir, 'node_modules');
	symlinkSync(repoNodeModules, link, process.platform === 'win32' ? 'junction' : 'dir');
	entry = path.join(payload.dir, 'entry.mjs');
	writeFileSync(entry, [
		`const handler = await import(${JSON.stringify(pathToFileURL(path.join(payload.dir, 'handler.js')).href)});`,
		"await handler.start('127.0.0.1', 0);",
		"console.log('PORT ' + handler.server.address().port);",
		''
	].join('\n'));
});

afterEach(async () => {
	const current = child;
	child = null;
	if (current === null || current.proc.exitCode !== null || current.proc.signalCode !== null) return;
	const exited = new Promise((resolve) => current.proc.once('exit', resolve));
	current.proc.kill('SIGKILL');
	await exited;
});

afterAll(() => {
	if (link !== null) {
		try { rmdirSync(link); } catch { /* already gone */ }
	}
	payload?.cleanup();
});

/**
 * Start the runtime in a fresh process and resolve its port.
 *
 * @returns {Promise<number>}
 */
function boot() {
	return new Promise((resolve, reject) => {
		const proc = spawn(process.execPath, [entry], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true });
		const current = { proc, output: '' };
		child = current;
		const timer = setTimeout(() => reject(new Error('runtime did not start: ' + current.output)), 20000);
		const scan = (/** @type {Buffer} */ chunk) => {
			current.output += chunk.toString();
			const match = /PORT (\d+)/.exec(current.output);
			if (match) {
				clearTimeout(timer);
				resolve(Number(match[1]));
			}
		};
		proc.stdout.on('data', scan);
		proc.stderr.on('data', scan);
		proc.on('exit', (code) => {
			clearTimeout(timer);
			reject(new Error('runtime exited with ' + code + ': ' + current.output));
		});
	});
}

/**
 * Write `bytes` in one write and collect everything that comes back until the
 * server closes the connection or the deadline passes.
 *
 * @param {number} port
 * @param {string} bytes
 * @returns {Promise<{ how: string, raw: string }>}
 */
function exchange(port, bytes) {
	return new Promise((resolve) => {
		const socket = net.connect(port, '127.0.0.1');
		/** @type {Buffer[]} */
		const chunks = [];
		let how = 'close';
		socket.on('data', (chunk) => chunks.push(chunk));
		socket.on('error', (/** @type {any} */ error) => { how = 'error ' + error.code; });
		const timer = setTimeout(() => {
			how = 'timeout';
			socket.destroy();
		}, DEADLINE_MS);
		socket.on('close', () => {
			clearTimeout(timer);
			resolve({ how, raw: Buffer.concat(chunks).toString('latin1') });
		});
		socket.write(bytes);
	});
}

/**
 * @param {string} target
 * @param {boolean} [close]
 */
const get = (target, close = false) => `GET ${target} HTTP/1.1\r\nHost: localhost\r\n${close ? 'Connection: close\r\n' : ''}\r\n`;

// A close or a reset, never a client left waiting.
const BOUNDED = ['close', 'error ECONNRESET'];

/**
 * One response head and whatever body followed it.
 *
 * @param {string} raw
 */
function split(raw) {
	const end = raw.indexOf('\r\n\r\n');
	expect(end, JSON.stringify(raw)).toBeGreaterThan(0);
	const lines = raw.slice(0, end).split('\r\n');
	return { status: lines[0], lengths: lines.filter((line) => /^content-length:/i.test(line)), rest: raw.slice(end + 4) };
}

/**
 * A fresh connection gets the matching route's whole answer.
 *
 * @param {number} port
 */
async function expectAnswered(port) {
	const fresh = await exchange(port, get('/exact', true));
	expect(fresh.how, 'how the fresh connection ended').toBe('close');
	const answer = split(fresh.raw);
	expect(answer.status).toBe('HTTP/1.1 200 OK');
	expect(answer.lengths).toEqual(['content-length: 6']);
	expect(answer.rest).toBe('ABCDEF');
}

/**
 * The mismatch report the runtime printed, once it arrives.
 *
 * @returns {Promise<any>}
 */
async function lengthReport() {
	const deadline = Date.now() + DEADLINE_MS;
	for (;;) {
		const line = /** @type {NonNullable<typeof child>} */ (child).output.split('\n').find((text) => text.includes('event=runtime.ssr.length-mismatch'));
		if (line !== undefined) return JSON.parse(line.slice(line.indexOf('{')));
		if (Date.now() >= deadline) return null;
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
}

describe('a ready SSR body that disagrees with its declared length', () => {
	it.each([['long', 4], ['short', 8]])('closes a pipelined connection when the body is %s and keeps answering', async (kind, declared) => {
		const port = await boot();
		const first = await exchange(port, get('/' + kind) + get('/exact', true));
		expect(BOUNDED, 'how the pipelined exchange ended').toContain(first.how);
		// Whatever arrived is at most the head and a body short of what it
		// declares; the request behind it gets nothing.
		if (first.raw !== '') {
			const answer = split(first.raw);
			expect(answer.status).toBe('HTTP/1.1 200 OK');
			expect(answer.lengths).toEqual(['content-length: ' + declared]);
			expect(answer.rest.length).toBeLessThan(declared);
			expect('ABCDEF'.startsWith(answer.rest), JSON.stringify(answer.rest)).toBe(true);
		}
		await expectAnswered(port);
		expect((await lengthReport())?.attributes).toMatchObject({ declaredLength: declared, observedLength: 6, direction: kind });
	}, 30000);

	it.each([['long', 4, 'ABC'], ['short', 8, 'ABCDEF']])('sends the head and the prefix short of the declared length on keep-alive when the body is %s', async (kind, declared, prefix) => {
		const port = await boot();
		const first = await exchange(port, get('/' + kind));
		expect(first.how, 'how the keep-alive exchange ended').toBe('close');
		const answer = split(first.raw);
		expect(answer.status).toBe('HTTP/1.1 200 OK');
		expect(answer.lengths).toEqual(['content-length: ' + declared]);
		expect(answer.rest).toBe(prefix);
		await expectAnswered(port);
		expect((await lengthReport())?.attributes).toMatchObject({ declaredLength: declared, observedLength: 6, direction: kind });
	}, 30000);

	it('answers both requests of a pipelined pair whose bodies match', async () => {
		const port = await boot();
		const both = await exchange(port, get('/exact') + get('/exact', true));
		expect(both.how, 'how the pipelined exchange ended').toBe('close');
		const first = split(both.raw);
		expect(first.status).toBe('HTTP/1.1 200 OK');
		expect(first.lengths).toEqual(['content-length: 6']);
		expect(first.rest.slice(0, 6)).toBe('ABCDEF');
		const second = split(first.rest.slice(6));
		expect(second.status).toBe('HTTP/1.1 200 OK');
		expect(second.lengths).toEqual(['content-length: 6']);
		expect(second.rest).toBe('ABCDEF');
		expect(await lengthReport()).toBe(null);
	}, 30000);
});
