import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { symlinkSync, writeFileSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

// A refusal that replaces a held answer is one transport write. Another
// connection's request ends the held answer's turn while that write is still
// out, and must not start a second one: TLS aborts the process on two at once.
// The server runs in a process of its own, so a page that keeps its event loop
// busy lets both connections' bytes arrive for the same turn.

const certs = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
let payload, runner;
beforeAll(() => {
	payload = buildRuntime({
		replace: { ENV_PREFIX: JSON.stringify('REFUSAL_TURN_') },
		serverSource: `
export class Server {
	async init() {}
	async respond(request) {
		const path = new URL(request.url).pathname;
		if (path === '/spin') { const end = Date.now() + 40; while (Date.now() < end); }
		return new Response('page ' + path, { headers: { 'content-type': 'text/html' } });
	}
}
`
	});
	// Plain child processes resolve the emitted payload's ordinary dependencies.
	symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), path.join(payload.dir, 'node_modules'), 'junction');
	runner = path.join(payload.dir, 'refusal-turn-runner.mjs');
	writeFileSync(runner, `
import * as handler from './handler.js';
await handler.start('127.0.0.1', 0);
console.log('REFUSAL_TURN_PORT ' + handler.server.address().port);
process.stdin.resume();
process.stdin.once('end', () => handler.shutdown({ timeoutMs: 1000 }));
`, 'utf8');
}, 60000);
afterAll(() => payload?.cleanup());

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

it.each(['tls', 'tcp'])('survives a turn that ends beside a %s refusal', async (transport) => {
	const secure = transport === 'tls';
	const env = { ...process.env };
	if (secure) Object.assign(env, {
		REFUSAL_TURN_SSL_CERT: path.join(certs, 'localhost.crt'),
		REFUSAL_TURN_SSL_KEY: path.join(certs, 'localhost.key'), REFUSAL_TURN_SSL_WATCH: '0'
	});
	delete env.VITEST;
	const server = spawn(process.execPath, [runner], { env, stdio: ['pipe', 'pipe', 'pipe'] });
	let stdout = '', stderr = '';
	server.stdout.on('data', (chunk) => { stdout += chunk; });
	server.stderr.on('data', (chunk) => { stderr += chunk; });
	const exited = once(server, 'exit');
	try {
		while (!/REFUSAL_TURN_PORT \d+\r?\n/.test(stdout) && server.exitCode === null && server.signalCode === null) await sleep(20);
		const port = Number(/REFUSAL_TURN_PORT (\d+)/.exec(stdout)?.[1]);
		expect(port, stdout + stderr).toBeGreaterThan(0);
		const open = () => new Promise((resolve, reject) => {
			const socket = secure ? tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false }) : net.connect(port, '127.0.0.1');
			/** @type {any} */ (socket).raw = '';
			socket.on('data', (chunk) => { /** @type {any} */ (socket).raw += chunk.toString('latin1'); });
			socket.once('error', reject);
			socket.once(secure ? 'secureConnect' : 'connect', () => resolve(socket));
		});
		for (let round = 0; round < 5; round++) {
			const busy = await open(), first = await open(), second = await open();
			for (const socket of [busy, first, second]) socket.on('error', () => {});
			// Let the server finish every handshake first: a read that carries
			// the end of one would take that connection's request with it,
			// ahead of the other's.
			await sleep(50);
			busy.write('GET /spin HTTP/1.1\r\nHost: x\r\n\r\n');
			await sleep(15);
			// The request is answered inside its own turn, so its bytes are held
			// when the refusal for the rest of the read is written. Both
			// connections send it: whichever the server reads second ends the
			// turn of the other.
			const read = 'GET /healthz?probe HTTP/1.1\r\nHost: x\r\n\r\nx y z\r\n\r\n';
			const closed = Promise.all([once(first, 'close'), once(second, 'close')]);
			first.write(read);
			second.write(read);
			await Promise.race([closed, exited]);
			busy.destroy();
			expect(stderr).not.toMatch(/Assertion failed|current_write_/);
			expect([server.exitCode, server.signalCode], stderr).toEqual([null, null]);
			// The refusal replaces the answer held in its read and ends the connection.
			for (const socket of [first, second]) expect(socket.raw.match(/HTTP\/1\.1 \d{3}/g), socket.raw).toEqual(['HTTP/1.1 400']);
		}
	} finally {
		server.stdin.end();
		if (server.exitCode === null && server.signalCode === null) {
			const timer = setTimeout(() => server.kill('SIGKILL'), 5000);
			await exited;
			clearTimeout(timer);
		}
	}
}, 30000);
