// The cluster primary end to end: configuration refusals exit before any
// worker spawns (catalog-indexed console lines, status 1), and on Linux a
// real reuseport fleet boots, serves HTTP from every worker, relays publishes
// across workers, and shuts down cleanly on SIGTERM. The refusal cases run on
// every platform; the live fleet needs SO_REUSEPORT accept distribution, so
// it runs where the runtime itself does (Linux).

import { spawn } from 'node:child_process';
import { Worker } from 'node:worker_threads';
import net from 'node:net';
import tls from 'node:tls';
import http from 'node:http';
import https from 'node:https';
import { symlinkSync, rmdirSync, unlinkSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import WebSocket from 'ws';
import { afterEach, describe, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';
import { ADAPTER_ERROR_IDS, adapterConsoleLine } from '../src/runtime/error-registry.js';

const onLinux = process.platform === 'linux';

/** @type {Array<() => void | Promise<void>>} */
const cleanups = [];
afterEach(async () => {
	for (const fn of cleanups.splice(0)) await fn();
});

/**
 * Run the payload's process entry as a child with the given env.
 *
 * @param {Record<string, string>} env
 * @param {{ replace?: Record<string, string>, wsHandlerSource?: string, primaryInitSource?: string, serverSource?: string }} [build]
 */
function spawnPayload(env, build = {}) {
	const payload = buildRuntime(build);
	const dependencies = path.join(payload.dir, 'node_modules');
	symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), dependencies, process.platform === 'win32' ? 'junction' : 'dir');
	const childEnv = { ...process.env, ...env };
	delete childEnv.VITEST;
	const proc = spawn(process.execPath, [path.join(payload.dir, 'index.js')], {
		env: childEnv,
		stdio: ['ignore', 'pipe', 'pipe']
	});
	let stdout = '';
	let stderr = '';
	proc.stdout.on('data', (c) => { stdout += c; });
	proc.stderr.on('data', (c) => { stderr += c; });
	const exited = new Promise((resolve) => proc.on('exit', (code) => resolve(code)));
	const handle = {
		proc,
		exited,
		out: () => stdout,
		err: () => stderr,
		/** Wait until the combined output matches, or time out. */
		waitFor: (pattern, timeoutMs = 15000) => new Promise((resolve, reject) => {
			const t0 = Date.now();
			const poll = () => {
				const all = stdout + stderr;
				if (pattern.test(all)) { resolve(all); return; }
				if (Date.now() - t0 > timeoutMs) { reject(new Error('timeout waiting for ' + pattern + '\n--- output ---\n' + all)); return; }
				setTimeout(poll, 50);
			};
			poll();
		})
	};
	cleanups.push(async () => {
		if (proc.exitCode === null) {
			proc.kill('SIGKILL');
			await exited;
		}
		if (process.platform === 'win32') rmdirSync(dependencies);
		else unlinkSync(dependencies);
		payload.cleanup();
	});
	return handle;
}

/** A free TCP port the fleet can bind with a fixed number. */
function freePort() {
	return new Promise((resolve, reject) => {
		const probe = net.createServer();
		probe.once('error', reject);
		probe.listen(0, '127.0.0.1', () => {
			const p = /** @type {net.AddressInfo} */ (probe.address()).port;
			probe.close(() => resolve(p));
		});
	});
}

it('announces ready and relay-attached in order when a compute worker uses the message port', async () => {
	const payload = buildRuntime();
	const dependencies = path.join(payload.dir, 'node_modules');
	symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), dependencies,
		process.platform === 'win32' ? 'junction' : 'dir');
	const worker = new Worker(path.join(payload.dir, 'index.js'), {
		env: { ...process.env, CLUSTER_RELAY_RING_KB: '0' },
		workerData: { role: 'compute', relayRing: null },
		execArgv: []
	});
	let deadline;
	try {
		const observed = [];
		await new Promise((resolve, reject) => {
			deadline = setTimeout(() => reject(new Error('Worker did not announce relay readiness')), 10000);
			worker.once('error', reject);
			worker.once('exit', code => reject(new Error('Worker exited before readiness: ' + code)));
			worker.on('message', msg => {
				if (msg.type === 'ready') observed.push(msg);
				if (msg.type === 'relay-attached') {
					observed.push(msg);
					resolve();
				}
			});
		});
		expect(observed).toEqual([{ type: 'ready', role: 'compute' }, { type: 'relay-attached' }]);
	} finally {
		clearTimeout(deadline);
		await worker.terminate();
		if (process.platform === 'win32') rmdirSync(dependencies);
		else unlinkSync(dependencies);
		payload.cleanup();
	}
}, 15000);

describe('cluster configuration refusals', () => {
	it("refuses a CLUSTER_WORKERS token that is not a positive integer or 'auto'", async () => {
		const run = spawnPayload({ CLUSTER_WORKERS: '3workers' });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain("Invalid CLUSTER_WORKERS value: 'a string of 8 UTF-16 code units'");
		expect(run.err()).toContain('ADAPTER-ERR-CLUSTER-CONFIG-WORKERS');
	});

	it('refuses a fractional CLUSTER_WORKERS before any worker spawns', async () => {
		const run = spawnPayload({ CLUSTER_WORKERS: '2.5' });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain("Invalid CLUSTER_WORKERS value: 'a fractional number'");
		// The refusal is pre-spawn: no worker line ever printed.
		expect(run.out()).not.toContain('Worker thread');
	});

	it('refuses PORT=0 under CLUSTER_WORKERS, where a shared port cannot be ephemeral', async () => {
		// Every io worker binds the port itself, so an ephemeral one is a
		// different port per worker: the fleet comes up green and unreachable.
		// Refused with the value checks, ahead of the platform capability
		// checks, because the contradiction holds on every platform.
		const run = spawnPayload({ CLUSTER_WORKERS: '2', PORT: '0' });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain('PORT=0 cannot be combined with CLUSTER_WORKERS');
		expect(run.out()).not.toContain('Worker thread');
	});

	it('refuses a compute count that leaves no I/O worker', async () => {
		const run = spawnPayload({ CLUSTER_WORKERS: '2' }, { replace: { WORKERS_CONFIG: JSON.stringify({ compute: 2 }) } });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain('websocket.workers.compute (2) must be less than the total worker count (2)');
		expect(run.err()).toContain('ADAPTER-ERR-CLUSTER-CONFIG-COMPUTE');
	});

	it('refuses CLUSTER_MODE=acceptor with the reason it cannot exist here', async () => {
		const run = spawnPayload({ CLUSTER_WORKERS: '2', CLUSTER_MODE: 'acceptor' });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain('CLUSTER_MODE=acceptor is not available on this runtime');
		// A plain refusal: the family declares no id for it (svelte-adapter-uws's catalog is the one that ships).
		expect(run.err()).not.toContain('ADAPTER-ERR-CLUSTER-CONFIG-ACCEPTOR');
	});

	it('refuses an unknown CLUSTER_MODE', async () => {
		const run = spawnPayload({ CLUSTER_WORKERS: '2', CLUSTER_MODE: 'roundrobin' });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain("Invalid CLUSTER_MODE: 'roundrobin'");
		expect(run.err()).toContain('ADAPTER-ERR-CLUSTER-CONFIG-MODE');
	});

	it.skipIf(onLinux)('refuses CLUSTER_WORKERS off Linux, where SO_REUSEPORT cannot distribute accepts', async () => {
		const run = spawnPayload({ CLUSTER_WORKERS: '2' });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain('CLUSTER_WORKERS requires Linux');
		expect(run.err()).toContain('ADAPTER-ERR-CLUSTER-CONFIG-REUSEPORT');
	});
});

function cipherPolicyRefusal(policy, prefix = '') {
	return adapterConsoleLine(ADAPTER_ERROR_IDS.TLS_CIPHER_POLICY,
		`${prefix}SSL_CIPHER_POLICY='${policy}'. Use 'aead' or 'compatibility'.`);
}

describe('TLS cipher policy at process startup', () => {
	it.each(['bogus', ''])('refuses %j in single-process mode before listening without TLS configured', async (policy) => {
		const run = spawnPayload({ CLUSTER_WORKERS: '', SSL_CERT: '', SSL_KEY: '', SSL_CIPHER_POLICY: policy });
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain(cipherPolicyRefusal(policy));
		expect(run.out()).not.toContain('Listening on');
	});

	it('names the prefixed operator variable in the indexed refusal', async () => {
		const run = spawnPayload({ TLS_POLICY_TEST_SSL_CIPHER_POLICY: '' }, {
			replace: { ENV_PREFIX: JSON.stringify('TLS_POLICY_TEST_') }
		});
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain(cipherPolicyRefusal('', 'TLS_POLICY_TEST_'));
	});

	it.each(['bogus', ''])('refuses %j before the cluster primary hook runs', async (policy) => {
		const run = spawnPayload({ CLUSTER_WORKERS: '1', SSL_CERT: '', SSL_KEY: '', SSL_CIPHER_POLICY: policy }, {
			primaryInitSource: 'export default function primaryInit() { console.log("__PRIMARY_INIT_HOLDING__"); }'
		});
		expect(await run.exited).toBe(1);
		expect(run.err()).toContain(cipherPolicyRefusal(policy));
		expect(run.out()).not.toContain('__PRIMARY_INIT_HOLDING__');
		expect(run.out()).not.toContain('Primary thread starting');
	});

	it.skipIf(!onLinux).each(['bogus', ''])('refuses %j written by the primary hook before workers spawn', async (policy) => {
		const run = spawnPayload({ CLUSTER_WORKERS: '1', CLUSTER_MODE: 'reuseport', PORT: String(await freePort()), SSL_CERT: '', SSL_KEY: '', SSL_CIPHER_POLICY: 'aead' }, {
			primaryInitSource: `export default function primaryInit({ env }) { env.SSL_CIPHER_POLICY = ${JSON.stringify(policy)}; console.log('__PRIMARY_INIT_POLICY_SET__'); }`
		});
		expect(await run.exited).toBe(1);
		expect(run.out()).toContain('__PRIMARY_INIT_POLICY_SET__');
		expect(run.err()).toContain(cipherPolicyRefusal(policy));
		expect(run.out()).not.toContain('Primary thread starting');
	});
});

it.each([
	['wrong', 0, 'WORKERS'],
	['1', 1, 'COMPUTE']
])('validates cluster size %s and compute %i before cipher policy', async (workers, compute, code) => {
	const run = spawnPayload({ CLUSTER_WORKERS: workers, SSL_CIPHER_POLICY: 'wrong' },
		{ replace: { WORKERS_CONFIG: JSON.stringify({ compute }) } });
	expect(await run.exited).toBe(1);
	expect(run.err()).toContain('ADAPTER-ERR-CLUSTER-CONFIG-' + code);
	expect(run.err()).not.toContain('ADAPTER-ERR-TLS-CIPHER-POLICY');
});

it.each(['aead', 'compatibility'])('uses client TLS 1.2 preference and refuses renegotiation under %s', async (policy) => {
	const port = await freePort();
	const run = spawnPayload({
		CLUSTER_WORKERS: '', HOST: '127.0.0.1', PORT: String(port), SSL_CIPHER_POLICY: policy,
		SSL_CERT: fileURLToPath(new URL('./fixtures/tls/localhost.crt', import.meta.url)),
		SSL_KEY: fileURLToPath(new URL('./fixtures/tls/localhost.key', import.meta.url)), SSL_WATCH: '0'
	});
	await run.waitFor(/Listening on https/);
	const suites = ['ECDHE-RSA-AES128-GCM-SHA256', 'ECDHE-RSA-AES256-GCM-SHA384'];
	for (const order of [suites, [...suites].reverse()]) {
		expect((await requestTls12(port, order.join(':'))).negotiated).toBe(order[0]);
	}
	const socket = tls.connect({ host: '127.0.0.1', port, rejectUnauthorized: false, maxVersion: 'TLSv1.2' });
	try {
		const refusal = await new Promise((resolve, reject) => {
			socket.setTimeout(3000, () => reject(new Error('renegotiation timed out')));
			socket.once('error', resolve);
			socket.once('secureConnect', () => socket.renegotiate({}, (err) => {
				if (err) resolve(err);
				else reject(new Error('server accepted TLS renegotiation'));
			}));
		});
		expect(refusal.code).toBe('ERR_SSL_NO_RENEGOTIATION');
	} finally {
		socket.destroy();
	}
}, 30000);

function requestTls12(port, cipher) {
	return new Promise((resolve, reject) => {
		const req = https.get({
			host: '127.0.0.1', port, agent: false, rejectUnauthorized: false,
			minVersion: 'TLSv1.2', maxVersion: 'TLSv1.2', ciphers: `${cipher}:@SECLEVEL=0`
		}, (res) => {
			const negotiated = res.socket.getCipher().name;
			const protocol = res.socket.getProtocol();
			let body = '';
			res.setEncoding('utf8');
			res.on('data', (chunk) => { body += chunk; });
			res.once('end', () => resolve({ protocol, negotiated, threadId: Number(body) }));
			res.once('error', reject);
		});
		req.setTimeout(3000, () => req.destroy(new Error('TLS 1.2 probe timed out')));
		req.once('error', reject);
	});
}

it.skipIf(!onLinux).each([
	['aead', 'ECDHE-RSA-AES128-GCM-SHA256'],
	['compatibility', 'ECDHE-RSA-AES128-SHA']
])('negotiates the %s policy on both reuseport TLS listeners', async (policy, cipher) => {
	const port = await freePort();
	const run = spawnPayload({
		CLUSTER_WORKERS: '2', CLUSTER_MODE: 'reuseport', HOST: '127.0.0.1', PORT: String(port), SHUTDOWN_TIMEOUT: '10',
		SSL_CERT: fileURLToPath(new URL('./fixtures/tls/localhost.crt', import.meta.url)),
		SSL_KEY: fileURLToPath(new URL('./fixtures/tls/localhost.key', import.meta.url)),
		SSL_WATCH: '0', SSL_CIPHER_POLICY: undefined
	}, {
		primaryInitSource: policy === 'compatibility'
			? "export default function primaryInit({ env }) { env.SSL_CIPHER_POLICY = 'compatibility'; }"
			: undefined,
		serverSource: `import { threadId } from 'node:worker_threads';
export class Server { async init() {} async respond() { return new Response(String(threadId)); } }`
	});
	await run.waitFor(/listening on :\d+[\s\S]*listening on :\d+/, 30000);
	const workers = new Set();
	for (let i = 0; i < 64 && workers.size < 2; i++) {
		const handshake = await requestTls12(port, cipher);
		expect(handshake).toMatchObject({ protocol: 'TLSv1.2', negotiated: cipher });
		expect(handshake.threadId).toBeGreaterThan(0);
		workers.add(handshake.threadId);
	}
	expect(workers.size).toBe(2);
	if (policy === 'aead') {
		await expect(requestTls12(port, 'ECDHE-RSA-AES128-SHA')).rejects.toThrow(/alert handshake failure/i);
	}
	run.proc.kill('SIGTERM');
	expect(await run.exited).toBe(0);
}, 60000);

// The WS handler every fleet test ships: publishes on command and answers
// which worker thread a socket landed on, so a test can prove cross-worker
// delivery instead of hoping the kernel spread its connections.
const FLEET_WS_HANDLER = `
import { threadId } from 'node:worker_threads';
export async function message(ws, { data, msg, platform }) {
	if (msg !== undefined) return;
	let cmd;
	try { cmd = JSON.parse(new TextDecoder().decode(data)); } catch { return; }
	if (cmd.cmd === 'whoami') {
		platform.send(ws, 'sys', 'tid', threadId);
	} else if (cmd.cmd === 'publish') {
		platform.publish(cmd.topic, cmd.event, cmd.data, { seq: false });
	}
}
`;

const FLEET_WS_OPTS = {
	allowedOrigins: '*',
	upgradeRateLimit: 0,
	authPathRateLimit: 0
};

describe.skipIf(!onLinux)('cluster fleet (reuseport)', () => {
	it.each(['1024', '0'])('relays a publish between workers and drains on SIGTERM with CLUSTER_RELAY_RING_KB=%s', async (ringKb) => {
		const port = await freePort();
		const run = spawnPayload(
			{ CLUSTER_WORKERS: '2', CLUSTER_RELAY_RING_KB: ringKb, HOST: '127.0.0.1', PORT: String(port), SHUTDOWN_TIMEOUT: '10' },
			{
				replace: { WS_ENABLED: JSON.stringify(true), WS_OPTIONS: JSON.stringify(FLEET_WS_OPTS) },
				wsHandlerSource: FLEET_WS_HANDLER
			}
		);
		await run.waitFor(/Primary thread starting 2 workers \(2 io, reuseport mode\)/);
		await run.waitFor(/listening on :\d+[\s\S]*listening on :\d+/, 30000);

		// Collect connections until two distinct workers hold at least one
		// each. SO_REUSEPORT hashes the 4-tuple, so a few dozen distinct
		// source ports cover both listeners.
		/** @type {Map<number, any>} */
		const byWorker = new Map();
		const all = [];
		for (let i = 0; i < 64 && byWorker.size < 2; i++) {
			const client = await fleetClient(port);
			all.push(client);
			client.send({ cmd: 'whoami' });
			const tid = (await client.next((f) => f.json?.event === 'tid')).json.data;
			if (!byWorker.has(tid)) byWorker.set(tid, client);
		}
		expect(byWorker.size).toBe(2);

		const [a, b] = [...byWorker.values()];
		await subscribe(a, 'fleet.room');
		await subscribe(b, 'fleet.room');
		// Publish FROM a's worker; b lives on the other worker, so its copy
		// can only have crossed the relay.
		a.send({ cmd: 'publish', topic: 'fleet.room', event: 'hello', data: { x: 1 } });
		const atA = await a.next((f) => f.json?.event === 'hello');
		const atB = await b.next((f) => f.json?.event === 'hello');
		expect(atA.json.data).toEqual({ x: 1 });
		expect(atB.json.data).toEqual({ x: 1 });

		for (const client of all) client.ws.close();
		run.proc.kill('SIGTERM');
		await run.waitFor(/Primary received SIGTERM, shutting down 2 workers/);
		expect(await run.exited).toBe(0);
	}, 60000);

	it('runs a compute worker without a listen socket and replays primaryInit output to it', async () => {
		const port = await freePort();
		const run = spawnPayload(
			{ CLUSTER_WORKERS: '2', HOST: '127.0.0.1', PORT: String(port), SHUTDOWN_TIMEOUT: '10' },
			{
				replace: {
					WS_ENABLED: JSON.stringify(true),
					WS_OPTIONS: JSON.stringify(FLEET_WS_OPTS),
					WORKERS_CONFIG: JSON.stringify({ compute: 1 })
				},
				primaryInitSource: 'export default function primaryInit() { console.log("primary-init-ran"); return { shared: new SharedArrayBuffer(8) }; }\n',
				wsHandlerSource: `
export function init({ platform, workerData }) {
	console.log('worker-init shared=' + (workerData && workerData.shared instanceof SharedArrayBuffer));
}
`
			}
		);
		await run.waitFor(/Primary thread starting 2 workers \(1 io, 1 compute, reuseport mode\)/);
		await run.waitFor(/Compute worker \d+ ready/, 30000);
		await run.waitFor(/listening on :\d+/, 30000);
		await run.waitFor(/worker-init shared=true[\s\S]*worker-init shared=true/, 30000);
		// primaryInit ran exactly once, on the primary; each worker's init saw
		// the identical SharedArrayBuffer it returned.
		const out = run.out();
		expect(out.match(/primary-init-ran/g)).toHaveLength(1);
		expect(out.match(/worker-init shared=true/g)).toHaveLength(2);

		run.proc.kill('SIGTERM');
		expect(await run.exited).toBe(0);
	}, 60000);

	it('respawns a crashed worker into the same slot', async () => {
		const port = await freePort();
		const run = spawnPayload(
			{ CLUSTER_WORKERS: '2', HOST: '127.0.0.1', PORT: String(port), SHUTDOWN_TIMEOUT: '10' },
			{
				replace: { WS_ENABLED: JSON.stringify(true), WS_OPTIONS: JSON.stringify(FLEET_WS_OPTS) },
				wsHandlerSource: `
export function init({ platform }) {
	console.log('worker-process-id=' + platform.processId);
}
export async function message(ws, { data }) {
	let cmd;
	try { cmd = JSON.parse(new TextDecoder().decode(data)); } catch { return; }
	if (cmd.cmd === 'crash') process.exit(3);
}
`
			}
		);
		await run.waitFor(/listening on :\d+[\s\S]*listening on :\d+/, 30000);
		// Worker stdout is forwarded independently of the primary's readiness
		// messages. Observe both initial IDs before terminating either worker.
		const readIds = () => [...run.out().matchAll(/worker-process-id=([^\r\n]+)\r?\n/g)].map((match) => match[1]);
		await expect.poll(readIds, { timeout: 15000 }).toHaveLength(2);
		const client = await fleetClient(port);
		client.send({ cmd: 'crash' });
		await run.waitFor(/exited with code 3, restarting in \d+ms/, 15000);
		// The replacement comes up listening again.
		await run.waitFor(/listening on :\d+[\s\S]*listening on :\d+[\s\S]*listening on :\d+/, 30000);
		await expect.poll(readIds, { timeout: 15000 }).toHaveLength(3);
		const ids = readIds();
		expect(ids).toHaveLength(3);
		expect(ids[0]).toMatch(/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/);
		expect(new Set(ids).size).toBe(1);
		client.ws.close();
		run.proc.kill('SIGTERM');
		expect(await run.exited).toBe(0);
	}, 60000);
});

/** Open one WS client against the fleet port. */
async function fleetClient(port) {
	const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
	const frames = [];
	const waiters = [];
	ws.on('message', (raw) => {
		let frame;
		try { frame = { json: JSON.parse(raw.toString()), raw: raw.toString() }; } catch { frame = { raw: raw.toString() }; }
		frames.push(frame);
		for (const waiter of waiters.splice(0)) waiter(frame);
	});
	await new Promise((resolve, reject) => {
		ws.once('open', resolve);
		ws.once('error', reject);
	});
	return {
		ws,
		frames,
		send: (obj) => ws.send(JSON.stringify(obj)),
		next: (match) => new Promise((resolve, reject) => {
			const existing = frames.find(match);
			if (existing) { resolve(existing); return; }
			const timer = setTimeout(() => reject(new Error('frame timeout: ' + JSON.stringify(frames))), 5000);
			const check = (frame) => {
				if (match(frame)) { clearTimeout(timer); resolve(frame); }
				else waiters.push(check);
			};
			waiters.push(check);
		})
	};
}

/** Subscribe and await the ack. */
async function subscribe(client, topic) {
	client.send({ type: 'subscribe', topic, ref: 1 });
	await client.next((f) => f.json?.type === 'subscribed' && f.json?.topic === topic);
}

// The fault originates in the worker serving the held request, so reuseport
// distribution cannot send a separate trigger to a different worker. Direct
// writes survive a worker's immediate exit; console output can be buffered.
const EXIT_SERVER = `
import { writeSync } from 'node:fs';
import { fatal } from '../utils/assertions.js';
export class Server {
	async init() {}
	async respond(request) {
		const url = new URL(request.url);
		if (url.pathname !== '/api/hold') return new Response('ok');
		const mode = url.searchParams.get('mode');
		request.signal.addEventListener('abort', () => writeSync(1, '[hold] aborted: ' + request.signal.reason.name + ': ' + request.signal.reason.message + '\\n'), { once: true });
		writeSync(1, '[hold] holding\\n');
		if (mode === 'handled') process.once('uncaughtException', () => writeSync(1, '[hold] exception handled\\n'));
		setTimeout(() => {
			if (mode === 'fatal') fatal(false, 'fixture.worker-exit', null);
			else throw new Error('fixture uncaught worker error');
		}, 100);
		await new Promise((resolve) => setTimeout(resolve, 750));
		return new Response('held');
	}
}
`;

function heldRequest(port, pathname) {
	return new Promise((resolve) => {
		const request = http.get({ host: '127.0.0.1', port, path: pathname, agent: false }, (response) => {
			let body = '';
			response.on('data', (chunk) => { body += chunk; });
			response.on('end', () => resolve({ status: response.statusCode, body }));
			response.on('error', (error) => resolve({ error }));
		});
		request.on('error', (error) => resolve({ error }));
		cleanups.push(() => request.destroy());
	});
}

describe.skipIf(!onLinux)('cluster request signals', () => {
	it.each([['fatal', 78], ['uncaught', 1]])('aborts a held request before %s worker exit', async (mode, exitCode) => {
		const port = await freePort();
		const run = spawnPayload({ CLUSTER_WORKERS: '2', HOST: '127.0.0.1', PORT: String(port), NODE_ENV: 'production', SHUTDOWN_TIMEOUT: '10' }, { serverSource: EXIT_SERVER });
		await run.waitFor(/listening on :\d+[\s\S]*listening on :\d+/, 30000);
		const held = heldRequest(port, '/api/hold?mode=' + mode);
		await run.waitFor(/\[hold\] holding/);
		await run.waitFor(/\[hold\] aborted: AbortError: The server shut down before the request finished/, 5000);
		await run.waitFor(new RegExp('exited with code ' + exitCode + ', restarting'), 5000);
		expect((await held).error?.code).toBe('ECONNRESET');
		expect(run.out().match(/\[hold\] aborted:/g)).toHaveLength(1);
		run.proc.kill('SIGTERM');
		expect(await run.exited).toBe(0);
	}, 45000);

	it('keeps the held request live when the application handles the exception', async () => {
		const port = await freePort();
		const run = spawnPayload({ CLUSTER_WORKERS: '2', HOST: '127.0.0.1', PORT: String(port), NODE_ENV: 'production', SHUTDOWN_TIMEOUT: '10' }, { serverSource: EXIT_SERVER });
		await run.waitFor(/listening on :\d+[\s\S]*listening on :\d+/, 30000);
		const held = heldRequest(port, '/api/hold?mode=handled');
		await run.waitFor(/\[hold\] exception handled/);
		expect(await held).toEqual({ status: 200, body: 'held' });
		expect(run.out()).not.toContain('[hold] aborted:');
		run.proc.kill('SIGTERM');
		expect(await run.exited).toBe(0);
	}, 45000);

	it('aborts the held response and exits 1 after a second primary stop signal', async () => {
		const port = await freePort();
		const run = spawnPayload({ CLUSTER_WORKERS: '2', HOST: '127.0.0.1', PORT: String(port), SHUTDOWN_TIMEOUT: '10' }, {
			primaryInitSource: `export default function () { process.on('SIGTERM', () => console.log('[primary] stop received')); return {}; }`
		});
		await run.waitFor(/listening on :\d+[\s\S]*listening on :\d+/, 30000);
		const held = heldRequest(port, '/api/hold?ms=1200');
		await run.waitFor(/\[hold\] holding/);
		run.proc.kill('SIGTERM');
		await run.waitFor(/Primary received SIGTERM, shutting down 2 workers/);
		await new Promise((resolve) => setTimeout(resolve, 200));
		run.proc.kill('SIGTERM');
		await run.waitFor(/\[primary\] stop received[\s\S]*\[primary\] stop received/);
		await run.waitFor(/\[hold\] aborted: The server shut down before the request finished/, 5000);
		expect((await held).error?.code).toBe('ECONNRESET');
		expect(await run.exited).toBe(1);
	}, 45000);
});
