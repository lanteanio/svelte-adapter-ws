// The server entry's shutdown sequence, driven as a child process the way an
// orchestrator drives it. Properties only the entry can show, because they
// live in src/runtime/index.js and only run as a process:
//
//   - a stop signal that lands while the server module is still EVALUATING
//     leaves the rotation before boot can announce readiness. The handler
//     module is most of boot, so this is the longer half of the window, and
//     a signal handler that flips readiness through a handler reference sees
//     nothing there yet;
//   - SHUTDOWN_TIMEOUT bounds the hook and the cleanup listeners TOGETHER. A
//     hook that spends most of it leaves the listeners the remainder, not a
//     fresh allowance, so the process is down when the operator's number says
//     it is;
//   - a request still in flight has its signal aborted before the process
//     exits, also when the sequence threw ahead of the drain that aborts it;
//   - a second stop signal, during boot or during the shutdown, ends the
//     process with status 1 and aborts what is still in flight.
//
// Windows does not deliver SIGTERM to a Node child, so a wrapper re-emits the
// event on the child's own process object from a line on stdin; everything
// downstream of that is production code either way.

import { spawn } from 'node:child_process';
import { existsSync, readFileSync, rmdirSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import http from 'node:http';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

/** @type {Array<() => void>} */
const cleanups = [];

// The payload lives under the temp directory, where a spawned process cannot
// resolve the runtime's packages; a link back to the repo's node_modules is
// enough. Removed as a LINK before the payload is deleted, so nothing ever
// deletes through it into the real packages.
const repoNodeModules = fileURLToPath(new URL('../node_modules', import.meta.url));

/** @param {{ dir: string, cleanup: () => void }} payload */
function linkPackages(payload) {
	const link = path.join(payload.dir, 'node_modules');
	symlinkSync(repoNodeModules, link, process.platform === 'win32' ? 'junction' : 'dir');
	cleanups.push(() => {
		try { rmdirSync(link); } catch { /* already gone */ }
		payload.cleanup();
	});
}
/** @type {import('node:child_process').ChildProcess | null} */
let child = null;

afterEach(() => {
	if (child && !child.killed) {
		try { child.kill('SIGKILL'); } catch { /* already gone */ }
	}
	child = null;
	for (const fn of cleanups.splice(0)) fn();
});

function freePort() {
	return new Promise((resolve, reject) => {
		const srv = createServer();
		srv.listen(0, '127.0.0.1', () => {
			const { port } = /** @type {import('node:net').AddressInfo} */ (srv.address());
			srv.close(() => resolve(port));
		});
		srv.on('error', reject);
	});
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const WS_OPTS = {
	adminPath: '/__realtime',
	adminAuthAcknowledged: true,
	maxPayloadLength: 64 * 1024,
	idleTimeout: 120,
	maxBackpressure: 1024 * 1024,
	closeOnBackpressureLimit: false,
	sendPingsAutomatically: true,
	compression: false,
	allowedOrigins: '*',
	upgradeTimeout: 5,
	upgradeRateLimit: 0,
	upgradeRateLimitWindow: 10,
	authPathRateLimit: 0,
	authPathRateLimitWindow: 10,
	allowSystemTopicSubscribe: false,
	authorizeWireSubscribe: false,
	allowNonAsciiTopics: false,
	authPathRequireOrigin: true,
	compressCredentialedResponses: false,
	unsafeSameOriginWithoutHostPin: false
};

/**
 * A wrapper entry: installs the cleanup listener the case asks for, arms the
 * stdin re-emit, then imports the payload's real entry.
 * @param {string} dir
 * @param {{ cleanupMs?: number, cleanupLog?: boolean, breakIdleClose?: boolean, markSignals?: boolean }} [opts]
 */
function writeWrapper(dir, opts = {}) {
	const file = path.join(dir, 'entry.mjs');
	writeFileSync(file, [
		// A broken global of the kind instrumentation layers leave behind: the
		// listener's idle-connection close throws, which the shutdown sequence
		// meets after the listener stops accepting and before its drain.
		opts.breakIdleClose
			? "(await import('node:http')).default.Server.prototype.closeIdleConnections = function () { throw new Error('__CLOSE_IDLE_THREW__'); };"
			: '',
		opts.cleanupMs
			? `process.on('sveltekit:shutdown', () => new Promise((r) => setTimeout(r, ${opts.cleanupMs})));`
			: '',
		// A listener that announces itself, so the test can read where in the
		// shutdown it ran relative to the request still in flight.
		opts.cleanupLog
			? "process.on('sveltekit:shutdown', () => { console.log('CLEANUP RAN'); });"
			: '',
		// A marker for every stop signal the process receives, with how many
		// listeners were added after it, which only the runtime does, so a case
		// can count the signals and see that the runtime's own listener was there
		// for each. Opt-in: on POSIX a listener replaces node's default
		// disposition.
		opts.markSignals ? "for (const signal of ['SIGTERM', 'SIGINT']) { process.on(signal, () => { console.log('[wrapper] ' + signal + ' added=' + (process.listenerCount(signal) - base)); }); const base = process.listenerCount(signal); }" : '',
		// One signal per line, however the lines arrive.
		"process.stdin.on('data', (d) => { for (const line of String(d).split('\\n')) { if (line.includes('shutdown')) process.emit('SIGTERM'); if (line.includes('interrupt')) process.emit('SIGINT'); } });",
		'process.stdin.unref();',
		`await import(${JSON.stringify(pathToFileURL(path.join(dir, 'index.js')).href)});`,
		''
	].join('\n'));
	return file;
}

/**
 * @param {string} entry
 * @param {Record<string, string>} env
 * @param {(text: string) => boolean} until resolve once the output satisfies this
 */
function startEntry(entry, env, until) {
	const output = { text: '' };
	const proc = spawn(process.execPath, [entry], {
		stdio: ['pipe', 'pipe', 'pipe'],
		env: (() => {
			const merged = { ...process.env, HOST: '127.0.0.1', ...env };
			for (const key of ['CLUSTER_WORKERS', 'CLUSTER_MODE', 'SSL_CERT', 'SSL_KEY', 'SHUTDOWN_DELAY_MS', 'SHUTDOWN_TIMEOUT']) {
				if (!(key in env)) delete merged[key];
			}
			return merged;
		})()
	});
	child = proc;
	const ready = new Promise((resolve) => {
		const scan = (buf) => {
			output.text += buf.toString();
			if (until(output.text)) resolve(true);
		};
		proc.stdout.on('data', scan);
		proc.stderr.on('data', scan);
		proc.on('exit', () => resolve(false));
		setTimeout(() => resolve(false), 20000);
	});
	return { proc, output, ready };
}

function requestShutdown(proc, signal = 'SIGTERM') {
	if (process.platform === 'win32') proc.stdin.write(signal === 'SIGTERM' ? 'shutdown\n' : 'interrupt\n');
	else proc.kill(signal);
}

/** @param {number} port @param {string} target */
function holdRequest(port, target) {
	return new Promise((resolve) => {
		const req = http.get({ host: '127.0.0.1', port, path: target }, (res) => {
			let body = '';
			res.on('data', (d) => { body += d; });
			res.on('end', () => resolve(body));
			res.on('error', () => resolve('reset'));
		});
		req.on('error', () => resolve('reset'));
	});
}

/** @param {{ text: string }} output @param {string} needle */
async function waitFor(output, needle, ms = 10000) {
	const t0 = Date.now();
	while (!output.text.includes(needle) && Date.now() - t0 < ms) await sleep(25);
	expect(output.text, 'never printed: ' + needle).toContain(needle);
}

async function waitForPath(file, present, ms = 10000) {
	const t0 = Date.now();
	while (existsSync(file) !== present && Date.now() - t0 < ms) await sleep(25);
	expect(existsSync(file), `unexpected socket state: ${file}`).toBe(present);
}

function whenExited(proc, ms) {
	return new Promise((resolve) => {
		const timer = setTimeout(() => resolve(null), ms);
		proc.once('close', (code, signal) => {
			clearTimeout(timer);
			resolve(code === null && signal ? `killed:${signal}` : (code ?? 0));
		});
	});
}

describe('the entry under a stop signal', () => {
	it('runs the cleanup listeners only after the in-flight requests have drained', async () => {
		// A listener that closes a pool must not pull it out from under a request
		// still being served: the drain settles first, then the listeners run.
		// Both edges are read off the server's own output, so the order is a
		// fact of the process, not of a delay.
		const payload = buildRuntime();
		cleanups.push(() => payload.cleanup());
		linkPackages(payload);
		const entry = writeWrapper(payload.dir, { cleanupLog: true });
		const port = await freePort();
		const { proc, output, ready } = startEntry(entry, { PORT: String(port), SHUTDOWN_TIMEOUT: '10' }, (text) => text.includes('Ready for traffic'));
		expect(await ready, 'the entry never came up: ' + output.text).toBe(true);

		const held = new Promise((resolve) => {
			const req = http.get({ host: '127.0.0.1', port, path: '/api/hold?ms=1500' }, (res) => {
				let body = '';
				res.on('data', (d) => { body += d; });
				res.on('end', () => resolve(body));
			});
			req.on('error', () => resolve('reset'));
		});
		const t0 = Date.now();
		while (!output.text.includes('[hold] holding') && Date.now() - t0 < 10000) await sleep(25);
		expect(output.text, 'the held request never reached the server').toContain('[hold] holding');

		requestShutdown(proc);
		expect(await whenExited(proc, 30000)).toBe(0);
		expect(await held, 'the held request must be answered, not dropped').toBe('held');

		const released = output.text.indexOf('[hold] released');
		const cleanup = output.text.indexOf('CLEANUP RAN');
		expect(released, 'the hold never released').toBeGreaterThan(-1);
		expect(cleanup, 'the cleanup listener never ran').toBeGreaterThan(-1);
		expect(cleanup, 'a cleanup listener ran while a request was still in flight').toBeGreaterThan(released);
	}, 60000);

	it('aborts what is still in flight when the sequence itself throws ahead of the drain', async () => {
		// The drain is where shutdown tells a request it is about to be dropped.
		// A throw ahead of it skips that, and the exit still owes the request
		// its signal.
		const payload = buildRuntime();
		cleanups.push(() => payload.cleanup());
		linkPackages(payload);
		const entry = writeWrapper(payload.dir, { breakIdleClose: true });
		const port = await freePort();
		const { proc, output, ready } = startEntry(entry, { PORT: String(port), SHUTDOWN_TIMEOUT: '10' }, (text) => text.includes('Ready for traffic'));
		expect(await ready, 'the entry never came up: ' + output.text).toBe(true);

		http.get({ host: '127.0.0.1', port, path: '/api/hold?ms=20000' }).on('error', () => { /* dropped by the exit */ });
		const t0 = Date.now();
		while (!output.text.includes('[hold] holding') && Date.now() - t0 < 10000) await sleep(25);
		expect(output.text, 'the held request never reached the server').toContain('[hold] holding');

		requestShutdown(proc);
		expect(await whenExited(proc, 30000)).toBe(0);
		expect(output.text, 'the sequence threw').toContain('__CLOSE_IDLE_THREW__');
		expect(output.text).toContain('[hold] aborted: The server shut down before the request finished');
		expect(output.text).not.toContain('[hold] released');
	}, 60000);

	it('leaves the rotation on a signal that lands while the server module is still evaluating', async () => {
		// Hold module evaluation until the stop signal. The parent waits for this
		// phase, including on hosts where starting the child takes several seconds.
		const SLOW_SERVER = `
await new Promise(resolve => {
	process.stdin.ref();
	process.once('SIGTERM', () => { process.stdin.unref(); resolve(); });
	console.log('SERVER MODULE EVALUATING');
});
console.log('SERVER MODULE EVALUATED');
export class Server {
	constructor(manifest) {}
	async init(opts) {}
	async respond(request) { return new Response('SSR', { headers: { 'content-type': 'text/html' } }); }
}
`;
		const payload = buildRuntime({ serverSource: SLOW_SERVER });
		linkPackages(payload);
		const entry = writeWrapper(payload.dir);
		const port = await freePort();
		const { proc, output, ready } = startEntry(entry, { PORT: String(port), SHUTDOWN_TIMEOUT: '5' },
			text => text.includes('SERVER MODULE EVALUATING'));

		expect(await ready, output.text).toBe(true);
		expect(output.text, 'the signal must land before the server module evaluated').not.toContain('SERVER MODULE EVALUATED');
		const exited = whenExited(proc, 20000);
		requestShutdown(proc);

		const code = await exited;
		expect(code, `the entry did not exit cleanly.\n--- server output ---\n${output.text}`).toBe(0);
		expect(output.text).toContain('SERVER MODULE EVALUATED');
		// The drain was announced once the state existed, and the boot that
		// completed underneath the signal never announced the instance ready.
		expect(output.text).toContain('Readiness now reports NOT ready (draining)');
		expect(output.text, 'a condemned boot announced itself ready').not.toContain('Ready for traffic');
		expect(output.text).toContain('Received SIGTERM, shutting down gracefully');
		expect(output.text).toContain('Shutdown complete');
	}, 60000);

	it('ends a shutdown latched during a slow init on a second signal, with status 1', async () => {
		const SLOW_INIT = `
export class Server {
	constructor(manifest) {}
	async init(opts) { console.log('INIT STARTED'); await new Promise((r) => setTimeout(r, 30000)); }
	async respond(request) { return new Response('SSR', { headers: { 'content-type': 'text/html' } }); }
}
`;
		const payload = buildRuntime({ serverSource: SLOW_INIT });
		linkPackages(payload);
		const entry = writeWrapper(payload.dir);
		const port = await freePort();
		const { proc, output } = startEntry(entry, { PORT: String(port), SHUTDOWN_TIMEOUT: '0' }, () => false);
		await waitFor(output, 'INIT STARTED');
		// The init runs while the handler module evaluates, so the first signal
		// is latched with nothing to announce yet.
		requestShutdown(proc);
		await sleep(300);
		const exited = whenExited(proc, 5000);
		requestShutdown(proc, 'SIGINT');
		expect(await exited, output.text).toBe(1);
		expect(output.text).not.toContain('Ready for traffic');
	}, 60000);

	it.each(['SIGTERM', 'SIGINT'])('ends an unbounded shutdown on a second %s with status 1, aborting the held request', async (signal) => {
		const payload = buildRuntime();
		cleanups.push(() => payload.cleanup());
		linkPackages(payload);
		const entry = writeWrapper(payload.dir, { cleanupLog: true });
		const port = await freePort();
		const { proc, output, ready } = startEntry(entry, { PORT: String(port), SHUTDOWN_TIMEOUT: '0' }, (text) => text.includes('Ready for traffic'));
		expect(await ready, 'the entry never came up: ' + output.text).toBe(true);

		// With no budget the drain waits for this request for as long as it
		// takes, so only the second signal can end the process in time.
		const held = holdRequest(port, '/api/hold?ms=30000');
		await waitFor(output, '[hold] holding');
		const first = signal === 'SIGTERM' ? 'SIGINT' : 'SIGTERM';
		requestShutdown(proc, first);
		await waitFor(output, `Received ${first}, shutting down gracefully`);
		const exited = whenExited(proc, 5000);
		requestShutdown(proc, signal);
		expect(await exited, output.text).toBe(1);
		expect(await held).toBe('reset');
		expect(output.text).toContain('[hold] aborted: The server shut down before the request finished');
		expect(output.text, 'unfinished cleanup is left behind').not.toContain('CLEANUP RAN');
		expect(output.text).not.toContain('[hold] released');
	}, 60000);

	it('ends the shutdown on two signals that land in the same turn, during the load-balancer delay', async () => {
		const payload = buildRuntime();
		cleanups.push(() => payload.cleanup());
		linkPackages(payload);
		const entry = writeWrapper(payload.dir);
		const port = await freePort();
		const { proc, output, ready } = startEntry(entry, { PORT: String(port), SHUTDOWN_TIMEOUT: '0', SHUTDOWN_DELAY_MS: '30000' }, (text) => text.includes('Ready for traffic'));
		expect(await ready, 'the entry never came up: ' + output.text).toBe(true);
		const held = holdRequest(port, '/api/hold?ms=30000');
		await waitFor(output, '[hold] holding');
		const exited = whenExited(proc, 5000);
		// One write on Windows, so both signals are emitted before the first
		// has reached the shutdown sequence.
		if (process.platform === 'win32') proc.stdin.write('shutdown\ninterrupt\n');
		else { proc.kill('SIGTERM'); proc.kill('SIGINT'); }
		expect(await exited, output.text).toBe(1);
		expect(await held).toBe('reset');
		expect(output.text).toContain('[hold] aborted: The server shut down before the request finished');
	}, 60000);

	it('bounds the hook and the cleanup listeners by ONE budget', async () => {
		// The ws shutdown hook spends 1000ms of a 2000ms budget; the cleanup
		// listener needs 1800ms more. Under one budget the listener is cut at
		// the 2000ms mark and reported; under a fresh allowance it would finish
		// at 2800ms with nothing reported.
		const payload = buildRuntime({
			replace: { WS_ENABLED: JSON.stringify(true), WS_OPTIONS: JSON.stringify(WS_OPTS) },
			wsHandlerSource: [
				'export async function shutdown() {',
				'	await new Promise((r) => setTimeout(r, 1000));',
				"	console.log('WS HOOK DONE');",
				'}',
				''
			].join('\n')
		});
		linkPackages(payload);
		const entry = writeWrapper(payload.dir, { cleanupMs: 1800 });
		const port = await freePort();
		const { proc, output, ready } = startEntry(entry, { PORT: String(port), SHUTDOWN_TIMEOUT: '2' }, (t) => t.includes('Ready for traffic'));
		expect(await ready, `server never became ready.\n--- server output ---\n${output.text}`).toBe(true);

		const t0 = Date.now();
		requestShutdown(proc);
		const code = await whenExited(proc, 20000);
		const elapsed = Date.now() - t0;

		expect(code, `the entry did not exit cleanly.\n--- server output ---\n${output.text}`).toBe(0);
		expect(output.text).toContain('WS HOOK DONE');
		// Cut at the budget, not at hook + listener.
		expect(output.text).toContain('[ADAPTER-ERR-SHUTDOWN-LISTENERS-UNSETTLED]');
		expect(output.text).toContain('was NOT clean');
		expect(elapsed).toBeGreaterThanOrEqual(1900);
		expect(elapsed, 'the listeners were handed a budget of their own').toBeLessThan(2450);
	}, 60000);
});

describe.runIf(process.platform === 'linux')('cluster process exits', () => {
	it('forces a second signal while boot is latched, even after the fleet is empty', async () => {
		const payload = buildRuntime({
			native: true,
			primaryInitSource: `
				import { setRuntimeEnv } from '../runtime.js';
				export default function init() {
					setRuntimeEnv({ timers: { set: (callback, ms, ...args) => setTimeout(callback, 30000, ...args) } }, { force: true });
				}
			`,
			serverSource: `
				process.exit(0);
				export class Server {
					async init() {}
					async respond() { return new Response('ok'); }
				}
			`
		});
		// Hold only the copied payload immediately after spawn. The signal
		// handlers, supervisor and forced shutdown under test stay production code.
		const indexPath = path.join(payload.dir, 'index.js');
		const indexSource = readFileSync(indexPath, 'utf8');
		const anchor = '\tfleet_spawned = true;';
		expect(indexSource).toContain(anchor);
		writeFileSync(indexPath, indexSource.replace(anchor,
			anchor + "\n\tconsole.log('BOOT FLEET SPAWNED');\n\tawait new Promise(() => {});"));
		linkPackages(payload);
		const { proc, output, ready } = startEntry(writeWrapper(payload.dir), {
			CLUSTER_WORKERS: '1', PORT: String(await freePort())
		}, text => text.includes('BOOT FLEET SPAWNED'));
		expect(await ready, output.text).toBe(true);
		// The only worker has really left and its delayed respawn has not fired,
		// so the forced path must exit directly instead of awaiting a last exit.
		await waitFor(output, 'exited with code 0');
		requestShutdown(proc);
		await waitFor(output, 'Primary received SIGTERM during boot');
		const exited = whenExited(proc, 10000);
		requestShutdown(proc, 'SIGINT');
		expect(await exited, output.text).toBe(1);
		expect(output.text).not.toContain('before any worker was spawned');
		expect(output.text).not.toContain('Ready for traffic');
	}, 45000);

	it('kills the process when a worker cannot act on a second stop signal and closes the forced export', async () => {
		const exportPath = path.join(tmpdir(), `saw-posture-${process.pid}-${Math.random().toString(36).slice(2)}.sock`);
		cleanups.push(() => { try { unlinkSync(exportPath); } catch { /* already closed */ } });
		const payload = buildRuntime({
			native: true,
			replace: {
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, postureExport: exportPath })
			},
			serverSource: `
				import { workerData } from 'node:worker_threads';
				export class Server {
					async init() {}
					async respond(request) {
						if (new URL(request.url).pathname !== '/hold') return new Response('ok');
						process.stdout.write('holding on ' + workerData.totalWorkers + ' workers\\n');
						setImmediate(() => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 30000));
						return new Promise(() => {});
					}
				}
			`
		});
		linkPackages(payload);
		const port = await freePort();
		const { proc, output, ready } = startEntry(writeWrapper(payload.dir), {
			CLUSTER_WORKERS: '2', PORT: String(port), SHUTDOWN_DELAY_MS: '30000'
		}, text => text.includes('Ready for traffic'));
		const exit = whenExited(proc, 30000);
		expect(await ready, output.text).toBe(true);
		await waitForPath(exportPath, true);
		const held = holdRequest(port, '/hold');
		await waitFor(output, 'holding on 2 workers');
		requestShutdown(proc);
		await waitFor(output, 'Waiting 30000ms for load balancer drain');
		expect(existsSync(exportPath), 'the delayed graceful path keeps its export').toBe(true);
		requestShutdown(proc, 'SIGINT');
		// Process death alone would close clients but leave this filesystem path
		// behind. Removal observes closePostureExport() on the forced path itself.
		await waitForPath(exportPath, false);
		expect(await exit, output.text).toBe('killed:SIGKILL');
		expect(await held).toBe('reset');
		expect(output.text).toContain('[ADAPTER-ERR-WORKER-EXIT-SIGKILL]');
	}, 45000);

	it.each([1, 2])('exhausts the restart budget with %i configured workers', async count => {
		const payload = buildRuntime({
			native: true,
			replace: { WORKERS_CONFIG: JSON.stringify({ compute: count - 1 }) },
			// Run the actual supervisor through its whole budget without
			// waiting for the exponential backoff between failed boots.
			primaryInitSource: `
				import { setRuntimeEnv } from '../runtime.js';
				export default function init() {
					setRuntimeEnv({ timers: { set: (callback, ms, ...args) => setTimeout(callback, 1, ...args) } }, { force: true });
				}
			`,
			serverSource: `
				import { workerData } from 'node:worker_threads';
				if (workerData.role === 'io') process.exit(1);
				export class Server {
					async init() {}
					async respond() { return new Response('ok'); }
				}
			`
		});
		linkPackages(payload);
		const { proc, output } = startEntry(writeWrapper(payload.dir), {
			CLUSTER_WORKERS: String(count), PORT: String(await freePort())
		}, () => false);
		const exit = await whenExited(proc, 60000);
		expect(output.text).toContain('[ADAPTER-ERR-WORKER-RESTART-LIMIT]');
		expect(exit, output.text).toBe(count === 1 ? 1 : 'killed:SIGKILL');
	}, 70000);
});
