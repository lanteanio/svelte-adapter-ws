import fs, { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { execFile, spawnSync } from 'node:child_process';
import { EventEmitter } from 'node:events';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { afterEach, expect, it, vi } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const run = promisify(execFile);
const fixtures = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
const cleanup = [];
afterEach(async () => { for (const close of cleanup.splice(0).reverse()) await close(); });

function certificateFiles() {
	const dir = mkdtempSync(path.join(tmpdir(), 'saw-tls-paths-'));
	cleanup.push(() => rmSync(dir, { recursive: true, force: true }));
	const certDir = path.join(dir, 'certificates');
	const keyDir = path.join(dir, 'private-keys');
	mkdirSync(certDir); mkdirSync(keyDir);
	const cert = path.join(certDir, 'server,active.pem');
	const key = path.join(keyDir, 'server,active.key');
	copyFileSync(path.join(fixtures, 'localhost.crt'), cert);
	copyFileSync(path.join(fixtures, 'localhost.key'), key);
	return { dir, certDir, keyDir, cert, key };
}

it.each([
	['SSL_CERT', 'missing', 'ENOENT'],
	['SSL_KEY', 'missing', 'ENOENT'],
	['SSL_CERT', 'invalid', 'PEM certificate'],
	['SSL_KEY', 'invalid', 'PEM private key'],
	['SSL_KEY', 'mismatch', 'does not match']
])('rejects %s (%s) before constructing a listener', (name, problem, reason) => {
	const files = certificateFiles();
	const prefix = 'SAW_DIAGNOSTIC_';
	const payload = buildRuntime({ replace: { ENV_PREFIX: JSON.stringify(prefix) } });
	cleanup.push(() => payload.cleanup());
	const file = problem === 'mismatch' ? path.join(fixtures, 'sni.key') : path.join(files.dir, problem + '.pem');
	if (problem === 'invalid') writeFileSync(file, 'invalid-file-content-never-log');
	for (const workers of ['', '2']) {
		const result = spawnSync(process.execPath, [path.join(payload.dir, 'index.js')], {
			cwd: payload.dir, windowsHide: true, timeout: 15000, encoding: 'utf8',
			env: {
				...process.env, [prefix + 'HOST']: '127.0.0.1', [prefix + 'PORT']: '43001',
				[prefix + 'CLUSTER_WORKERS']: workers, [prefix + 'CLUSTER_MODE']: 'reuseport',
				[prefix + 'SSL_CERT']: files.cert, [prefix + 'SSL_KEY']: files.key, [prefix + name]: file
			}
		});
		expect(result.error).toBeUndefined();
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('ADAPTER-ERR-TLS-FILES');
		expect(result.stderr).toContain(prefix + name);
		expect(result.stderr).toContain(JSON.stringify(file));
		expect(result.stderr).toContain(reason);
		expect(result.stderr).not.toMatch(/invalid-file-content-never-log|BEGIN (?:CERTIFICATE|PRIVATE KEY)|App construction failed|at .*config\.js/);
		expect(result.stdout).not.toContain('Listening on');
	}
}, 35000);

it('the primary reads literal comma-containing certificate paths and watches its directory and parent', async () => {
	const files = certificateFiles();
	const payload = buildRuntime();
	cleanup.push(() => payload.cleanup());
	const runner = path.join(payload.dir, 'primary-tls-probe.mjs');
	// The primary runs unchanged. Worker transport and fs.watch are observable
	// seams, so this test also runs where reuseport itself is unavailable.
	writeFileSync(runner, `
	import { createRequire, syncBuiltinESMExports } from 'node:module';
	import { EventEmitter } from 'node:events';
	const require = createRequire(import.meta.url);
	const fs = require('node:fs');
	const threads = require('node:worker_threads');
	const reads = [], watches = [], messages = [];
	const cert = ${JSON.stringify(files.cert)};
	const originalRead = fs.readFileSync;
	for (const name of ['readFileSync', 'openSync']) {
		const original = fs[name];
		fs[name] = function(file, ...args) {
			if (file === cert && args[0] !== 'w') reads.push(file);
			return original.call(this, file, ...args);
		};
	}
	fs.watch = (dir, options, changed) => {
		const watcher = new EventEmitter(); watcher.close = () => {};
		watches.push({ dir, changed }); return watcher;
	};
	threads.Worker = class extends EventEmitter {
		constructor() { super(); this.threadId = 1; }
		postMessage(message) {
			messages.push(message.type);
			if (message.type === 'tls-reload') {
				console.log('TLS_PRIMARY_PROBE ' + JSON.stringify({ reads, watches: watches.map(w => w.dir), messages }));
				process.exit(0);
			}
		}
		terminate() { return Promise.resolve(0); }
	};
	Object.defineProperty(process, 'platform', { value: 'linux' });
	syncBuiltinESMExports();
	await import('./index.js');
	fs.writeFileSync(cert, originalRead(${JSON.stringify(path.join(fixtures, 'sni.crt'))}));
	for (const watcher of watches) watcher.changed('change', 'server,active.pem');
	setTimeout(() => { console.error('No renewal broadcast'); process.exit(2); }, 1000);
	`);
	const env = { ...process.env, CLUSTER_WORKERS: '1', CLUSTER_MODE: 'reuseport', PORT: '43001',
		SSL_CERT: files.cert, SSL_KEY: files.key, SSL_WATCH: '1', SSL_RELOAD_DEBOUNCE_MS: '0', SSL_SNI_HOSTS: ' Alias.Example ' };
	delete env.VITEST; delete env.NOTIFY_SOCKET;
	const { stdout, stderr } = await run(process.execPath, [runner], { env, timeout: 10000 });
	const line = stdout.split(/\r?\n/).find(line => line.startsWith('TLS_PRIMARY_PROBE '));
	expect(line, stdout + stderr).toBeDefined();
	const observed = JSON.parse(line.slice('TLS_PRIMARY_PROBE '.length));
	// Pair validation, boot identity and the renewal each read the certificate.
	expect(observed.reads).toEqual([files.cert, files.cert, files.cert]);
	expect(observed.watches).toEqual([files.dir, files.certDir]);
	expect(observed.messages.filter(type => type === 'tls-reload')).toHaveLength(1);
	expect(stdout.match(/\[svelte-adapter-ws\/runtime\.tls\] primary watching /g)).toHaveLength(1);
	expect(stderr).not.toMatch(/ADAPTER-ERR-TLS-PRIMARY-(?:BOOT|RELOAD)-READ/);
});

it('single-process TLS watches the certificate directory when its key is elsewhere', async () => {
	const files = certificateFiles();
	const watched = new Map();
	const watch = vi.spyOn(fs, 'watch').mockImplementation(dir => {
		const watcher = new EventEmitter();
		watcher.close = vi.fn();
		watched.set(String(dir), watcher);
		return watcher;
	});
	cleanup.push(() => watch.mockRestore());
	const prefix = 'TLS_DIRECTORY_SCOPE_';
	for (const [name, value] of Object.entries({ SSL_CERT: files.cert, SSL_KEY: files.key, SSL_WATCH: '1' })) process.env[prefix + name] = value;
	cleanup.push(() => { for (const name of ['SSL_CERT', 'SSL_KEY', 'SSL_WATCH']) delete process.env[prefix + name]; });
	const payload = buildRuntime({ replace: { ENV_PREFIX: JSON.stringify(prefix) } });
	cleanup.push(() => payload.cleanup());
	const runtime = await bootRuntime(payload);
	cleanup.push(() => runtime.close());
	expect([...watched.keys()]).toEqual([files.dir, files.certDir]);
	expect(runtime.handler.tlsReloadState().watching).toBe(true);
	await runtime.close();
	for (const watcher of watched.values()) expect(watcher.close).toHaveBeenCalledTimes(1);
});
it('single-process TLS reads a replacement certificate once and reports the lost watch', async () => {
	const files = certificateFiles();
	const prefix = 'TLS_DIRECTORY_REPLACEMENT_';
	const env = { SSL_CERT: files.cert, SSL_KEY: files.key, SSL_WATCH: '1', SSL_RELOAD_DEBOUNCE_MS: '20' };
	for (const [name, value] of Object.entries(env)) process.env[prefix + name] = value;
	cleanup.push(() => { for (const name of Object.keys(env)) delete process.env[prefix + name]; });
	const payload = buildRuntime({ replace: { ENV_PREFIX: JSON.stringify(prefix) } });
	cleanup.push(() => payload.cleanup());
	const runtime = await bootRuntime(payload);
	cleanup.push(() => runtime.close());
	expect(runtime.handler.tlsReloadState().watching).toBe(true);

	rmSync(files.certDir, { recursive: true, force: true });
	mkdirSync(files.certDir);
	copyFileSync(path.join(fixtures, 'sni.key'), files.key);
	copyFileSync(path.join(fixtures, 'sni.crt'), files.cert);

	await expect.poll(() => runtime.handler.tlsReloadState(), { timeout: 5000 }).toMatchObject({
		watching: false,
		degraded: 'the certificate directory watch stopped, so a renewal is noticed only by the check of the files every minute',
		generation: 1
	});
});
