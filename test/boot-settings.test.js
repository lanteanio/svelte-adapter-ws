import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

const prefix = 'TEST_STARTUP_';
const flags = ['PROXY_PROTOCOL', 'WS_DEBUG', 'RESTART_ON_STATE_DIVERGENCE', 'SSL_WATCH'];
let payload;

beforeAll(() => {
	payload = buildRuntime({
		replace: { ENV_PREFIX: JSON.stringify(prefix), WS_ENABLED: 'false' },
		primaryInitSource: `export default function init({ env }) {
			console.log('entered primaryInit');
			env.TEST_STARTUP_PROXY_PROTOCOL = 'true';
		}`
	});
});
afterAll(() => payload?.cleanup());

function run(entry, settings) {
	const env = { ...process.env };
	for (const key of Object.keys(env)) if (key.startsWith(prefix)) delete env[key];
	delete env.NOTIFY_SOCKET;
	for (const [name, value] of Object.entries(settings)) env[prefix + name] = value;
	const result = spawnSync(process.execPath, [entry], {
		cwd: payload.dir, env, encoding: 'utf8', windowsHide: true, timeout: 15000
	});
	expect(result.error).toBeUndefined();
	return { status: result.status, output: result.stdout + result.stderr };
}

it.each([
	['PROXY_PROTOCOL', 'true'], ['WS_DEBUG', 'yes'], ['RESTART_ON_STATE_DIVERGENCE', ''],
	['SSL_WATCH', 'maybe'], ['RECONNECT_DISPERSAL_MS', '12ms']
])('refuses malformed %s in the entry and the HTTP-only handler before listening', (name, value) => {
	for (const entry of ['index.js', 'handler.js']) {
		const { status, output } = run(entry, { [name]: value, PORT: '0' });
		expect(status, output).toBe(1);
		expect(output).toContain(prefix + name + ' must be');
		expect(output).not.toContain('Listening on');
	}
}, 35000);

it('uses exact flags and nonnegative safe decimal windows with defaults only when absent', async () => {
	const { readBootSettings } = await import(pathToFileURL(join(payload.dir, 'env.js')).href);
	try {
		const window = prefix + 'RECONNECT_DISPERSAL_MS';
		for (const name of flags) vi.stubEnv(prefix + name, undefined);
		vi.stubEnv(window, undefined);
		expect(readBootSettings()).toEqual({
			proxyProtocol: false, wsDebug: false, restartOnStateDivergence: false,
			sslWatch: true, reconnectDispersalMs: 5000
		});
		for (const name of flags) {
			for (const invalid of ['', ' ', '0 ', '01', '2']) {
				vi.stubEnv(prefix + name, invalid);
				expect(readBootSettings).toThrow(prefix + name);
			}
			vi.stubEnv(prefix + name, name === 'SSL_WATCH' ? '0' : '1');
		}
		vi.stubEnv(window, '0');
		expect(readBootSettings()).toEqual({
			proxyProtocol: true, wsDebug: true, restartOnStateDivergence: true,
			sslWatch: false, reconnectDispersalMs: 0
		});
		vi.stubEnv(window, '9007199254740991');
		expect(readBootSettings().reconnectDispersalMs).toBe(Number.MAX_SAFE_INTEGER);
		for (const invalid of ['', '-1', '1.5', '12ms', '0x10', '1e2', ' 1', '9007199254740992']) {
			vi.stubEnv(window, invalid);
			expect(readBootSettings).toThrow(window);
		}
	} finally {
		vi.unstubAllEnvs();
	}
});

it.runIf(process.platform === 'linux')('validates the environment again after primaryInit', () => {
	const { status, output } = run('index.js', {
		CLUSTER_WORKERS: '2', CLUSTER_MODE: 'reuseport', PORT: '43210', PROXY_PROTOCOL: '0'
	});
	expect(status, output).toBe(1);
	expect(output).toContain('entered primaryInit');
	expect(output).toContain(prefix + 'PROXY_PROTOCOL must be');
	expect(output).not.toContain('Listening on');
}, 20000);
