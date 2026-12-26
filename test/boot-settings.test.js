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
		replace: { ENV_PREFIX: JSON.stringify(prefix), WS_ENABLED: 'false' }
	});
});
afterAll(() => payload?.cleanup());

function run(args, settings) {
	const env = { ...process.env };
	for (const key of Object.keys(env)) if (key.startsWith(prefix)) delete env[key];
	delete env.NOTIFY_SOCKET;
	for (const [name, value] of Object.entries(settings)) env[prefix + name] = value;
	const result = spawnSync(process.execPath, args, {
		cwd: payload.dir, env, encoding: 'utf8', windowsHide: true, timeout: 15000
	});
	expect(result.error).toBeUndefined();
	return { status: result.status, output: result.stdout + result.stderr };
}

it.each([
	['empty settings', '', '', '', 5000],
	['default flag words and a duration', 'false', 'true', '12ms', 12]
])('serves HTTP with %s', (_, off, on, delay, ms) => {
	const { status, output } = run(['--input-type=module', '--eval', `
		import { start, server, shutdown } from './handler.js';
		import { readBootSettings } from './env.js';
		await start('127.0.0.1', 0);
		try {
			const res = await fetch('http://127.0.0.1:' + server.address().port + '/healthz');
			console.log('result=' + JSON.stringify([res.status, await res.text(), readBootSettings()]));
		} finally {
			await shutdown({ timeoutMs: 2000 });
		}
	`], {
		PROXY_PROTOCOL: off, WS_DEBUG: off, RESTART_ON_STATE_DIVERGENCE: off,
		SSL_WATCH: on, RECONNECT_DISPERSAL_MS: delay
	});
	expect(status, output).toBe(0);
	expect(JSON.parse(output.match(/^result=(.*)$/m)[1])).toEqual([200, 'OK', {
		proxyProtocol: false, wsDebug: false, restartOnStateDivergence: false,
		sslWatch: true, reconnectDispersalMs: ms
	}]);
}, 20000);

it('reads numeric flags and safe nonnegative decimal prefixes', async () => {
	const { readBootSettings } = await import(pathToFileURL(join(payload.dir, 'env.js')).href);
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	try {
		const window = prefix + 'RECONNECT_DISPERSAL_MS';
		for (const name of flags) vi.stubEnv(prefix + name, undefined);
		vi.stubEnv(window, undefined);
		const defaults = {
			proxyProtocol: false, wsDebug: false, restartOnStateDivergence: false,
			sslWatch: true, reconnectDispersalMs: 5000
		};
		expect(readBootSettings()).toEqual(defaults);
		for (const name of flags) {
			// Anything else keeps the default, with a warning.
			for (const invalid of [' ', '0 ', '01', '2', 'true', 'false']) {
				vi.stubEnv(prefix + name, invalid);
				expect(readBootSettings()).toEqual(defaults);
			}
			expect(warn.mock.calls.some(([line]) => line.includes(prefix + name)), name).toBe(true);
			vi.stubEnv(prefix + name, undefined);
		}
		for (const name of flags) {
			vi.stubEnv(prefix + name, name === 'SSL_WATCH' ? '0' : '1');
		}
		vi.stubEnv(window, '0');
		expect(readBootSettings()).toEqual({
			proxyProtocol: true, wsDebug: true, restartOnStateDivergence: true,
			sslWatch: false, reconnectDispersalMs: 0
		});
		vi.stubEnv(window, '9007199254740991');
		expect(readBootSettings().reconnectDispersalMs).toBe(Number.MAX_SAFE_INTEGER);
		for (const [value, ms] of [['1.5', 1], ['12ms', 12], ['0x10', 0], ['1e2', 1], [' 1', 1], ['+12', 12]]) {
			vi.stubEnv(window, value);
			expect(readBootSettings().reconnectDispersalMs).toBe(ms);
		}
		for (const invalid of [' ', 'abc', '-1']) {
			vi.stubEnv(window, invalid);
			expect(readBootSettings().reconnectDispersalMs).toBe(5000);
		}
	} finally {
		warn.mockRestore();
		vi.unstubAllEnvs();
	}
});
