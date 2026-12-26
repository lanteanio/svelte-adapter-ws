// A second stop signal ends the built server at once. It closes the connections
// before that: Windows resets a socket that is open when the process ends, and an
// answer that the client has not read yet is lost. Other systems still deliver it, so
// this looks at the call. Windows delivers no signal to a child, so there the child
// emits the event on itself.
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';
import { buildFixtureOnce } from './helpers/fixture-build.js';
import { EVAL_TIME_ENV, freePort } from './helpers/real-runtime.js';

const entry = fileURLToPath(new URL('./fixture/build/index.js', import.meta.url));
const preload = 'data:text/javascript,' + encodeURIComponent(`
	import { writeSync } from 'node:fs';
	import { Server } from 'node:http';
	const close = Server.prototype.closeAllConnections;
	Server.prototype.closeAllConnections = function () { close.call(this); writeSync(1, '@closed\\n'); };
	process.on('exit', () => writeSync(1, '@exit\\n'));
	process.stdin.on('data', (name) => process.emit(String(name))).unref();
`);

it('a second stop signal closes the connections before the process ends', async () => {
	expect(buildFixtureOnce('default')).toBe(true);
	const port = await freePort();
	const env = { ...process.env };
	for (const key of EVAL_TIME_ENV) delete env[key];
	const child = spawn(process.execPath, ['--import', preload, entry], {
		env: { ...env, HOST: '127.0.0.1', PORT: String(port), SHUTDOWN_DELAY_MS: '30000', SHUTDOWN_TIMEOUT: '0' }
	});
	const exited = once(child, 'exit');
	let output = '';
	for (const stream of [child.stdout, child.stderr]) stream.on('data', (chunk) => { output += chunk; });
	const signal = (name) => { if (process.platform === 'win32') child.stdin.write(name); else child.kill(name); };
	const steps = () => [...output.matchAll(/^@(.+)$/gm)].map((match) => match[1]);
	try {
		await expect.poll(() => fetch(`http://127.0.0.1:${port}/readyz`).then((answer) => answer.ok, () => false), { timeout: 30000 }).toBe(true);
		signal('SIGTERM');
		await expect.poll(() => output, { timeout: 10000 }).toContain('Waiting 30000ms');
		expect(steps()).toEqual([]);
		signal('SIGINT');
		expect((await exited)[0], output).toBe(1);
		expect(steps()).toEqual(['closed', 'exit']);
	} finally {
		child.kill('SIGKILL');
		await exited;
	}
}, 460000);
