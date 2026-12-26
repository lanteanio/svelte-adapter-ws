import { once } from 'node:events';
import { execFileSync } from 'node:child_process';
import { connect, Socket } from 'node:net';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { settleEscapedRequest } from '../src/runtime/handler/http-helpers.js';

const options = {
	replace: {
		WS_ENABLED: 'true',
		WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', authPathRequireOrigin: false, adminAuthAcknowledged: true }),
		BODY_LIMIT_RULES: JSON.stringify([{ path: '/__realtime/upload', bytes: 4 }])
	},
	wsHandlerSource: [
		'export function admin() { throw new Error("admin failure"); }',
		'export function authenticate() { throw new Error("auth failure"); }'
	].join('\n')
};

it('closes and releases an escaped handler before a test assertion throws', () => {
	const order = [];
	const res = { destroy() { order.push('destroy'); } };
	expect(() => settleEscapedRequest(res, { aborted: false }, 'test.request-escaped', new Error(), () => {
		order.push('done');
	})).toThrow('adapter-ws assert: test.request-escaped');
	expect(order).toEqual(['destroy', 'done']);
});

it('records escapes on every built handler chain even if its 500 writer throws', () => {
	const payload = buildRuntime({ ...options, serverSource: 'export class Server { async init() {} async respond() { throw new Error("page failure"); } }' });
	try {
		// In production assertions report and continue. A separate process
		// keeps the test runner's assertion mode and module cache untouched.
		const env = { ...process.env, NODE_ENV: 'production' };
		delete env.VITEST;
		const code = [
			"import { server, start, shutdown } from './handler.js';",
			"import { readAssertionCounts } from './utils/assertions.js';",
			"await start('127.0.0.1', 0);",
			"try {",
			"  for (const path of ['/__ws/auth', '/__realtime/status', '/page']) {",
			"    server.prependOnceListener('request', (req, res) => { res.end = () => { throw new Error('writer failed'); }; });",
			"    const url = 'http://127.0.0.1:' + server.address().port + path;",
			"    const answer = await fetch(url, { method: 'POST', signal: AbortSignal.timeout(3000) }).catch(error => error);",
			"    if (answer.cause?.code !== 'UND_ERR_SOCKET') throw answer;",
			"  }",
			"  console.log(JSON.stringify(Object.fromEntries(readAssertionCounts())));",
			"} finally { await shutdown({ timeoutMs: 2000 }); }"
		].join('\n');
		const output = execFileSync(process.execPath, ['--input-type=module', '-e', code], {
			env, cwd: payload.dir, encoding: 'utf8', timeout: 15000, stdio: 'pipe'
		});
		expect(output).toContain('"authenticate.request-escaped":1');
		expect(output).toContain('"admin.request-escaped":1');
		expect(output).toContain('"ssr.request-escaped":1');
	} finally { payload.cleanup(); }
}, 20000);

it.each([
	['TRACK / HTTP/1.1\r\nHost: localhost\r\n', 60000],
	['POST /__realtime/upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nx', 10000]
])('bounds an unfinished request with an unreferenced timer for %s', async (head, delay) => {
	const payload = buildRuntime(options);
	let runtime, client, reset, deadline;
	try {
		runtime = await bootRuntime(payload);
		const timers = await import(pathToFileURL(join(payload.dir, 'runtime.js')).href);
		reset = timers.resetRuntimeEnv;
		const native = timers.getRuntimeEnv().timers;
		timers.setRuntimeEnv({ timers: {
			set(callback, ms, ...args) {
				const handle = native.set(callback, ms, ...args);
				if (ms === delay) deadline = { handle, fire: () => callback(...args) };
				return handle;
			}
		} });
		const track = head.startsWith('TRACK');
		client = track ? new Socket() : connect(runtime.port, '127.0.0.1');
		const closed = once(client, 'close');
		let answer = '';
		client.on('data', chunk => { answer += chunk; });
		if (track) {
			// Exercise the parser-error listener directly. The cleartext
			// request-head reader normally buffers incomplete headers first.
			runtime.handler.server.emit('clientError', { code: 'HPE_INVALID_METHOD', rawPacket: Buffer.from(head) }, client);
		} else client.write(head);
		await expect.poll(() => deadline?.handle.hasRef()).toBe(false);
		if (delay === 10000) await expect.poll(() => answer).toMatch(/^HTTP\/1\.1 413/);
		deadline.fire();
		await closed;
	} finally {
		if (deadline) clearTimeout(deadline.handle);
		reset?.();
		client?.destroy();
		await runtime?.close();
		payload.cleanup();
	}
}, 20000);
