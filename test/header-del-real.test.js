import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { rawConversation } from './helpers/raw-http.js';
import { createTestServer } from '../src/testing.js';

const prefix = 'HEADER_DEL_TEST_';
const certs = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
const inspect = request => Response.json({ value: request.headers.get('x-probe') === 'connection' ? request.headers.get('connection') : request.headers.get('x-probe'), cookie: request.headers.get('cookie') });
function request(target, headers) {
	return Buffer.from('GET ' + target + ' HTTP/1.1\r\nHost: localhost\r\n' + headers.join('\r\n') + '\r\n\r\n', 'latin1');
}
describe.each(['runtime', 'tls', 'mirror'])('DEL header values on %s', surface => {
	let payload, runtime;
	const secure = surface === 'tls';
	beforeAll(async () => {
		if (surface === 'mirror') { runtime = await createTestServer({ handler: { admin: inspect } }); return; }
		if (secure) Object.assign(process.env, {
			[prefix + 'SSL_CERT']: path.join(certs, 'localhost.crt'),
			[prefix + 'SSL_KEY']: path.join(certs, 'localhost.key'), [prefix + 'SSL_WATCH']: '0'
		});
		payload = buildRuntime({
			replace: { ENV_PREFIX: JSON.stringify(prefix), WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', adminAuthAcknowledged: true, upgradeRateLimit: 0 }) },
			serverSource: 'export class Server { async init() {} async respond(request) { return Response.json({value:request.headers.get("x-probe") === "connection" ? request.headers.get("connection") : request.headers.get("x-probe"),cookie:request.headers.get("cookie")}); } }',
			wsHandlerSource: 'export function admin(request) { return Response.json({value:request.headers.get("x-probe") === "connection" ? request.headers.get("connection") : request.headers.get("x-probe"),cookie:request.headers.get("cookie")}); }'
		});
		runtime = await bootRuntime(payload);
	}, 60000);
	afterAll(async () => {
		await runtime?.close(); payload?.cleanup();
		for (const name of ['SSL_CERT', 'SSL_KEY', 'SSL_WATCH']) delete process.env[prefix + name];
	});
	it.each(['X-Probe: a\x7fb', 'X-Probe: a\x7f\x00b', 'X-Probe: a\x7f\x01b', 'X-Probe: a\x7f\x1fb', 'X-\x7fProbe: value', 'Content-Length: 0\x7f', 'X-Probe: a\x7f\r\n continuation'])('still refuses invalid header %j', async header => {
		const result = await rawConversation(runtime.port, [[0, request('/__realtime/inspect', [header])]], { secure, wait: 1000 });
		expect(result.raw).toMatch(/^HTTP\/1\.1 400(?: |\r\n)/);
		expect(result.closed).toBe(true);
	});
});