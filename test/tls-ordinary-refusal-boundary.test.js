import { readFileSync } from 'node:fs';
import { Agent, request } from 'node:https';
import { fileURLToPath } from 'node:url';
import { expect, it, vi } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const cert = new URL('./fixtures/tls/localhost.crt', import.meta.url);
const key = new URL('./fixtures/tls/localhost.key', import.meta.url);

function send(agent, port, path, body) {
	return new Promise((resolve, reject) => {
		const req = request({
			agent, hostname: '127.0.0.1', servername: 'localhost', port, path,
			method: body ? 'POST' : 'GET',
			headers: body ? { 'content-length': Buffer.byteLength(body) } : undefined
		}, (res) => {
			let text = '';
			res.setEncoding('utf8');
			res.on('data', (chunk) => { text += chunk; });
			res.once('error', reject);
			res.once('end', () => resolve({ status: res.statusCode, text, reused: req.reusedSocket }));
		});
		req.once('error', reject);
		req.end(body);
	});
}

it('answers the successful and body-limit requests separately on one TLS connection', async () => {
	const prefix = 'TLS_REFUSAL_BOUNDARY_';
	const agent = new Agent({ keepAlive: true, maxSockets: 1, ca: readFileSync(cert) });
	const payload = buildRuntime({
		replace: { ENV_PREFIX: JSON.stringify(prefix) },
		serverSource: `export class Server {
			async init() {}
			async respond(request) { return new Response('handled ' + new URL(request.url).pathname); }
		}`
	});
	vi.stubEnv(prefix + 'SSL_CERT', fileURLToPath(cert));
	vi.stubEnv(prefix + 'SSL_KEY', fileURLToPath(key));
	vi.stubEnv(prefix + 'SSL_WATCH', '0');
	vi.stubEnv(prefix + 'BODY_SIZE_LIMIT', '16');
	let runtime;
	try {
		runtime = await bootRuntime(payload);
		const accepted = await send(agent, runtime.port, '/accepted');
		expect(accepted).toEqual({ status: 200, text: 'handled /accepted', reused: false });
		const refused = await send(agent, runtime.port, '/refused', 'x'.repeat(32));
		expect(refused.reused).toBe(true);
		expect(refused.status).toBe(413);
		expect(refused.text).not.toContain('handled /refused');
	} finally {
		agent.destroy();
		try { await runtime?.close(); }
		finally {
			payload.cleanup();
			vi.unstubAllEnvs();
		}
	}
});
