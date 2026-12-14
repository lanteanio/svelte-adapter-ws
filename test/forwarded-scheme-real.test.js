import { afterAll, beforeAll, expect, it } from 'vitest';
import { request } from 'node:http';
import { rawUpgrade, startRealRuntime } from './helpers/real-runtime.js';

let server;
beforeAll(async () => {
	server = await startRealRuntime({ variant: 'originproxy', env: {
		ORIGIN: undefined, HOST_HEADER: 'x-forwarded-host', PROTOCOL_HEADER: 'x-forwarded-proto'
	} });
}, 400000);
afterAll(async () => { await server?.stop(); });

/** @param {string} method @param {string} path @param {Record<string, string>} headers */
function status(method, path, headers) {
	return new Promise((resolve, reject) => {
		const req = request(server.httpUrl + path, { method, headers }, (response) => {
			response.resume();
			response.on('end', () => resolve(response.statusCode));
			response.on('error', reject);
		});
		req.setTimeout(5000, () => req.destroy(new Error('response timed out')));
		req.on('error', reject);
		req.end();
	});
}

it.each(['ftp', 'WSS', 'HTTPS:', 'HTTPS, HTTP', 'httpsx'])(
	'refuses scheme %j from the proxy on pages, the auth POST and the upgrade', async (claimed) => {
		const headers = { 'x-forwarded-host': 'app.example', 'x-forwarded-proto': claimed };
		expect(await status('GET', '/', headers)).toBe(400);
		// Same-origin by fetch metadata, so the scheme itself is what is refused.
		const auth = { ...headers, 'content-length': '0', 'sec-fetch-site': 'same-origin' };
		expect(await status('POST', '/__ws/auth', auth)).toBe(400);
		for (const origin of ['https://app.example', 'http://app.example']) {
			expect(await status('POST', '/__ws/auth', { ...auth, origin })).toBe(403);
			expect((await rawUpgrade(server.port, { ...headers, origin })).status).toBe('403');
		}
	});
