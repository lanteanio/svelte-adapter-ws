import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { request } from 'node:http';
import { variantOut } from './fixture/variants.js';
import { hasUWS, rawUpgrade, startRealRuntime } from './helpers/real-runtime.js';
import { requestWire } from './helpers/canonical-http-wire.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const describeUWS = hasUWS ? describe : describe.skip;

describeUWS('TRUSTED_PROXIES gates HOST_HEADER, PROTOCOL_HEADER, and PORT_HEADER on the built runtime', () => {
	let server;

	beforeAll(async () => {
		server = await startRealRuntime({
			variant: 'originproxy',
			env: {
				ORIGIN: undefined,
				HOST_HEADER: 'x-forwarded-host',
				PORT_HEADER: 'x-forwarded-port',
				PROTOCOL_HEADER: 'x-forwarded-proto',
				// Localhost (127.0.0.1) is intentionally NOT listed so direct test
				// connections exercise the untrusted-peer path.
				TRUSTED_PROXIES: '192.0.2.1'
			}
		});
	}, 400000);

	afterAll(async () => {
		await server?.stop();
	});

	function postPath(path, headers, body = '') {
		return new Promise((resolve, reject) => {
			const payload = Buffer.from(body);
			const req = request(server.httpUrl + path, {
				method: 'POST',
				headers: {
					...headers,
					'content-length': String(payload.byteLength)
				}
			}, (response) => {
				let text = '';
				response.on('data', (chunk) => { text += chunk; });
				response.on('end', () => resolve({ status: response.statusCode, body: text }));
				response.on('error', reject);
			});
			req.setTimeout(5000, () => req.destroy(new Error('request timed out')));
			req.on('error', reject);
			req.end(payload);
		});
	}

	it('blocks SSR CSRF bypass via forged HOST_HEADER / PROTOCOL_HEADER / PORT_HEADER from an untrusted peer', async () => {
		const forged = await postPath('/ssr-echo', {
			'content-type': 'application/x-www-form-urlencoded',
			origin: 'https://evil.example:8443',
			'x-forwarded-host': 'evil.example',
			'x-forwarded-proto': 'https',
			'x-forwarded-port': '8443'
		}, 'a=1');
		expect(forged.status).toBe(403);

		// A legitimate same-origin request matching the direct Host succeeds even
		// when spoofed forwarding headers are attached.
		const directOrigin = new URL(server.httpUrl).origin;
		const legitimate = await postPath('/ssr-echo', {
			'content-type': 'application/x-www-form-urlencoded',
			origin: directOrigin,
			'x-forwarded-host': 'evil.example',
			'x-forwarded-proto': 'https',
			'x-forwarded-port': '8443'
		}, 'a=1');
		expect(legitimate.status).toBe(200);
		expect(legitimate.body).toBe('a=1');
	});

	it('ignores malformed spoofed forwarding headers on SSR from an untrusted peer', async () => {
		const response = await fetch(server.httpUrl + '/', {
			headers: {
				'x-forwarded-host': 'evil.example/bad?',
				'x-forwarded-proto': 'javascript',
				'x-forwarded-port': 'not-a-port'
			}
		});
		expect(response.status).toBe(200);
		expect(await response.text()).toContain('hello from ssr');
	});

	it('blocks WebSocket upgrade Origin bypass via forged proxy headers from an untrusted peer', async () => {
		const spoofed = await rawUpgrade(server.port, {
			'x-forwarded-host': 'evil.example',
			'x-forwarded-proto': 'https',
			'x-forwarded-port': '8443',
			origin: 'https://evil.example:8443'
		});
		expect(spoofed.status).toBe('403');

		const directOrigin = `http://127.0.0.1:${server.port}`;
		const legitimate = await rawUpgrade(server.port, {
			'x-forwarded-host': 'evil.example',
			'x-forwarded-proto': 'https',
			'x-forwarded-port': '8443',
			origin: directOrigin
		});
		expect(legitimate.status).toBe('101');
	});

	it('blocks /__ws/auth Origin bypass and keeps request.url unpoisoned for an untrusted peer', async () => {
		const spoofed = await postPath('/__ws/auth', {
			'x-auth-echo': '1',
			'x-forwarded-host': 'evil.example',
			'x-forwarded-proto': 'https',
			'x-forwarded-port': '8443',
			origin: 'https://evil.example:8443',
			'x-requested-with': 'XMLHttpRequest'
		});
		expect(spoofed.status).toBe(403);

		const directOrigin = new URL(server.httpUrl).origin;
		const legitimate = await postPath('/__ws/auth', {
			'x-auth-echo': '1',
			'x-forwarded-host': 'evil.example',
			'x-forwarded-proto': 'https',
			'x-forwarded-port': '8443',
			origin: directOrigin
		});
		expect(legitimate.status).toBe(200);
		expect(new URL(JSON.parse(legitimate.body).requestUrl).origin).toBe(directOrigin);
	});

	it('gates get_origin and isTrustedProxyPeer on both direct and PROXY-protocol hops', async () => {
		const built = new URL('./fixture/' + variantOut('originproxy') + '/handler/', import.meta.url);
		const { get_origin, isTrustedProxyPeer } = await import(new URL('config.js', built).href);
		const headers = {
			host: 'internal:3000',
			'x-forwarded-host': 'public.example',
			'x-forwarded-proto': 'https',
			'x-forwarded-port': '8443'
		};

		expect(isTrustedProxyPeer('192.0.2.1')).toBe(true);
		expect(isTrustedProxyPeer('::ffff:192.0.2.1')).toBe(true);
		expect(isTrustedProxyPeer('127.0.0.1')).toBe(false);
		expect(isTrustedProxyPeer('192.0.2.1', '203.0.113.9')).toBe(false);
		expect(isTrustedProxyPeer('192.0.2.1', '192.0.2.1')).toBe(true);

		expect(get_origin(headers, true)).toBe('https://public.example:8443');
		expect(get_origin(headers, false)).toBe('http://internal:3000');
		// Omitting directPeerTrusted keeps the backward-compatible default (true).
		expect(get_origin(headers)).toBe('https://public.example:8443');
	});
});

describeUWS('TRUSTED_PROXIES gates forwarding headers on the /__realtime/* admin route', () => {
	let adminServer;

	beforeAll(async () => {
		adminServer = await startRealRuntime({
			variant: 'hookcrashproxy',
			env: {
				ORIGIN: undefined,
				HOST_HEADER: 'x-forwarded-host',
				PORT_HEADER: 'x-forwarded-port',
				PROTOCOL_HEADER: 'x-forwarded-proto',
				TRUSTED_PROXIES: '192.0.2.1'
			}
		});
	}, 400000);

	afterAll(async () => {
		await adminServer?.stop();
	});

	it('ignores spoofed and malformed forwarding headers on /__realtime/* from an unlisted peer', async () => {
		// Malformed forwarding headers from an untrusted peer are ignored rather than answering 400.
		const ignoredMalformed = await requestWire(adminServer.port, '/__realtime/probe', {
			host: `127.0.0.1:${adminServer.port}`,
			headers: [
				['X-Forwarded-Host', 'evil.example/bad?'],
				['X-Forwarded-Proto', 'javascript'],
				['X-Forwarded-Port', 'not-a-port']
			]
		});
		expect(ignoredMalformed.status).toBe(200);
		expect(JSON.parse(ignoredMalformed.body)).toEqual({ ok: true, path: '/__realtime/probe' });

		// A valid X-Forwarded-Host from an untrusted peer cannot override a malformed Host header.
		const badDirectHost = await requestWire(adminServer.port, '/__realtime/probe', {
			host: 'bad/host',
			headers: [
				['X-Forwarded-Host', 'public.example'],
				['X-Forwarded-Proto', 'https']
			]
		});
		expect(badDirectHost.status).toBe(400);
	});

	it.each([
		['192.0.2.1', 'http://internal:3000'],
		['127.0.0.1', 'https://public.example:8443']
	])('builds the admin Request URL with TRUSTED_PROXIES=%s', async (peer, expected) => {
		const prefix = 'ADMIN_PROXY_TEST_';
		const payload = buildRuntime({
			native: true,
			replace: {
				ENV_PREFIX: JSON.stringify(prefix),
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({ adminPath: '/__realtime', adminAuthAcknowledged: true })
			},
			wsHandlerSource: 'export function admin(request) { return new Response(request.url); }'
		});
		let running;
		try {
			vi.stubEnv(prefix + 'TRUSTED_PROXIES', peer);
			vi.stubEnv(prefix + 'HOST_HEADER', 'x-forwarded-host');
			vi.stubEnv(prefix + 'PROTOCOL_HEADER', 'x-forwarded-proto');
			vi.stubEnv(prefix + 'PORT_HEADER', 'x-forwarded-port');
			running = await bootRuntime(payload);
			const reply = await requestWire(running.port, '/__realtime/probe', {
				host: 'internal:3000',
				headers: [['X-Forwarded-Host', 'public.example'], ['X-Forwarded-Proto', 'https'], ['X-Forwarded-Port', '8443']]
			});
			expect(reply.status).toBe(200);
			expect(reply.body).toBe(expected + '/__realtime/probe');
		} finally {
			vi.unstubAllEnvs();
			await running?.close();
			payload.cleanup();
		}
	});
});
