// A redirect to a hostname passes the URL check without saying where it leads,
// so every hop must resolve the name, check the answer and ask validateUrl
// again. Strict mode refuses loopback, so the first hop uses a stub transport.

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { EventEmitter } from 'node:events';

const hop = vi.hoisted(() => ({ requested: [], location: '' }));

vi.mock('node:http', async (importOriginal) => {
	const actual = await importOriginal();
	const request = (url, _options, onResponse) => {
		const req = new EventEmitter();
		req.end = () => {
			hop.requested.push(String(url));
			const res = new EventEmitter();
			res.statusCode = 302;
			res.headers = { location: hop.location };
			res.destroy = () => {};
			setImmediate(() => onResponse(res));
		};
		req.destroy = () => {};
		return req;
	};
	return { ...actual, default: { ...actual.default, request }, request };
});

const { deliverWebhook } = await import('../src/plugins/webhooks/server.js');

describe('webhook redirect to a hostname', () => {
	beforeEach(() => {
		hop.requested.length = 0;
		hop.location = 'http://internal.test/next';
	});

	const deliver = (config) => deliverWebhook({
		url: 'http://hooks.test/start',
		resolve: async (host) => host === 'hooks.test' ? ['93.184.216.34'] : ['93.184.216.34', '10.0.0.5'],
		timeoutMs: 500,
		retry: { attempts: 1 },
		...config
	}, 't', 'e', { a: 1 });

	it('refuses a name with a private address in its answer', async () => {
		const outcome = await deliver();
		expect(outcome.ok === false && outcome.err.message).toContain('blocked by SSRF guard (rfc1918)');
		expect(hop.requested).toEqual(['http://hooks.test/start']);
	});

	it('asks validateUrl about the target', async () => {
		const outcome = await deliver({
			resolve: async () => ['93.184.216.34'],
			validateUrl: (url) => new URL(url).hostname === 'hooks.test'
		});
		expect(outcome.ok === false && outcome.err.message).toContain('blocked by SSRF guard (validate-url-rejected)');
		expect(hop.requested).toEqual(['http://hooks.test/start']);
	});
});
