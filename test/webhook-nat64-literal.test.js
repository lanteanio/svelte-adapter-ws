// A webhook URL that is an IPv6 literal needs no DNS answer, so the address
// policy sees it only once. With a network-specific NAT64 prefix configured,
// that check must decode the embedded IPv4 address: a literal inside the
// prefix reaches whatever IPv4 host it embeds through the NAT64 gateway.

import { describe, it, expect } from 'vitest';
import { deliverWebhook } from '../src/plugins/webhooks/server.js';
import { checkUrl } from '../src/safe-url.js';

const nat64Prefix = '2a01:4f8:c0c:64::/96';

describe('webhook delivery to a NAT64 literal', () => {
	it.each([
		['[2a01:4f8:c0c:64::a9fe:a9fe]', 'metadata'],
		['[2a01:4f8:c0c:64::7f00:1]', 'loopback'],
		['[2a01:4f8:c0c:64::a00:1]', 'rfc1918']
	])('refuses %s before any request', async (host, reason) => {
		const result = await deliverWebhook({
			url: 'https://' + host + '/hook',
			nat64Prefix,
			timeoutMs: 100,
			retry: { attempts: 1 }
		}, 't', 'e', { a: 1 });
		expect(result.ok).toBe(false);
		expect(result.ok === false && result.attempts).toBe(0);
		expect(result.ok === false && result.err.message).toContain('blocked by SSRF guard (' + reason + ')');
	});

	it('treats the same literals as public without the prefix, and a public embedded address as public with it', () => {
		expect(checkUrl('https://[2a01:4f8:c0c:64::a9fe:a9fe]/hook').safe).toBe(true);
		expect(checkUrl('https://[2a01:4f8:c0c:64::808:808]/hook', { nat64Prefix }).safe).toBe(true);
	});
});
