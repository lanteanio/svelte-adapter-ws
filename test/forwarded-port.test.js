import { expect, it } from 'vitest';
import { isOriginAllowed, originFromHeaders } from '../src/runtime/utils/origin.js';

const baseCtx = { isTls: false, hasUpgradeHook: false };

it.each([['0443', ''], ['08443', ':8443'], ['00065535', ':65535']])('compares proxy port %s as decimal', (port, suffix) => {
	const ctx = { ...baseCtx, allowedOrigins: 'same-origin', isTls: true, portHeader: 'x-port' };
	const headers = { host: 'example.com:3000', 'x-port': port };
	expect(isOriginAllowed('https://example.com' + suffix, headers, ctx)).toBe(true);
	expect(isOriginAllowed('https://example.com:3000', headers, ctx)).toBe(false);
	expect(originFromHeaders(headers, { isTls: true, hostHeader: '', protocolHeader: '', portHeader: 'x-port' })).toBe('https://example.com:' + Number(port));
});

it.each(['65536', '00065536', '-1', '443, 443'])('names the accepted range when it refuses proxy port %s', (port) => {
	const ctx = { ...baseCtx, allowedOrigins: 'same-origin', isTls: true, portHeader: 'x-port' };
	const headers = { host: 'example.com', 'x-port': port };
	expect(isOriginAllowed('https://example.com', headers, ctx)).toBe(false);
	expect(() => originFromHeaders(headers, { isTls: true, hostHeader: '', protocolHeader: '', portHeader: 'x-port' }))
		.toThrow('The x-port header must carry a port number from 0 to 65535.');
});
