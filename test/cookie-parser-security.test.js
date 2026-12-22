import { describe, expect, it } from 'vitest';
import { createCookies, parseCookies } from '../src/runtime/cookies.js';

const REQUEST_URL = 'https://example.com/ws';

describe('cookie parser security parity', () => {
	it('keeps the first occurrence when a header repeats a cookie name (cookie tossing protection)', () => {
		const parsed = parseCookies('sid=authentic; other=1; sid=tossed');
		expect(parsed.sid).toBe('authentic');
		expect(parsed.other).toBe('1');

		const jar = createCookies('__Host-session=real; __Host-session=spoofed', REQUEST_URL);
		expect(jar.get('__Host-session')).toBe('real');
	});

	it('trims only RFC 6265 ASCII OWS and does not strip Latin-1 0xA0 into __Host- names', () => {
		const nbsp = '\u00a0';
		const parsed = parseCookies(`${nbsp}__Host-sid=attacker; __Host-sid=real; \t spaced \t = \t val \t `);
		expect(parsed['__Host-sid']).toBe('real');
		expect(parsed[`${nbsp}__Host-sid`]).toBe('attacker');
		expect(parsed.spaced).toBe('val');
	});

	it('keeps a lone name padded with non-ASCII whitespace apart from the unpadded name', () => {
		for (const ws of ['\u000b', '\u000c', '\u00a0', '\u1680', '\u2000', '\u202f', '\u3000', '\ufeff']) {
			for (const name of [ws + 'session', 'session' + ws, ws + 'session' + ws]) {
				expect(Object.entries(parseCookies(' \t ' + name + ' \t = \t padded \t '))).toEqual([[name, 'padded']]);
				expect(createCookies(name + '=padded', REQUEST_URL).getAll()).toEqual({ [name]: 'padded' });
			}
		}
	});

	it('decodes percent-encoded values and leaves broken encoding as sent', () => {
		expect(parseCookies('name=hello%20world; bad=%ZZ; plain=a+b')).toEqual({ name: 'hello world', bad: '%ZZ', plain: 'a+b' });
	});

	it('does not allow leading non-ASCII whitespace to shadow an authentic cookie even when first', () => {
		const nbsp = '\u00a0';
		const jar = createCookies(`${nbsp}__Host-token=evil; __Host-token=good`, REQUEST_URL);
		expect(jar.get('__Host-token')).toBe('good');
	});
});
