import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

describe('prerelease publishConfig and upgrade-refusal _http_server fallback', () => {
	it('pins publishConfig.tag to next on prerelease package.json', () => {
		const pkg = JSON.parse(readFileSync(path.join(root, 'package.json'), 'utf8'));
		expect(pkg.version).toContain('-next.');
		expect(pkg.publishConfig).toEqual({ access: 'public', tag: 'next' });
	});

	it('guards internal _http_server require with a safe socket.end fallback in upgrade-refusal.js', () => {
		const src = readFileSync(path.join(root, 'src/runtime/handler/upgrade-refusal.js'), 'utf8');
		expect(src).toMatch(/try\s*\{[\s\S]*?_http_server[\s\S]*?\}\s*catch/);
		expect(src).toContain("typeof _connectionListener !== 'function'");
		expect(src).toContain('socket.end(');
	});
});
