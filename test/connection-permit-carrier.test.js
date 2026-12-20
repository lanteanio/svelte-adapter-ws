import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';

const probe = fileURLToPath(new URL('./helpers/connection-shapes.js', import.meta.url));

it.each(['production', 'createTestServer', 'vite'])('keeps fast connection data on %s with and without an upgrade hook', (surface) => {
	const output = execFileSync(process.execPath, ['--allow-natives-syntax', probe, surface], {
		encoding: 'utf8',
		stdio: 'pipe',
		timeout: 60000
	});
	expect(output).toContain('12 connections checked');
}, 65000);
