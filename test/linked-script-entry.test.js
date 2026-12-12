import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmdirSync, symlinkSync, unlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, expect, it } from 'vitest';

const root = fileURLToPath(new URL('../', import.meta.url));
const dir = mkdtempSync(join(tmpdir(), 'linked-checkout-'));
const link = join(dir, 'checkout');

beforeAll(() => symlinkSync(root, link, 'junction'));
afterAll(() => {
	unlinkSync(link);
	rmdirSync(dir);
});

it.each(['source-encoding', 'tracked-imports', 'source-reachability'])(
	'runs check-%s when invoked through a directory link',
	(name) => {
		const output = execFileSync(process.execPath, [join(link, 'scripts', 'check-' + name + '.js')], {
			cwd: link, encoding: 'utf8'
		});
		expect(output).toContain('check-' + name + ':');
	}, 60000
);
