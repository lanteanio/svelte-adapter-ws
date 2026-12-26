import { beforeAll, expect, it } from 'vitest';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { buildFixtureOnce } from './helpers/fixture-build.js';

beforeAll(() => { expect(buildFixtureOnce('setupfailure')).toBe(true); }, 400000);
it.each(['platform', 'registration'])('sends the setup failure reason after a %s failure', mode => {
	const env = { ...process.env };
	delete env.VITEST; delete env.VITEST_WORKER_ID; delete env.VITEST_POOL_ID;
	if (env.NODE_ENV === 'test') delete env.NODE_ENV;
	const output = execFileSync(process.execPath, [fileURLToPath(new URL('./helpers/setup-failure-close-reason-child.mjs', import.meta.url)), 'production', mode], {
		env, encoding: 'utf8', timeout: 60000, windowsHide: true
	});
	expect(output).toContain('CONNECTION_SETUP_RECOVERED');
}, 65000);
