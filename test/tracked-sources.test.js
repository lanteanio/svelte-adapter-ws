import { expect, it } from 'vitest';
import { trackedPaths } from '../scripts/check-tracked-imports.js';

it('keeps generated build directories out of git', () => {
	// Check directory segments only. A source file may be named build-config.js.
	const offenders = [...trackedPaths()].filter((file) =>
		file.split('/').slice(0, -1).some((segment) => segment === 'build' || segment.startsWith('build-'))
	);
	expect(offenders).toEqual([]);
});
