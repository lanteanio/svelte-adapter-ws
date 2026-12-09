import { expect, it } from 'vitest';
import { devHostPolicy } from '../src/vite-dev-host.js';

it('matches development DNS names case-insensitively and respects label boundaries', () => {
	const accepts = devHostPolicy({ server: { allowedHosts: ['.PROJECT.test'] } });
	expect(accepts('LOCALHOST:5173')).toBe(true);
	expect(accepts('PREVIEW.project.test')).toBe(true);
	expect(accepts('different-project.test')).toBe(false);
});
