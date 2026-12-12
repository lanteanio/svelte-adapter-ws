import { build } from 'esbuild';
import { it, expect } from 'vitest';

it('drops plugin spelling suggestions only from production browser builds', async () => {
	const contents = "export * from 'svelte-adapter-ws/plugins/smooth/client';";
	for (const [name, define, hasSuggestion] of [
		['browser production', { 'import.meta.env.DEV': 'false', 'import.meta.env.SSR': 'false' }, false],
		['server production', { 'import.meta.env.DEV': 'false', 'import.meta.env.SSR': 'true' }, true],
		['no Vite environment', {}, true]
	]) {
		const result = await build({
			stdin: { contents, resolveDir: process.cwd(), loader: 'js' },
			bundle: true,
			minifySyntax: true,
			minifyWhitespace: true,
			define,
			format: 'esm',
			platform: 'browser',
			external: ['svelte', 'svelte/*'],
			write: false
		});
		const bundle = result.outputFiles[0];
		expect(bundle.text, name).toContain('unknown ');
		expect(bundle.text.includes('did you mean'), name).toBe(hasSuggestion);
		expect(bundle.text.includes('suggestOptionKey'), name).toBe(hasSuggestion);
	}
});
