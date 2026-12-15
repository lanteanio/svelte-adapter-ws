import { expect, it, vi } from 'vitest';
import { createBuilder } from 'vite';
import ws from '../src/vite.js';

it('warns on a new build after standalone, failed and complete shared builds', async () => {
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	try {
		for (const mode of ['early', 'standalone', 'failed', 'ok', 'retry']) {
			const builder = await createBuilder({
				configFile: false,
				logLevel: 'silent',
				plugins: [ws({ timeotMs: 'private-value' })],
				build: { write: false, rollupOptions: { input: 'src/runtime/utils/platform-clone.js' } },
				builder: {
					sharedConfigBuild: true,
					async buildApp(app) {
						if (mode === 'early') throw new Error('before client');
						await app.build(app.environments.client);
						if (mode === 'failed') throw new Error('after client');
					}
				}
			});
			if (mode === 'early') await expect(builder.buildApp()).rejects.toThrow('before client');
			else if (mode === 'standalone') await builder.build(builder.environments.client);
			else if (mode === 'failed') await expect(builder.buildApp()).rejects.toThrow('after client');
			else await builder.buildApp();
			const messages = warn.mock.calls.filter(([text]) => String(text).includes('unknown uws() plugin option'));
			expect(messages).toHaveLength(1);
			expect(messages[0][0]).not.toMatch(/timeotMs|private-value/);
			warn.mockClear();
		}
	} finally {
		warn.mockRestore();
	}
}, 30000);
