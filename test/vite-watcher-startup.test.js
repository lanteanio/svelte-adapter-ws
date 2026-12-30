import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';

const script = fileURLToPath(new URL('./vite-watcher-startup.mjs', import.meta.url));
// `npm run test:peers -- svelte4` runs the same file on Vite 5.
it.each([['6', './fixture/'], ['8', '../']])('reconciles startup saves and keeps one HTTP/WS graph on Vite %s', async (major, directory) => {
	const entry = new URL(directory + 'node_modules/vite/dist/node/index.js', pathToFileURL(script));
	const env = { ...process.env, VITE_WATCHER_ENTRY: entry.href, EXPECTED_VITE_MAJOR: major };
	const failure = await promisify(execFile)(process.execPath, ['--test', script], { timeout: 120_000, windowsHide: true, env })
		.then(() => null, (error) => (error.stdout || '') + '\n' + (error.stderr || error.message));
	expect(failure).toBe(null);
}, 125_000);
