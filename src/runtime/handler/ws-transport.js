import { createRequire } from 'node:module';

// A copied server resolves from the application's output directory. Prefer
// the adapter's own transport, including when the app has a different ws.
// A standalone deployment can instead install ws beside the built server.
let base = import.meta.url;
try {
	base = import.meta.resolve('svelte-adapter-ws/package.json');
} catch (error) {
	if (error.code !== 'ERR_MODULE_NOT_FOUND' && error.code !== 'ERR_PACKAGE_PATH_NOT_EXPORTED') throw error;
}

export const { WebSocket, WebSocketServer } = createRequire(base)('ws');
