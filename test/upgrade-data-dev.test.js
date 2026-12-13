import { once } from 'node:events';
import { WebSocket } from 'ws';
import { expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { bootViteDev } from './helpers/vite-dev.js';

it.each(['createTestServer', 'Vite'])('%s keeps a plain upgrade result as user data', async (surface) => {
	let opened;
	const handler = {
		upgrade() {
			return {
				__upgradeResponse: true, headers: { 'x-marker': 'unexpected' },
				kind: 'ordinary', userData: { kind: 'wrapped' }
			};
		},
		open(ws) { opened = ws.getUserData().kind; }
	};
	const server = surface === 'Vite'
		? await bootViteDev({ handler, pluginOptions: { allowedOrigins: '*' } })
		: await createTestServer({ handler });
	const client = new WebSocket('wsUrl' in server ? server.wsUrl : 'ws://127.0.0.1:' + server.port + '/ws');
	try {
		const upgraded = once(client, 'upgrade');
		const connected = once(client, 'open');
		const [response] = await upgraded;
		await connected;
		expect(response.headers['x-marker']).toBeUndefined();
		await expect.poll(() => opened).toBe('ordinary');
	} finally {
		client.terminate();
		await server.close();
	}
});
