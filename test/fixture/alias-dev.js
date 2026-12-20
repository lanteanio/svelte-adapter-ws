import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'vite';
import { connectRealClient } from '../helpers/real-runtime.js';

const [handler, metrics] = process.argv.slice(2);
const server = await createServer({
	logLevel: 'error',
	server: { host: '127.0.0.1', hmr: false, ws: false, watch: null }
});
try {
	server.httpServer.listen(0, '127.0.0.1');
	await once(server.httpServer, 'listening');
	const host = '127.0.0.1:' + server.httpServer.address().port;
	const client = await connectRealClient('ws://' + host + '/ws', { headers: { Origin: 'http://' + host } });
	try {
		const opened = await client.waitFor(frame => frame?.type === 'alias-handler', 5000);
		assert.deepEqual(opened?.parsed, { type: 'alias-handler', handler, metrics });
	} finally {
		client.close();
	}
} finally {
	await server.close();
}
