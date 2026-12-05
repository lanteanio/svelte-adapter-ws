import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, it } from 'vitest';
import { WebSocket } from 'ws';
import uws from '../src/vite.js';

it('delivers exactly 1 MiB by default and closes one byte above it with 1009', async () => {
	const delivered = [];
	const server = createServer((_req, res) => {
		res.statusCode = 404;
		res.end('Not Found');
	});
	let ws;
	try {
		const plugin = uws({ allowedOrigins: '*', handler: '/virtual-payload-handler' });
		await plugin.configureServer({
			httpServer: server,
			middlewares: { stack: [], use() {} },
			config: {
				root: process.cwd(),
				server: {},
				logger: { warn() {}, info() {}, error() {} }
			},
			async ssrLoadModule() {
				const handler = { message: (_ws, { data }) => { delivered.push(data.byteLength); } };
				return { default: handler, ...handler };
			}
		});
		await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
		expect(globalThis.__uws_dev_platform.maxPayloadLength).toBe(1_048_576);

		ws = new WebSocket(`ws://127.0.0.1:${server.address().port}/ws`);
		ws.on('error', () => {});
		await once(ws, 'open');
		ws.send(Buffer.alloc(1_048_576, 1));
		await expect.poll(() => delivered, { timeout: 5000 }).toEqual([1_048_576]);

		const closed = once(ws, 'close');
		ws.send(Buffer.alloc(1_048_577, 1));
		expect((await closed)[0]).toBe(1009);
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(delivered).toEqual([1_048_576]);
	} finally {
		ws?.terminate();
		await new Promise((resolve) => server.close(() => resolve(undefined)));
	}
}, 15_000);
