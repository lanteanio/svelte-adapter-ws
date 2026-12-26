import { once } from 'node:events';
import { createServer } from 'node:http';
import { connect } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import WebSocket from 'ws';
import { expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import realtime from '../src/vite.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const closeDrainTimeoutMs = 400;
const allowedOrigins = '*';
const handlerSource = `
	export function open(ws) {
		ws.send('before close');
		ws.end(4403, 'session revoked');
	}
`;
const handler = {
	open(ws) {
		ws.send('before close');
		ws.end(4403, 'session revoked');
	}
};

async function openProduction() {
	const payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins, closeDrainTimeoutMs })
		},
		wsHandlerSource: handlerSource
	});
	try {
		const runtime = await bootRuntime(payload);
		return {
			port: runtime.port,
			async close() {
				try {
					await runtime.close();
				} finally {
					payload.cleanup();
				}
			}
		};
	} catch (error) {
		payload.cleanup();
		throw error;
	}
}

async function openHarness() {
	const server = await createTestServer({ closeDrainTimeoutMs, handler });
	return { port: new URL(server.wsUrl).port, close: server.close };
}

async function openDev() {
	const httpServer = createServer();
	httpServer.listen(0, '127.0.0.1');
	await once(httpServer, 'listening');
	let plugin = null;
	const close = () => {
		plugin?.closeBundle?.();
		return new Promise((resolve) => httpServer.close(resolve));
	};
	try {
		plugin = realtime({ allowedOrigins, closeDrainTimeoutMs, handler: '/virtual-ws-handler' });
		await plugin.configureServer({
			httpServer,
			middlewares: { stack: [], use() {} },
			config: { root: process.cwd(), logger: { warn() {}, info() {}, error() {} }, server: {} },
			async ssrLoadModule() { return { default: handler, ...handler }; }
		});
		return { port: httpServer.address().port, close };
	} catch (error) {
		await close();
		throw error;
	}
}

async function watchUnansweredClose(port, expectDeadline = true) {
	const socket = connect(Number(port), '127.0.0.1');
	const close = once(socket, 'close');
	const chunks = [];
	socket.on('data', (chunk) => chunks.push(chunk));
	try {
		await once(socket, 'connect');
		const started = performance.now();
		socket.write([
			'GET /ws HTTP/1.1',
			`Host: 127.0.0.1:${port}`,
			'Connection: Upgrade',
			'Upgrade: websocket',
			'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
			'Sec-WebSocket-Version: 13',
			'',
			''
		].join('\r\n'));
		const waitMs = expectDeadline ? 1000 : 5250;
		const ended = await Promise.race([close.then(() => true), delay(waitMs, false, { ref: false })]);
		expect(ended, 'the peer withheld the close echo').toBe(expectDeadline);
		// The server ends the connection right behind the frame.
		if (expectDeadline) expect(performance.now() - started).toBeLessThan(closeDrainTimeoutMs);
		const response = Buffer.concat(chunks);
		const headersEnd = response.indexOf('\r\n\r\n');
		expect(response.subarray(0, headersEnd).toString()).toMatch(/^HTTP\/1\.1 101 /);
		// 0x88: a complete close frame. The server payload is unmasked.
		const reason = Buffer.from('session revoked');
		const message = Buffer.from('before close');
		const code = Buffer.alloc(2);
		code.writeUInt16BE(4403);
		const frames = response.subarray(headersEnd + 4);
		expect(frames[0]).toBe(0x81);
		const welcomeEnd = frames[1] + 2;
		expect(JSON.parse(frames.subarray(2, welcomeEnd).toString())).toMatchObject({ type: 'welcome' });
		expect(frames.subarray(welcomeEnd)).toEqual(Buffer.concat([
			Buffer.from([0x81, message.length]), message,
			Buffer.from([0x88, reason.length + 2]), code, reason
		]));
	} finally {
		socket.destroy();
	}
}

it.each([
	['production', openProduction],
	['harness', openHarness]
])('delivers the close frame and bounds the close echo wait on %s', async (_name, open) => {
	const server = await open();
	try {
		await watchUnansweredClose(server.port);
	} finally {
		await server.close();
	}
});

it('keeps the transport timeout in dev when a peer withholds its close echo', async () => {
	const server = await openDev();
	try {
		await watchUnansweredClose(server.port, false);
	} finally {
		await server.close();
	}
}, 15_000);

it('drops a refused peer that withholds its close echo when the harness shuts down', async () => {
	const server = await createTestServer({ handler: { attribution() { throw new Error('refused'); } } });
	const { host, port, hostname } = new URL(server.wsUrl);
	const socket = connect(Number(port), hostname);
	try {
		const ended = once(socket, 'end', { signal: AbortSignal.timeout(4000) });
		socket.write([
			'GET /ws HTTP/1.1',
			`Host: ${host}`,
			'Connection: Upgrade',
			'Upgrade: websocket',
			'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
			'Sec-WebSocket-Version: 13',
			'',
			''
		].join('\r\n'));
		await once(socket, 'data');
		await server.close();
		await ended;
	} finally {
		socket.destroy();
	}
});

it.each([false, true])('honors the harness backpressure policy (terminate: %s)', async (closeOnBackpressureLimit) => {
	const report = Promise.withResolvers();
	const server = await createTestServer({
		maxBackpressure: 1,
		closeOnBackpressureLimit,
		handler: {
			message(ws) {
				const chunk = Buffer.alloc(1024 * 1024);
				for (let i = 0; i < 32 && ws.getBufferedAmount() < 1; i++) ws.send(chunk, true);
				const buffered = ws.getBufferedAmount();
				const sent = ws.send('over the limit');
				report.resolve({ buffered, sent });
				if (!closeOnBackpressureLimit) ws.end(1013, 'try again later');
			}
		}
	});
	const client = new WebSocket(server.wsUrl, { perMessageDeflate: false });
	try {
		await once(client, 'open');
		const closed = once(client, 'close');
		client.pause();
		client.send('fill the outgoing buffer');
		const { buffered, sent } = await Promise.race([
			report.promise,
			delay(3000, {}, { ref: false })
		]);
		expect(buffered).toBeGreaterThanOrEqual(1);
		expect(sent).toBe(2);
		client.resume();
		const [code] = await closed;
		expect(code).toBe(closeOnBackpressureLimit ? 1006 : 1013);
	} finally {
		client.terminate();
		await server.close();
	}
});
