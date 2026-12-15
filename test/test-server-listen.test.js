// The harness listen seam: createTestServer reads the bound port and closes the
// listen socket through the same two helpers the simulator overrides, so one
// dispatch serves both the real node:http + ws transport and the in-memory app.
//
// The default helpers must answer from the token they are HANDED, not from a
// server captured when the helper bundle was built. Two harness servers live in
// one process routinely (a test that dials a second instance, a suite file with
// two fixtures), and a captured-server lookup reports the first one's port for
// both - which reads as a dial against the wrong server rather than as an
// error, so nothing fails where the mistake is made.

import { describe, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { createInMemoryApp } from '../src/runtime/sim-inmemory.js';
import { connectRealClient } from './helpers/real-runtime.js';

describe('the harness listen seam answers from the token it is handed', () => {
	it.each(['', null, 123])('rejects an invalid bind address %j before listening', async (host) => {
		const server = createTestServer({ host });
		try {
			await expect(server).rejects.toMatchObject({
				name: 'TypeError',
				message: expect.stringMatching(/host.*non-empty string/i)
			});
		} finally {
			await server.then((bound) => bound.close(), () => {});
		}
	});

	it.each([0, '0', null])('serves loopback clients with port %j', async port => {
		const server = await createTestServer({ host: '127.0.0.1', port });
		let peer;
		try {
			expect(server.url).toBe(`http://127.0.0.1:${server.port}`);
			expect(server.wsUrl).toBe(`ws://127.0.0.1:${server.port}/ws`);
			peer = await connectRealClient(server.wsUrl);
			expect(await peer.waitFor(frame => frame?.type === 'welcome', 2000)).not.toBeNull();
		} finally {
			peer?.close();
			await server.close();
		}
	});

	it('uses the requested decimal port even when occupied', async () => {
		const host = '127.0.0.1';
		const server = await createTestServer({ host });
		try {
			const start = createTestServer({ host, port: ' 0' + server.port + ' ' });
			await expect(start.then(bound => bound.close())).rejects.toMatchObject({
				cause: { code: 'EADDRINUSE', port: server.port }
			});
		} finally { await server.close(); }
	});

	it('keeps topic checks when a handler saves subscribe and publish', async () => {
		let socket;
		const server = await createTestServer({ handler: { open(ws) { socket = ws; } } });
		let peer;
		try {
			peer = await connectRealClient(server.wsUrl);
			expect(await peer.waitFor(frame => frame?.type === 'welcome', 2000)).not.toBeNull();
			const { subscribe, publish } = socket;
			expect(() => subscribe('')).toThrow('Invalid WebSocket subscription topic');
			expect(() => publish('', 'unused')).toThrow('Invalid WebSocket publish topic');
			expect(subscribe('saved')).toBe(true);
			expect(socket.isSubscribed('saved')).toBe(true);
			expect(publish('saved', 'alone')).toBe(false);
		} finally {
			peer?.close();
			await server.close();
		}
	});

	it('gives two concurrent servers their own bound ports', async () => {
		const first = await createTestServer({ handler: {} });
		const second = await createTestServer({ handler: {} });
		try {
			expect(first.port).toBeGreaterThan(0);
			expect(second.port).toBeGreaterThan(0);
			expect(second.port, 'the second server reported the first one\'s port').not.toBe(first.port);
			// The advertised URLs are built from the same number, so a wrong port
			// would send every dial in the test to the other server.
			expect(first.url).toBe(`http://localhost:${first.port}`);
			expect(second.wsUrl).toBe(`ws://localhost:${second.port}/ws`);
		} finally {
			await second.close();
			await first.close();
		}
	});

	it('closes the token it is handed and leaves the other server listening', async () => {
		// The failure this guards is a close routed to a captured token rather
		// than the passed one: closing the first server would then take the
		// second one's listener down with it. Asserting the survivor still
		// serves says that directly, and needs no port to be rebound - the
		// suite runs four workers and every other harness server binds port 0,
		// so any freed port can be taken by a sibling between close and re-bind.
		const first = await createTestServer({ handler: {} });
		const second = await createTestServer({ handler: {} });
		try {
			await first.close();
			const alive = await fetch(second.url + '/__nonexistent');
			expect(alive.status).toBeGreaterThan(0);
			// Whether the first port is now refused is deliberately NOT asserted:
			// once released it can be handed to a sibling worker, which would
			// answer and fail this for a reason that has nothing to do with the
			// seam. The survivor is the half that discriminates.
		} finally {
			await second.close();
		}
	});

	it.each(['getter', 'proxy'])('leaves a message %s for the connecting clients', async (kind) => {
		let selections = 0;
		function select() {
			const slot = ++selections;
			return (ws, { platform }) => platform.send(ws, 'listener', 'selected', { slot });
		}
		const handler = kind === 'getter'
			? { get message() { return select(); } }
			: new Proxy({}, {
				get(target, key, receiver) {
					return key === 'message' ? select() : Reflect.get(target, key, receiver);
				}
			});
		const server = await createTestServer({ handler });
		try {
			expect(selections).toBe(0);
			for (const slot of [1, 2]) {
				const peer = await connectRealClient(server.wsUrl);
				try {
					peer.send({ slot });
					const answer = await peer.waitFor(frame => frame?.event === 'selected');
					expect(answer?.parsed.data).toEqual({ slot });
				} finally { peer.close(); }
			}
		} finally { await server.close(); }
	});

	it('reports a refused simulated listen with no underlying code', async () => {
		const app = createInMemoryApp({});
		app.listen = (_port, ready) => ready(null);
		await expect(createTestServer({ __app: app, port: 4321 })).rejects.toMatchObject({
			message: expect.stringContaining('*:4321'),
			cause: expect.objectContaining({ code: 'LISTEN_FAILED' })
		});
	});

	it.each(['port', 'primaryInit', 'init'])('closes the bound token if %s fails during startup', async (step) => {
		const cause = new Error(step);
		const fail = () => { throw cause; };
		let closed;
		const app = createInMemoryApp({});
		const token = { port: 4321 };
		app.listen = (_port, ready) => ready(token);
		await expect(createTestServer({
			__app: app,
			__uws: {
				us_socket_local_port: step === 'port' ? fail : socket => socket.port,
				us_listen_socket_close: socket => { closed = socket; }
			},
			primaryInit: step === 'primaryInit' ? fail : undefined,
			handler: { init: step === 'init' ? fail : () => {} }
		})).rejects.toBe(cause);
		expect(closed).toBe(token);
	});

	it('takes an injected helper bundle over the default one', async () => {
		const seen = [];
		const server = await createTestServer({
			handler: {},
			__uws: {
				us_socket_local_port: (socket) => {
					seen.push('port');
					return socket.port;
				},
				us_listen_socket_close: (socket) => {
					seen.push('close');
					socket.close();
				}
			}
		});
		expect(seen).toEqual(['port']);
		await server.close();
		expect(seen).toEqual(['port', 'close']);
	});
});
