// Reads reach node's HTTP data handler without the readable-stream path while
// node's handler is the only reader, over TCP and TLS on the production runtime,
// and fall back cleanly for paused, readable, unshifted, upgraded,
// declined-upgrade, and multi-reader sockets on every platform.
import { Receiver } from 'ws';
import net from 'node:net';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath } from 'node:url';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const certs = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
const request = (target) => `GET ${target} HTTP/1.1\r\nHost: localhost\r\n\r\n`;

/** Send each request after the previous answer, on one keep-alive connection. */
function sequential(port, secure, targets, beforeNext = () => {}) {
	return new Promise((resolve, reject) => {
		const socket = secure ? tls.connect({ host: '127.0.0.1', port, rejectUnauthorized: false }) : net.connect(port, '127.0.0.1');
		const bodies = [];
		let pending = '';
		const deadline = setTimeout(() => { socket.destroy(); reject(new Error('incomplete exchange: ' + bodies.length)); }, 5000);
		socket.once(secure ? 'secureConnect' : 'connect', () => socket.write(request(targets[0])));
		socket.on('error', (error) => { clearTimeout(deadline); reject(error); });
		socket.on('data', (chunk) => {
			pending += chunk.toString('latin1');
			for (;;) {
				const end = pending.indexOf('\r\n\r\n');
				if (end < 0) return;
				const head = pending.slice(0, end).split('\r\n');
				const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
				if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
				bodies.push(head[0] + ' ' + pending.slice(end + 4, end + 4 + length));
				pending = pending.slice(end + 4 + length);
				if (bodies.length === targets.length) { clearTimeout(deadline); socket.destroy(); resolve(bodies); return; }
				beforeNext(bodies.length);
				socket.write(request(targets[bodies.length]));
			}
		});
	});
}

function postBodies(port, secure, payloads) {
	return new Promise((resolve, reject) => {
		const socket = secure ? tls.connect({ host: '127.0.0.1', port, rejectUnauthorized: false }) : net.connect(port, '127.0.0.1');
		const echoed = [];
		let pending = Buffer.alloc(0);
		const send = (index) => {
			const body = payloads[index];
			socket.write(`POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: ${body.length}\r\n\r\n`);
			socket.write(body);
		};
		const deadline = setTimeout(() => { socket.destroy(); reject(new Error('incomplete echo: ' + echoed.length)); }, 10000);
		socket.once(secure ? 'secureConnect' : 'connect', () => send(0));
		socket.on('error', (error) => { clearTimeout(deadline); reject(error); });
		socket.on('data', (chunk) => {
			pending = Buffer.concat([pending, chunk]);
			for (;;) {
				const end = pending.indexOf('\r\n\r\n');
				if (end < 0) return;
				const head = pending.subarray(0, end).toString('latin1').split('\r\n');
				const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
				if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
				echoed.push(Buffer.from(pending.subarray(end + 4, end + 4 + length)));
				pending = pending.subarray(end + 4 + length);
				if (echoed.length === payloads.length) { clearTimeout(deadline); socket.destroy(); resolve(echoed); return; }
				send(echoed.length);
			}
		});
	});
}

describe.each(['tcp', 'tls'])('HTTP read path over %s', (transport) => {
	const secure = transport === 'tls';
	const prefix = `READ_PATH_${transport.toUpperCase()}_`;
	let payload, runtime;
	/** @type {Array<(socket: any) => void>} */
	const onSocket = [];
	beforeAll(async () => {
		if (secure) Object.assign(process.env, {
			[prefix + 'SSL_CERT']: path.join(certs, 'localhost.crt'),
			[prefix + 'SSL_KEY']: path.join(certs, 'localhost.key'),
			[prefix + 'SSL_WATCH']: '0'
		});
		payload = buildRuntime({
			replace: {
				ENV_PREFIX: JSON.stringify(prefix),
				WS_ENABLED: 'true',
				WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, authPathRateLimit: 0 })
			},
			serverSource: 'export class Server { async init() {} async respond(request) { if (request.method === "POST") return new Response(await request.arrayBuffer()); return new Response(new URL(request.url).pathname); } }',
			wsHandlerSource: 'export function upgrade({ headers }) { if ((headers?.get?.("x-decline") ?? headers?.["x-decline"]) === "1") return false; return { __upgradeResponse: true, userData: {} }; }'
		});
		runtime = await bootRuntime(payload);
		runtime.handler.server.on(secure ? 'secureConnection' : 'connection', (socket) => { for (const hook of onSocket.splice(0)) hook(socket); });
	}, 60000);
	afterEach(() => { onSocket.length = 0; });
	afterAll(async () => {
		await runtime?.close();
		payload?.cleanup();
		for (const name of ['SSL_CERT', 'SSL_KEY', 'SSL_WATCH']) delete process.env[prefix + name];
	});

	it('bypasses readable pushes on every subsequent keep-alive request', async () => {
		let pushed = 0;
		let server;
		let bufferGenerator;
		const nativeBuffers = [];
		const directReads = [];
		onSocket.push((socket) => {
			server = socket;
			const push = socket.push;
			socket.push = function (chunk) { if (chunk !== null) pushed++; return push.call(this, chunk); };
			if (process.platform !== 'win32') return;
			const symbols = Object.getOwnPropertySymbols(socket);
			const callbackSlot = symbols.find((symbol) => symbol.description === 'kBufferCb');
			const generatorSlot = symbols.find((symbol) => symbol.description === 'kBufferGen');
			const handlerSlot = symbols.find((symbol) => symbol.description === 'svelte-adapter-ws.dataHandler');
			bufferGenerator = socket[generatorSlot];
			const nativeRead = socket[callbackSlot];
			const onData = socket[handlerSlot];
			let currentRead;
			if (typeof onData === 'function' && socket._events.data === onData) {
				const direct = function (chunk) {
					if (currentRead) directReads.push({ chunk, snapshot: Buffer.from(chunk), ...currentRead });
					return onData.call(this, chunk);
				};
				socket[handlerSlot] = direct;
				socket._events.data = direct;
			}
			if (typeof nativeRead !== 'function') return;
			socket[callbackSlot] = function (length, buffer) {
				nativeBuffers.push(buffer);
				currentRead = { buffer, length };
				try {
					return nativeRead.call(this, length, buffer);
				} finally {
					currentRead = undefined;
				}
			};
		});
		const targets = Array.from({ length: 12 }, (_, i) => '/r' + i);
		expect(await sequential(runtime.port, secure, targets)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		// On POSIX the first head may still be a WebSocket handshake.
		expect(pushed).toBe(process.platform === 'win32' ? 0 : 1);
		expect(server.readableDidRead).toBe(true);
		if (process.platform === 'win32') {
			expect(bufferGenerator).toBeTypeOf('function');
			expect(nativeBuffers.length).toBeGreaterThanOrEqual(targets.length);
			expect(new Set(nativeBuffers).size).toBe(1);
			expect(directReads).toHaveLength(nativeBuffers.length);
			for (const { chunk, snapshot, buffer, length } of directReads) {
				expect(chunk.buffer).not.toBe(buffer.buffer);
				expect(chunk.byteLength).toBe(length);
				expect(chunk.equals(snapshot)).toBe(true);
			}
		}
	});

	it.runIf(process.platform === 'win32')('reuses native buffers within a socket without sharing across connections', async () => {
		const event = secure ? 'secureConnection' : 'connection';
		const connections = [];
		const observe = (socket) => {
			const symbols = Object.getOwnPropertySymbols(socket);
			const bufferSlot = symbols.find((symbol) => symbol.description === 'kBuffer');
			const callbackSlot = symbols.find((symbol) => symbol.description === 'kBufferCb');
			const generatorSlot = symbols.find((symbol) => symbol.description === 'kBufferGen');
			const initial = socket[bufferSlot];
			const generator = socket[generatorSlot];
			const nativeRead = socket[callbackSlot];
			const buffers = [];
			if (typeof nativeRead === 'function') {
				socket[callbackSlot] = function (length, buffer) {
					buffers.push(buffer);
					return nativeRead.call(this, length, buffer);
				};
			}
			connections.push({ initial, generator, buffers });
		};
		runtime.handler.server.on(event, observe);
		try {
			const first = ['/socket-a0', '/socket-a1', '/socket-a2'];
			const second = ['/socket-b0', '/socket-b1', '/socket-b2'];
			expect(await sequential(runtime.port, secure, first)).toEqual(first.map((target) => 'HTTP/1.1 200 OK ' + target));
			expect(await sequential(runtime.port, secure, second)).toEqual(second.map((target) => 'HTTP/1.1 200 OK ' + target));
			expect(connections).toHaveLength(2);
			for (const { initial, generator, buffers } of connections) {
				expect(Buffer.isBuffer(initial)).toBe(true);
				expect(generator).toBeTypeOf('function');
				expect(generator()).toBe(initial);
				expect(buffers.length).toBeGreaterThanOrEqual(first.length);
				for (const buffer of buffers) expect(buffer).toBe(initial);
			}
			expect(connections[0].initial).not.toBe(connections[1].initial);
			expect(connections[0].initial.buffer).not.toBe(connections[1].initial.buffer);
		} finally {
			runtime.handler.server.removeListener(event, observe);
		}
	});

	it('falls back to readable delivery when a native buffer slot is absent', async () => {
		const event = secure ? 'secureConnection' : 'connection';
		const description = process.platform === 'win32' ? 'kBufferGen' : 'kBufferCb';
		let pushed = 0;
		const removeSlot = (socket) => {
			const slot = Object.getOwnPropertySymbols(socket).find((symbol) => symbol.description === description);
			delete socket[slot];
		};
		runtime.handler.server.prependListener(event, removeSlot);
		onSocket.push((socket) => {
			const push = socket.push;
			socket.push = function (chunk) { if (chunk !== null) pushed++; return push.call(this, chunk); };
		});
		try {
			const targets = ['/missing-slot', '/missing-slot-again'];
			expect(await sequential(runtime.port, secure, targets)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
			expect(pushed).toBeGreaterThan(0);
		} finally {
			runtime.handler.server.removeListener(event, removeSlot);
		}
	});

	it('falls back to readable delivery when native buffer installation fails', async () => {
		const event = secure ? 'secureConnection' : 'connection';
		let handle;
		let useUserBuffer;
		let pushed = 0;
		let server;
		const failInstallation = (socket) => {
			handle = socket._handle;
			useUserBuffer = handle?.useUserBuffer;
			if (typeof useUserBuffer === 'function') {
				handle.useUserBuffer = () => {
					handle.useUserBuffer = useUserBuffer;
					throw new Error('native buffer unavailable');
				};
			}
		};
		runtime.handler.server.prependListener(event, failInstallation);
		onSocket.push((socket) => {
			server = socket;
			const push = socket.push;
			socket.push = function (chunk) { if (chunk !== null) pushed++; return push.call(this, chunk); };
		});
		try {
			const targets = ['/failed-install', '/failed-install-again'];
			expect(await sequential(runtime.port, secure, targets)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
			expect(useUserBuffer).toBeTypeOf('function');
			expect(pushed).toBeGreaterThan(0);
			const symbols = Object.getOwnPropertySymbols(server);
			const bufferSlot = symbols.find((symbol) => symbol.description === 'kBuffer');
			const callbackSlot = symbols.find((symbol) => symbol.description === 'kBufferCb');
			const generatorSlot = symbols.find((symbol) => symbol.description === 'kBufferGen');
			expect(server[bufferSlot]).toBeNull();
			expect(server[callbackSlot]).toBeNull();
			if (process.platform === 'win32') expect(server[generatorSlot]).toBeNull();
			expect(Object.hasOwn(server, 'pause')).toBe(false);
		} finally {
			if (typeof useUserBuffer === 'function') handle.useUserBuffer = useUserBuffer;
			runtime.handler.server.removeListener(event, failInstallation);
		}
	});

	it('delivers later reads to an added reader and still answers them', async () => {
		const seen = [];
		let server;
		onSocket.push((socket) => { server = socket; });
		const targets = ['/first', '/second', '/third'];
		// The first answer has arrived on the direct path before the reader is added.
		// Chunks are kept as delivered and decoded only at the end, so a chunk
		// that shares memory with a later read shows the later bytes.
		const attach = (next) => { if (next === 1) server.on('data', (chunk) => seen.push(chunk)); };
		expect(await sequential(runtime.port, secure, targets, attach)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(Buffer.concat(seen).toString('latin1')).toBe(request('/second') + request('/third'));
	});

	it('delivers later reads to a readable consumer and still answers them', async () => {
		const seen = [];
		let server;
		onSocket.push((socket) => { server = socket; });
		const targets = ['/first', '/second', '/third'];
		const attach = (next) => {
			if (next === 1) server.on('readable', () => { let chunk; while ((chunk = server.read()) !== null) seen.push(chunk); });
		};
		expect(await sequential(runtime.port, secure, targets, attach)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(Buffer.concat(seen).toString('latin1')).toBe(request('/second') + request('/third'));
	});

	it('delivers later reads to a readable consumer attached after pause', async () => {
		const seen = [];
		let server;
		onSocket.push((socket) => { server = socket; });
		const targets = ['/first', '/second', '/third'];
		const attach = (next) => {
			if (next === 1) {
				server.pause();
				server.on('readable', () => { let chunk; while ((chunk = server.read()) !== null) seen.push(chunk); });
			}
		};
		expect(await sequential(runtime.port, secure, targets, attach)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(Buffer.concat(seen).toString('latin1')).toBe(request('/second') + request('/third'));
	});

	it('restarts readable delivery when paused while reading is active, inside pause, and after readable', async () => {
		// 1. After a fallback push read + maybeReadMore, state.reading is true;
		// pause() must clear it so on('readable') restarts the native handle.
		const runFallbackPause = (attachMode) => new Promise((resolve, reject) => {
			const seen = [];
			let server;
			const temp = () => {};
			onSocket.push((socket) => { server = socket; socket.on('data', temp); });
			const client = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
			const bodies = [];
			let pending = '';
			const deadline = setTimeout(() => { client.destroy(); reject(new Error(attachMode + ' timeout: ' + bodies.length)); }, 5000);
			client.once(secure ? 'secureConnect' : 'connect', () => client.write(request('/first')));
			client.on('error', (error) => { clearTimeout(deadline); reject(error); });
			client.on('data', (chunk) => {
				pending += chunk.toString('latin1');
				for (;;) {
					const end = pending.indexOf('\r\n\r\n');
					if (end < 0) return;
					const head = pending.slice(0, end).split('\r\n');
					const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
					if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
					bodies.push(head[0] + ' ' + pending.slice(end + 4, end + 4 + length));
					pending = pending.slice(end + 4 + length);
					if (bodies.length === 1) {
						server.removeListener('data', temp);
						setImmediate(() => {
							try {
								expect(server._readableState.reading).toBe(true);
								const drain = () => { let part; while ((part = server.read()) !== null) seen.push(part); };
								if (attachMode === 'after-pause') {
									server.pause();
									server.on('readable', drain);
								} else if (attachMode === 'inside-pause') {
									server.once('pause', () => server.on('readable', drain));
									server.pause();
								} else if (attachMode === 'before-pause') {
									server.on('readable', drain);
									server.pause();
								}
								client.write(request('/second'));
							} catch (error) {
								clearTimeout(deadline);
								client.destroy();
								reject(error);
							}
						});
					} else if (bodies.length === 2) {
						if (attachMode === 'before-pause') {
							// Also exercise pause() while flowing is already false.
							server.pause();
						}
						client.write(request('/third'));
					} else if (bodies.length === 3) {
						clearTimeout(deadline);
						client.destroy();
						resolve({ bodies, seen: Buffer.concat(seen).toString('latin1') });
						return;
					}
				}
			});
		});

		for (const mode of ['after-pause', 'inside-pause', 'before-pause']) {
			const result = await runFallbackPause(mode);
			expect(result.bodies).toEqual(['HTTP/1.1 200 OK /first', 'HTTP/1.1 200 OK /second', 'HTTP/1.1 200 OK /third']);
			expect(result.seen).toBe(request('/second') + request('/third'));
		}
	});

	it('preserves unshifted bytes ahead of later reads', async () => {
		let queueOnNativeRead = false;
		let queuedAtRead;
		const injected = Buffer.from(request('/injected'), 'latin1');
		let server;
		onSocket.push((socket) => { server = socket; });
		function observeRead(socket) {
			const callback = Object.getOwnPropertySymbols(socket).find((symbol) => symbol.description === 'kBufferCb');
			const nativeRead = socket[callback];
			if (typeof nativeRead !== 'function') return;
			socket[callback] = function (length, buffer) {
				if (queueOnNativeRead) {
					queueOnNativeRead = false;
					// Queue the bytes after the real read arrives, before the
					// adapter delivers it. The next tick has not drained them.
					this.pause();
					this.unshift(injected);
					this.resume();
					queuedAtRead = { bytes: this.readableLength, flowing: this.readableFlowing };
				}
				return nativeRead.call(this, length, buffer);
			};
		}
		const received = await new Promise((resolve, reject) => {
			const client = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
			const bodies = [];
			let pending = '';
			const deadline = setTimeout(() => { client.destroy(); reject(new Error('incomplete unshift exchange: ' + bodies.length)); }, 5000);
			client.once(secure ? 'secureConnect' : 'connect', () => client.write(request('/first')));
			client.on('error', (error) => { clearTimeout(deadline); reject(error); });
			client.on('data', (chunk) => {
				pending += chunk.toString('latin1');
				for (;;) {
					const end = pending.indexOf('\r\n\r\n');
					if (end < 0) return;
					const head = pending.slice(0, end).split('\r\n');
					const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
					if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
					bodies.push(head[0] + ' ' + pending.slice(end + 4, end + 4 + length));
					pending = pending.slice(end + 4 + length);
					if (bodies.length === 1) {
						observeRead(server);
						queueOnNativeRead = true;
						client.write(request('/after'));
					} else if (bodies.length === 3) {
						clearTimeout(deadline);
						client.destroy();
						resolve(bodies);
						return;
					}
				}
			});
		});
		expect(received).toEqual(['HTTP/1.1 200 OK /first', 'HTTP/1.1 200 OK /injected', 'HTTP/1.1 200 OK /after']);
		expect(queuedAtRead).toEqual({ bytes: injected.length, flowing: true });
	});

	it.each([false, true])('answers a WebSocket ping after a split handshake (prior HTTP request: %s)', async (prior) => {
		let server;
		let firstRead;
		const read = new Promise((resolve) => { firstRead = resolve; });
		onSocket.push((socket) => {
			server = socket;
			if (!prior) socket.once('data', firstRead);
		});
		const client = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
		try {
			const pong = new Promise((resolve, reject) => {
				// The welcome can travel with the handshake or on another TLS record.
				const receiver = new Receiver({ isServer: false });
				receiver.once('error', reject);
				receiver.once('pong', resolve);
				let raw = '';
				let step = prior ? 0 : 1;
				client.once('error', reject);
				client.on('data', (data) => {
					if (step === 2) { receiver.write(data); return; }
					raw += data.toString('latin1');
					if (step === 0 && raw.includes('\r\n\r\n/before')) {
						step = 1;
						raw = '';
						server.once('data', () => client.write(end));
						client.write(start);
					} else if (step === 1 && raw.includes('\r\n\r\n')) {
						if (!raw.startsWith('HTTP/1.1 101 ')) return reject(new Error(raw));
						step = 2;
						receiver.write(Buffer.from(raw.slice(raw.indexOf('\r\n\r\n') + 4), 'latin1'));
						client.write(Buffer.from([0x89, 0x81, 1, 2, 3, 4, 0x40]));
					}
				});
			});
			const start = 'GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgr';
			const end = 'ade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n';
			client.write(prior ? request('/before') : start);
			if (!prior) { await read; client.write(end); }
			expect(await pong).toEqual(Buffer.from('A'));
			const cb = Object.getOwnPropertySymbols(server).find((s) => s.description === 'kBufferCb');
			if (prior || process.platform === 'win32') expect(server[cb]).toBeTypeOf('function');
			else expect(server[cb]).toBeNull();
		} finally {
			client.destroy();
		}
	}, 10000);

	it('clears the HTTP handler on upgrade and rebinds after a declined upgrade', async () => {
		let upgraded;
		onSocket.push((socket) => { upgraded = socket; });
		const upgradedStatus = await new Promise((resolve, reject) => {
			const client = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
			let raw = '';
			const deadline = setTimeout(() => { client.destroy(); reject(new Error('upgrade timeout')); }, 5000);
			client.once(secure ? 'secureConnect' : 'connect', () => {
				client.write('GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n');
			});
			client.on('error', (error) => { clearTimeout(deadline); reject(error); });
			client.on('data', (chunk) => {
				raw += chunk.toString('latin1');
				if (raw.includes('\r\n\r\n')) { clearTimeout(deadline); client.destroy(); resolve(raw.split('\r\n')[0]); }
			});
		});
		expect(upgradedStatus).toContain('101');
		const handlerSym = Object.getOwnPropertySymbols(upgraded).find((s) => s.description === 'svelte-adapter-ws.dataHandler');
		expect(handlerSym).toBeDefined();
		expect(upgraded[handlerSym]).toBeNull();
		if (process.platform !== 'win32') {
			const slot = Object.getOwnPropertySymbols(upgraded).find((s) => s.description === 'kBufferCb');
			expect(upgraded[slot]).toBeNull();
			expect(Object.hasOwn(upgraded, 'pause')).toBe(false);
		}

		let declined;
		let pushedAfterDecline = 0;
		onSocket.push((socket) => {
			declined = socket;
			const push = socket.push;
			socket.push = function (chunk) { if (chunk !== null) pushedAfterDecline++; return push.call(this, chunk); };
		});
		const afterDecline = await new Promise((resolve, reject) => {
			const client = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
			const statuses = [];
			let pending = '';
			const deadline = setTimeout(() => { client.destroy(); reject(new Error('declined upgrade timeout: ' + statuses.length)); }, 5000);
			client.once(secure ? 'secureConnect' : 'connect', () => {
				client.write('GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nX-Decline: 1\r\n\r\n');
			});
			client.on('error', (error) => { clearTimeout(deadline); reject(error); });
			client.on('data', (chunk) => {
				pending += chunk.toString('latin1');
				for (;;) {
					const end = pending.indexOf('\r\n\r\n');
					if (end < 0) return;
					const head = pending.slice(0, end).split('\r\n');
					const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
					if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
					statuses.push(head[0] + ' ' + pending.slice(end + 4, end + 4 + length));
					pending = pending.slice(end + 4 + length);
					if (statuses.length === 1) {
						pushedAfterDecline = 0;
						client.write(request('/after-decline'));
					} else if (statuses.length === 2) {
						clearTimeout(deadline);
						client.destroy();
						resolve(statuses);
						return;
					}
				}
			});
		});
		expect(afterDecline).toEqual(['HTTP/1.1 401 Unauthorized Unauthorized', 'HTTP/1.1 200 OK /after-decline']);
		expect(declined).toBeDefined();
		expect(pushedAfterDecline).toBe(0);
	});

	it('answers nothing on a paused socket until it resumes', async () => {
		let server;
		let resumedAt = 0;
		let secondAt = 0;
		onSocket.push((socket) => { server = socket; });
		const targets = ['/one', '/two', '/three'];
		const step = (next) => {
			if (next === 1) {
				server.pause();
				setTimeout(() => { resumedAt = performance.now(); server.resume(); }, 150);
			} else if (next === 2) secondAt = performance.now();
		};
		expect(await sequential(runtime.port, secure, targets, step)).toEqual(targets.map((target) => 'HTTP/1.1 200 OK ' + target));
		expect(resumedAt).toBeGreaterThan(0);
		expect(secondAt).toBeGreaterThanOrEqual(resumedAt);
	});

	it('keeps concurrent connections and 64 KiB bodies apart', async () => {
		const runs = Array.from({ length: 8 }, (_, c) => Array.from({ length: 10 }, (_, i) => `/c${c}-${'x'.repeat(c * 50)}-${i}`));
		const results = await Promise.all(runs.map((targets) => sequential(runtime.port, secure, targets)));
		results.forEach((bodies, c) => expect(bodies).toEqual(runs[c].map((target) => 'HTTP/1.1 200 OK ' + target)));

		const bodies = Array.from({ length: 6 }, (_, c) => Array.from({ length: 3 }, (_, i) => {
			const buf = Buffer.allocUnsafe(64 * 1024);
			buf.fill((c * 31 + i * 7 + 1) & 255);
			buf.writeUInt32BE((c << 8) | i, 0);
			buf.writeUInt32BE((c << 8) | i, buf.length - 4);
			return buf;
		}));
		const echoed = await Promise.all(bodies.map((payloads) => postBodies(runtime.port, secure, payloads)));
		echoed.forEach((got, c) => got.forEach((buf, i) => expect(buf.equals(bodies[c][i])).toBe(true)));
	});

	it('echoes multi-read 256 KiB bodies and answers a following pipelined GET cleanly', async () => {
		const large = Buffer.allocUnsafe(256 * 1024);
		for (let i = 0; i < large.length; i++) large[i] = (i * 131 + 17) & 255;
		const small = Buffer.from('a'.repeat(4096));
		const echoed = await postBodies(runtime.port, secure, [small, large]);
		expect(echoed[0].equals(small)).toBe(true);
		expect(echoed[1].equals(large)).toBe(true);

		const pipelined = await new Promise((resolve, reject) => {
			const socket = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
			let pending = Buffer.alloc(0);
			const answers = [];
			const deadline = setTimeout(() => { socket.destroy(); reject(new Error('pipeline timeout: ' + answers.length)); }, 5000);
			socket.once(secure ? 'secureConnect' : 'connect', () => {
				const body = Buffer.alloc(4096, 0x42);
				socket.write(Buffer.concat([
					Buffer.from(`POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: ${body.length}\r\n\r\n`),
					body,
					Buffer.from(request('/after-post'))
				]));
			});
			socket.on('error', (error) => { clearTimeout(deadline); reject(error); });
			socket.on('data', (chunk) => {
				pending = Buffer.concat([pending, chunk]);
				for (;;) {
					const end = pending.indexOf('\r\n\r\n');
					if (end < 0) return;
					const head = pending.subarray(0, end).toString('latin1').split('\r\n');
					const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
					if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
					answers.push({ status: head[0], body: Buffer.from(pending.subarray(end + 4, end + 4 + length)) });
					pending = pending.subarray(end + 4 + length);
					if (answers.length === 2) { clearTimeout(deadline); socket.destroy(); resolve(answers); return; }
				}
			});
		});
		expect(pipelined[0].status).toBe('HTTP/1.1 200 OK');
		expect(pipelined[0].body.equals(Buffer.alloc(4096, 0x42))).toBe(true);
		expect(pipelined[1].status).toBe('HTTP/1.1 200 OK');
		expect(pipelined[1].body.toString('latin1')).toBe('/after-post');
	});

	it('refuses a large POST without Host cleanly without corrupting later connections', async () => {
		const raw = await new Promise((resolve, reject) => {
			const socket = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
			let out = '';
			const deadline = setTimeout(() => { socket.destroy(); reject(new Error('missing host timeout')); }, 5000);
			socket.once(secure ? 'secureConnect' : 'connect', () => {
				socket.write(Buffer.concat([
					Buffer.from('POST /echo HTTP/1.1\r\nContent-Length: 4096\r\n\r\n'),
					Buffer.alloc(4096, 0x58)
				]));
			});
			socket.on('data', (chunk) => { out += chunk.toString('latin1'); });
			socket.on('end', () => { clearTimeout(deadline); socket.destroy(); resolve(out); });
			socket.on('error', () => { clearTimeout(deadline); resolve(out); });
		});
		expect(raw).toContain('400 Bad Request');
		expect(await sequential(runtime.port, secure, ['/still-healthy'])).toEqual(['HTTP/1.1 200 OK /still-healthy']);
	});

	it('keeps err.rawPacket owned on HPE_HEADER_OVERFLOW when server.maxHeaderSize is below 4096', async () => {
		const prevMax = runtime.handler.server.maxHeaderSize;
		runtime.handler.server.maxHeaderSize = 512;
		/** @type {Buffer | null} */
		let captured = null;
		/** @type {Buffer | null} */
		let snapshot = null;
		const onClientError = (err) => {
			if (err?.code === 'HPE_HEADER_OVERFLOW' && Buffer.isBuffer(err.rawPacket)) {
				captured = err.rawPacket;
				snapshot = Buffer.from(err.rawPacket);
			}
		};
		runtime.handler.server.prependListener('clientError', onClientError);
		try {
			// Warm the socket onto the direct read buffer with one short request first.
			const overflowed = await new Promise((resolve, reject) => {
				const socket = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
				let pending = '';
				let stage = 0;
				const deadline = setTimeout(() => { socket.destroy(); reject(new Error('overflow timeout')); }, 5000);
				socket.once(secure ? 'secureConnect' : 'connect', () => socket.write(request('/warm-cap')));
				socket.on('error', () => { clearTimeout(deadline); resolve(pending); });
				socket.on('close', () => { clearTimeout(deadline); resolve(pending); });
				socket.on('data', (chunk) => {
					pending += chunk.toString('latin1');
					if (stage === 0 && pending.includes('/warm-cap')) {
						stage = 1;
						pending = '';
						socket.write(`GET /oversize HTTP/1.1\r\nHost: localhost\r\nX-Pad: ${'A'.repeat(700)}\r\n\r\n`);
					}
				});
			});
			expect(overflowed).toContain('431');
			expect(captured).not.toBeNull();
			// Issue a distinct request on another connection that reuses READ_BUFFER on POSIX.
			expect(await sequential(runtime.port, secure, ['/overwrite-' + 'Z'.repeat(300)])).toEqual(['HTTP/1.1 200 OK /overwrite-' + 'Z'.repeat(300)]);
			expect(captured.equals(snapshot)).toBe(true);
		} finally {
			runtime.handler.server.removeListener('clientError', onClientError);
			runtime.handler.server.maxHeaderSize = prevMax;
		}
	});

	it('clears declinedUpgrade after a multi-read Content-Length body on a declined upgrade', async () => {
		let serverSocket;
		onSocket.push((socket) => { serverSocket = socket; });
		const body = Buffer.alloc(4096, 0x6b);
		const echoed = await new Promise((resolve, reject) => {
			const socket = secure ? tls.connect({ host: '127.0.0.1', port: runtime.port, rejectUnauthorized: false }) : net.connect(runtime.port, '127.0.0.1');
			let pending = Buffer.alloc(0);
			const answers = [];
			const deadline = setTimeout(() => { socket.destroy(); reject(new Error('declined body timeout: ' + answers.length)); }, 5000);
			socket.once(secure ? 'secureConnect' : 'connect', () => {
				socket.write(request('/warm-decline'));
			});
			socket.on('error', (error) => { clearTimeout(deadline); reject(error); });
			socket.on('data', (chunk) => {
				pending = Buffer.concat([pending, chunk]);
				for (;;) {
					const end = pending.indexOf('\r\n\r\n');
					if (end < 0) return;
					const head = pending.subarray(0, end).toString('latin1').split('\r\n');
					const length = Number(head.find((line) => /^content-length:/i.test(line))?.split(':')[1]);
					if (!Number.isSafeInteger(length) || pending.length < end + 4 + length) return;
					answers.push(Buffer.from(pending.subarray(end + 4, end + 4 + length)));
					pending = pending.subarray(end + 4 + length);
					if (answers.length === 1) {
						socket.write(`POST /echo HTTP/1.1\r\nHost: localhost\r\nConnection: upgrade\r\nUpgrade: h2c\r\nContent-Length: ${body.length}\r\n\r\n`);
						setTimeout(() => socket.write(body), 30);
					} else if (answers.length === 2) {
						clearTimeout(deadline);
						const declinedSlot = serverSocket[Symbol.for('svelte-adapter-ws.declinedUpgrade')];
						socket.destroy();
						resolve({ echoed: answers[1], declinedSlot });
						return;
					}
				}
			});
		});
		expect(echoed.echoed.equals(body)).toBe(true);
		expect(echoed.declinedSlot).toBeUndefined();
	});
});

describe('request.signal Web Request integration', () => {
	it('links native Request internal signal for clone().clone(), new Request(request) and proxied fetch', async ({ onTestFinished }) => {
		const slot = Symbol.for('request-signal-web-integration');
		const httpMod = await import('node:http');
		let upstreamReceived = false;
		let upstreamSawAbort = false;
		const upstream = httpMod.createServer((_req, res) => {
			upstreamReceived = true;
			res.on('close', () => { if (!res.writableFinished) upstreamSawAbort = true; });
		});
		await new Promise((resolve) => upstream.listen(0, '127.0.0.1', resolve));
		onTestFinished(async () => {
			upstream.closeAllConnections();
			await new Promise((resolve) => upstream.close(resolve));
		});
		const upstreamPort = /** @type {import('node:net').AddressInfo} */ (upstream.address()).port;
		const prefix = 'SIGNAL_WEB_INT_';
		process.env[prefix + 'ORIGIN'] = `http://127.0.0.1:${upstreamPort}`;
		onTestFinished(() => {
			delete process.env[prefix + 'ORIGIN'];
			delete globalThis[slot];
		});
		const payload = buildRuntime({
			replace: { ENV_PREFIX: JSON.stringify(prefix), WS_ENABLED: 'false', WARMUP_PATHS: '[]' },
			serverSource: `
const slot = Symbol.for('request-signal-web-integration');
export class Server {
	async init() {}
	async respond(request) {
		const protoSignal = Object.getOwnPropertyDescriptor(Request.prototype, 'signal').get.call(request);
		const derived = new Request(request);
		const state = {
			request,
			derived,
			ownKeys: Object.keys(request),
			sameAsProto: protoSignal === request.signal,
			derivedAborted: false,
			doubleClonedAborted: false,
			fetchError: null
		};
		globalThis[slot] = state;
		derived.signal.addEventListener('abort', () => { state.derivedAborted = true; }, { once: true });
		try {
			await fetch(request);
		} catch (err) {
			state.fetchError = err?.name || String(err);
		}
		return new Response('done');
	}
}`
		});
		onTestFinished(payload.cleanup);
		const runtime = await bootRuntime(payload);
		onTestFinished(runtime.close);
		// Node 22 and 24 can collect a clone's abort controller between turns
		// even when the Request is retained. Clone just before the runtime's
		// response close listener propagates this socket's disconnect.
		runtime.handler.server.once('request', (_req, res) => {
			res.prependOnceListener('close', () => {
				const state = globalThis[slot];
				if (!state) return;
				const signal = state.request.clone().clone().signal;
				state.initiallyAborted = signal.aborted;
				signal.addEventListener('abort', () => { state.doubleClonedAborted = true; }, { once: true });
			});
		});
		const socket = net.connect(runtime.port, '127.0.0.1');
		onTestFinished(() => { socket.destroy(); });
		socket.on('error', () => {});
		socket.once('connect', () => socket.write('GET /proxy HTTP/1.1\r\nHost: localhost\r\n\r\n'));
		await expect.poll(() => upstreamReceived).toBe(true);
		const state = globalThis[slot];
		expect(state.ownKeys).toEqual([]);
		expect(state.sameAsProto).toBe(true);
		expect(state.derived.signal.aborted).toBe(false);
		socket.destroy();
		await expect.poll(() => state.derivedAborted).toBe(true);
		expect(state.initiallyAborted).toBe(false);
		await expect.poll(() => state.doubleClonedAborted).toBe(true);
		await expect.poll(() => state.fetchError).toBe('AbortError');
		await expect.poll(() => upstreamSawAbort).toBe(true);
	});
});
