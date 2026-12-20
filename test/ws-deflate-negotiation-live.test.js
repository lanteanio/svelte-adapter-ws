import net from 'node:net';
import { AsyncLocalStorage } from 'node:async_hooks';
import { execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { join } from 'node:path';
import { WebSocket } from 'ws';
import zlib from 'node:zlib';
import { randomBytes } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

// permessage-deflate offers as browsers and small-window clients send them,
// each with the server window the client asked for. Every offer is accepted;
// the answer turns context takeover off in both directions and names a server
// window only when the client asked for one, carrying the client's own value.
const OFFERS = [
	['permessage-deflate; unknown=x', undefined],
	['permessage-deflate; client_max_window_bits=16', undefined],
	['permessage-deflate; server_max_window_bits=7', undefined],
	['permessage-deflate; server_max_window_bits=16', undefined],
	['permessage-deflate; server_max_window_bits=foo', undefined],
	['permessage-deflate; server_max_window_bits', undefined],
	['permessage-deflate; client_no_context_takeover=0', undefined],
	['permessage-deflate; unknown=x; server_max_window_bits="10"', 10],
	['permessage-deflate', undefined],
	['permessage-deflate; client_max_window_bits', undefined],
	['permessage-deflate; server_max_window_bits=11', 11],
	['permessage-deflate; server_max_window_bits=10', 10],
	['permessage-deflate; server_max_window_bits=8', 8],
	['permessage-deflate; client_max_window_bits=9; server_max_window_bits=9; server_no_context_takeover', 9]
];

// Long enough to split across two fragments.
const TEXT = Array.from({ length: 64 }, (_, i) => `deflate round trip line ${i % 7} of ${i}`).join('\n');
const TAIL = Buffer.from([0x00, 0x00, 0xff, 0xff]);
// 64 MiB in about 64 KiB.
const BOMB = zlib.deflateRawSync(Buffer.alloc(64 * 1024 * 1024, 0x61), { finishFlush: zlib.constants.Z_SYNC_FLUSH }).subarray(0, -4);

let payload;
let server;
beforeAll(async () => {
	payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0, compression: true }) },
		wsHandlerSource: `export function upgrade({ url }) {
	return url.endsWith('?plain=1') ? {
		__upgradeResponse: true, headers: { 'x-marker': 'unexpected' },
		kind: 'ordinary', userData: { kind: 'wrapped' }
	} : {};
}
export function message(ws, { data, isBinary }) {
	ws.send(ws.getUserData().kind ?? data, isBinary, true);
}
`
	});
	server = await bootRuntime(payload);
});
afterAll(async () => { await server?.close(); payload?.cleanup(); });

/** @param {string[]} head */
function negotiated(head) {
	const lines = head.filter((line) => line.toLowerCase().startsWith('sec-websocket-extensions:'));
	const [name, ...params] = (lines[0] ?? '').slice(lines[0]?.indexOf(':') + 1).split(';').map((part) => part.trim());
	return { lines, name, params };
}

/** @param {string[]} params @param {'client' | 'server'} side */
function windowBits(params, side) {
	const param = params.find((p) => p.startsWith(`${side}_max_window_bits=`));
	return param === undefined ? 15 : Number(param.slice(param.indexOf('=') + 1));
}

/** A masked, compressed, final text frame. @param {string} text @param {number} bits */
function compressedFrame(text, bits) {
	const deflated = zlib.deflateRawSync(Buffer.from(text), { windowBits: bits, finishFlush: zlib.constants.Z_SYNC_FLUSH });
	if (!deflated.subarray(-4).equals(TAIL)) throw new Error('sync flush did not end in an empty stored block');
	const body = deflated.subarray(0, deflated.length - 4);
	if (body.length > 0xffff) throw new Error('frame helper only writes 16-bit lengths');
	const mask = randomBytes(4);
	const header = body.length < 126
		? Buffer.from([0xc1, 0x80 | body.length])
		: Buffer.from([0xc1, 0x80 | 126, body.length >> 8, body.length & 0xff]);
	const masked = Buffer.from(body.map((byte, i) => byte ^ mask[i % 4]));
	return Buffer.concat([header, mask, masked]);
}

/** @param {Buffer} bytes */
function readFrame(bytes) {
	if (bytes.length < 2) return null;
	let length = bytes[1] & 0x7f;
	let offset = 2;
	if (length === 126) {
		if (bytes.length < 4) return null;
		length = bytes.readUInt16BE(2);
		offset = 4;
	} else if (length === 127) {
		if (bytes.length < 10) return null;
		length = Number(bytes.readBigUInt64BE(2));
		offset = 10;
	}
	if (bytes.length < offset + length) return null;
	return {
		fin: (bytes[0] & 0x80) !== 0,
		rsv1: (bytes[0] & 0x40) !== 0,
		opcode: bytes[0] & 0x0f,
		payload: bytes.subarray(offset, offset + length),
		size: offset + length
	};
}

/**
 * Upgrade with the exact offer, then send one compressed message and return
 * the first frame after the welcome. A refused upgrade returns the head only.
 * @param {string} offer
 */
function exchange(offer, text = TEXT) {
	return new Promise((resolve, reject) => {
		const socket = net.connect(server.port, '127.0.0.1');
		let bytes = Buffer.alloc(0);
		/** @type {string[] | undefined} */
		let head;
		const finish = (value, err) => {
			socket.destroy();
			if (err) reject(err);
			else resolve(value);
		};
		socket.setTimeout(5000, () => finish(undefined, new Error(`no answer to ${offer}`)));
		socket.on('error', (err) => finish(undefined, err));
		socket.on('connect', () => socket.write([
			'GET /ws HTTP/1.1', 'Host: localhost', 'Connection: Upgrade', 'Upgrade: websocket',
			'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==', 'Sec-WebSocket-Version: 13',
			`Sec-WebSocket-Extensions: ${offer}`, '', ''
		].join('\r\n')));
		socket.on('data', (chunk) => {
			bytes = Buffer.concat([bytes, chunk]);
			if (head === undefined) {
				const end = bytes.indexOf('\r\n\r\n');
				if (end === -1) return;
				head = bytes.subarray(0, end).toString('latin1').split('\r\n');
				bytes = bytes.subarray(end + 4);
				if (head[0] !== 'HTTP/1.1 101 Switching Protocols') return finish({ head });
				socket.write(compressedFrame(text, windowBits(negotiated(head).params, 'client')));
			}
			for (let frame = readFrame(bytes); frame !== null; frame = readFrame(bytes)) {
				bytes = bytes.subarray(frame.size);
				const welcome = !frame.rsv1 && frame.opcode === 1 && frame.payload.toString('utf8').startsWith('{"type":"welcome"');
				if (!welcome) return finish({ head, frame });
			}
		});
		socket.on('close', () => finish(undefined, new Error(`connection closed before an answer to ${offer}`)));
	});
}

describe('permessage-deflate negotiation on the built runtime', () => {
	it.each(OFFERS)('accepts %s and round-trips a compressed message', async (offer, serverBits) => {
		const { head, frame } = /** @type {any} */ (await exchange(offer));
		expect(head[0]).toBe('HTTP/1.1 101 Switching Protocols');
		const { lines, name, params } = negotiated(head);
		expect(lines).toHaveLength(1);
		expect(name).toBe('permessage-deflate');
		expect(params).toContain('server_no_context_takeover');
		expect(params).toContain('client_no_context_takeover');
		expect(params).not.toContain('server_max_window_bits=12');
		expect(params.filter((p) => p.startsWith('server_max_window_bits'))).toEqual(
			serverBits === undefined ? [] : [`server_max_window_bits=${serverBits}`]
		);
		expect(frame.opcode).toBe(1);
		expect(frame.fin).toBe(true);
		expect(frame.rsv1).toBe(true);
		const inflated = zlib.inflateRawSync(Buffer.concat([frame.payload, TAIL]), {
			windowBits: windowBits(params, 'server'),
			finishFlush: zlib.constants.Z_SYNC_FLUSH
		});
		expect(inflated.toString('utf8')).toBe(TEXT);
	});
});

it('echoes a short compressed request as plain text', async () => {
	const text = 'a short text message'.repeat(4);
	const { frame } = /** @type {any} */ (await exchange('permessage-deflate', text));
	expect(frame.opcode).toBe(1);
	expect(frame.rsv1).toBe(false);
	expect(frame.payload.toString()).toBe(text);
});

it.each(['direct', 'published'])('uses exact byte floors for %s writes on a negotiated connection', async mode => {
	const { client, peer } = await connect();
	try {
		const { wsWrappers } = await import(pathToFileURL(join(payload.dir, 'handler/state.js')).href);
		const { publishShared } = await import(pathToFileURL(join(payload.dir, 'handler/ws-facade.js')).href);
		const socket = wsWrappers.get(peer);
		const chunks = [];
		client._socket.on('data', chunk => chunks.push(chunk));
		const cases = [
			['a'.repeat(255), false, true, false],
			['a'.repeat(256), false, true, true],
			['\u20ac'.repeat(85), false, true, false],
			['\u20ac'.repeat(85) + 'b', false, true, true],
			['\u{1f600}'.repeat(64), false, true, true],
			[Buffer.alloc(38, 65), true, true, false],
			[Buffer.alloc(600, 66).subarray(89), true, true, false],
			[Buffer.alloc(600, 67).subarray(88), true, true, true],
			['B'.repeat(512), true, true, false],
			[Buffer.alloc(256, 68), false, true, false],
			[Buffer.alloc(512, 71), false, true, true],
			['n'.repeat(1024), false, false, false],
			[Buffer.alloc(1024, 69), true, false, false],
			['L'.repeat(24 * 1024), false, true, true],
			['after', false, true, false],
			[Buffer.alloc(512, 70), true, true, true]
		];
		const received = receive(client, cases.length);
		for (const [body, binary, compress] of cases) {
			const code = mode === 'direct' ? socket.send(body, binary, compress)
				: publishShared(socket, body, binary, compress, { frame: null });
			expect([0, 1]).toContain(code);
		}
		expect(await received).toEqual(cases.map(([body]) => body.toString()));
		let bytes = Buffer.concat(chunks);
		for (const [, binary, , compressed] of cases) {
			const frame = readFrame(bytes);
			expect(frame.opcode).toBe(binary ? 2 : 1);
			expect(frame.rsv1).toBe(compressed);
			bytes = bytes.subarray(frame.size);
		}
		expect(bytes.length).toBe(0);
	} finally { client.terminate(); }
});

it('corks only the plain burst until the microtask and flushes before close', async () => {
	const { client, peer } = await connect();
	try {
		const { wsWrappers } = await import(pathToFileURL(join(payload.dir, 'handler/state.js')).href);
		const socket = wsWrappers.get(peer);
		const received = receive(client, 6);
		const codes = [];
		for (let i = 0; i < 3; i++) codes.push(socket.send('t' + i, false, true));
		const textCork = peer._socket.writableCorked;
		const buffered = socket.getBufferedAmount();
		await Promise.resolve();
		const afterTurn = peer._socket.writableCorked;
		for (let i = 0; i < 3; i++) codes.push(socket.send(Buffer.from('b' + i), true, true));
		const binaryCork = peer._socket.writableCorked;
		const closed = once(client, 'close');
		socket.end(1000, 'done');
		expect(await received).toEqual(['t0', 't1', 't2', 'b0', 'b1', 'b2']);
		expect((await closed)[0]).toBe(1000);
		expect(codes).toEqual([1, 1, 1, 1, 1, 1]);
		expect(buffered).toBe(0);
		expect([textCork, afterTurn, binaryCork]).toEqual([1, 0, 1]);
	} finally { client.terminate(); }
});

/** Connect a ws client and return it with the server's side of the socket. */
async function connect(options = {}) {
	const { wss } = await import(pathToFileURL(join(payload.dir, 'handler/realtime.js')).href);
	const client = new WebSocket(server.origin.replace('http:', 'ws:') + '/ws', { perMessageDeflate: { threshold: 0 }, ...options });
	await once(client, 'message');
	const peer = [...wss.clients].find((s) => s._socket.remotePort === client._socket.localPort);
	return { client, peer, extension: peer._extensions['permessage-deflate'] };
}

/** The next `count` messages as text. @param {WebSocket} client */
function receive(client, count) {
	return new Promise((resolve, reject) => {
		const seen = [];
		const closed = (code) => reject(new Error('closed ' + code + ' after ' + seen.length + ' messages'));
		client.on('close', closed);
		client.on('message', function read(data) {
			seen.push(data.toString());
			if (seen.length < count) return;
			client.off('message', read);
			client.off('close', closed);
			resolve(seen);
		});
	});
}

/** A masked frame. @param {number} first The first header byte. @param {Buffer} body */
function frame(first, body) {
	const mask = randomBytes(4);
	const header = Buffer.alloc(body.length < 126 ? 2 : body.length < 65536 ? 4 : 10);
	header[0] = first;
	if (header.length === 2) header[1] = 0x80 | body.length;
	else if (header.length === 4) { header[1] = 0x80 | 126; header.writeUInt16BE(body.length, 2); }
	else { header[1] = 0x80 | 127; header.writeBigUInt64BE(BigInt(body.length), 2); }
	return Buffer.concat([header, mask, Buffer.from(body.map((byte, i) => byte ^ mask[i % 4]))]);
}
const TEXT_FRAME = 0x81, PING = 0x89, CONTINUED = 0x80, RSV1 = 0x40;
const deflated = (text) => zlib.deflateRawSync(text, { finishFlush: zlib.constants.Z_SYNC_FLUSH }).subarray(0, -4);

/** Run with a view of the inflaters the server created and those still open. */
async function watchInflaters(run) {
	const create = vi.spyOn(zlib, 'createInflateRaw');
	// ws links each stream to the extension that owns it. Leave out the clients'.
	const created = () => create.mock.results.map(({ value }) => value).filter((stream) =>
		Object.getOwnPropertySymbols(stream).every((key) => stream[key]?._isServer !== false));
	const open = () => created().filter((stream) => stream._handle && !stream.destroyed);
	try { return await run(created, open); }
	finally { create.mockRestore(); }
}

it('keeps the async zlib cap when another ws consumer chooses a larger one', () => {
	const helper = fileURLToPath(new URL('./helpers/ws-deflate-limit-child.mjs', import.meta.url));
	const output = execFileSync(process.execPath, [helper], { encoding: 'utf8', timeout: 30000 });
	expect(output).toContain('DEFLATE_LIMIT_OK');
});

it('bounds inflaters while every connection stays open after compressed messages', async () => {
	const peers = await Promise.all(Array.from({ length: 40 }, () => connect()));
	// Inflates past the inline limit on the event loop.
	const large = 'x'.repeat(200000);
	try {
		await watchInflaters(async (created, open) => {
			for (const text of [TEXT, 'short', large, '']) {
				await Promise.all(peers.map(async ({ client }, i) => {
					const answer = receive(client, 1);
					client.send(text + i);
					expect(await answer).toEqual([text + i]);
				}));
			}
			// Leave every connection in the middle of a compressed message.
			const bytes = deflated(TEXT);
			for (const { client } of peers) client._socket.write(frame(0x01 | RSV1, bytes.subarray(0, 20)));
			for (const { peer } of peers) await expect.poll(() => peer._receiver._fragmented).toBe(1);
			// One inflater on the event loop and one concurrency window of
			// pooled ones serve any number of connections.
			expect(created().length).toBeLessThanOrEqual(11);
			expect(open().length).toBeGreaterThan(0);
			expect(open().length).toBeLessThanOrEqual(11);
			for (const { extension } of peers) expect(extension._inflate).toBeNull();
		});
		await Promise.all(peers.map(async ({ client }) => {
			const answer = receive(client, 1);
			client._socket.write(frame(CONTINUED, deflated(TEXT).subarray(20)));
			expect(await answer).toEqual([TEXT]);
		}));
	} finally {
		for (const { client } of peers) client.terminate();
	}
}, 30000);

it('keeps order across inline, pooled, plain, fragmented and control frames', async () => {
	const { client } = await connect();
	const large = Array.from({ length: 12000 }, (_, i) => 'entry ' + i * 7919 % 10007).join();
	const split = deflated('fragmented ' + TEXT);
	const pongs = [];
	client.on('pong', (data) => pongs.push(data.toString()));
	try {
		for (let round = 0; round < 3; round++) {
			const answer = receive(client, 7);
			client._socket.write(Buffer.concat([
				frame(TEXT_FRAME | RSV1, deflated('first')),
				frame(TEXT_FRAME | RSV1, deflated(large)),
				frame(TEXT_FRAME, Buffer.from('plain')),
				frame(PING, Buffer.from('p' + round)),
				frame(TEXT_FRAME | RSV1, deflated('second')),
				frame(0x01 | RSV1, split.subarray(0, 7)),
				frame(PING, Buffer.from('q' + round)),
				frame(0x00, Buffer.alloc(0)),
				frame(CONTINUED, split.subarray(7)),
				frame(0x01, Buffer.from('plain ')),
				frame(CONTINUED, Buffer.from('parts')),
				// A final block is legal too and ends the zlib stream.
				frame(TEXT_FRAME | RSV1, Buffer.concat([zlib.deflateRawSync('final block'), Buffer.from([0])]))
			]));
			expect(await answer).toEqual(['first', large, 'plain', 'second', 'fragmented ' + TEXT, 'plain parts', 'final block']);
		}
		await expect.poll(() => pongs).toEqual(['p0', 'q0', 'p1', 'q1', 'p2', 'q2']);
	} finally {
		client.terminate();
	}
});

it.each([
	['a bomb in one frame', 1009, (bytes) => [frame(TEXT_FRAME | RSV1, bytes)]],
	['a fragmented bomb', 1009, (bytes) => [frame(0x01 | RSV1, bytes.subarray(0, 30000)), frame(CONTINUED, bytes.subarray(30000))]],
	['corrupt data', 1007, () => [frame(TEXT_FRAME | RSV1, Buffer.alloc(9, 0xff))]],
	['text that is not UTF-8', 1007, () => [frame(TEXT_FRAME | RSV1, deflated(Buffer.from([0xc3, 0x28])))]]
])('closes after %s and keeps serving other connections', async (_name, code, frames) => {
	const { client } = await connect();
	const other = await connect();
	try {
		const before = receive(other.client, 1);
		other.client.send('before');
		expect(await before).toEqual(['before']);
		const closed = once(client, 'close');
		for (const bytes of frames(BOMB)) client._socket.write(bytes);
		// A message behind the refused one is never delivered.
		client._socket.write(frame(TEXT_FRAME, Buffer.from('late')));
		client.on('message', (data) => { throw new Error('delivered ' + data); });
		expect((await closed)[0]).toBe(code);
		for (const text of ['after', TEXT, 'y'.repeat(100000)]) {
			const answer = receive(other.client, 1);
			other.client.send(text);
			expect(await answer).toEqual([text]);
		}
	} finally {
		client.terminate();
		other.client.terminate();
	}
});

it('accepts an inflated message of exactly the payload limit and refuses one byte more', async () => {
	const { client, extension } = await connect();
	const limit = extension._maxPayload;
	expect(limit).toBeGreaterThan(0);
	try {
		const answer = receive(client, 1);
		client.send('m'.repeat(limit));
		expect((await answer)[0].length).toBe(limit);
		const closed = once(client, 'close');
		client.send('m'.repeat(limit + 1));
		expect((await closed)[0]).toBe(1009);
	} finally {
		client.terminate();
	}
});

it('applies a limit below the inline output to inflated bytes', async () => {
	const { client, extension } = await connect();
	try {
		extension._maxPayload = 1000;
		const read = (length) => new Promise((resolve, reject) => {
			extension.decompress(deflated('z'.repeat(length)), true, (error, bytes) => error ? reject(error) : resolve(bytes.length));
		});
		expect(await read(1000)).toBe(1000);
		await expect(read(1001)).rejects.toMatchObject({ code: 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH' });
	} finally {
		client.terminate();
	}
});

it('survives peers that disappear while their messages are inflating', async () => {
	await watchInflaters(async (created, open) => {
		const peers = await Promise.all(Array.from({ length: 20 }, () => connect()));
		const large = deflated('w'.repeat(900000));
		await Promise.all(peers.map(({ client, peer }, i) => {
			const closed = once(peer, 'close');
			client.on('error', () => {});
			client._socket.write(Buffer.concat([frame(TEXT_FRAME | RSV1, large), frame(0x01 | RSV1, large.subarray(0, 50))]));
			if (i % 2) client._socket.end();
			else client.terminate();
			return closed;
		}));
		const { client } = await connect();
		try {
			for (const text of ['still here', 'v'.repeat(300000)]) {
				const answer = receive(client, 1);
				client.send(text);
				expect(await answer).toEqual([text]);
			}
			expect(open().length).toBeLessThanOrEqual(11);
		} finally {
			client.terminate();
		}
	});
});

it('stops reading a socket while one of its messages is inflating', async () => {
	const { client, peer, extension } = await connect();
	const { decompress } = extension;
	/** @type {any} */
	let release;
	extension.decompress = (data, fin, done) => {
		extension.decompress = decompress;
		decompress(data, fin, (...result) => { release = () => done(...result); });
	};
	try {
		const texts = Array.from({ length: 40 }, (_, i) => i + '-' + 'n'.repeat(50000));
		// Read at the server: an echo of this burst would pass maxBackpressure.
		const arrived = receive(peer, texts.length + 1);
		client.send('held');
		for (const text of texts) client.send(text, { compress: false });
		await expect.poll(() => !!release && peer._socket.isPaused()).toBe(true);
		expect(peer._receiver.writableLength).toBeLessThan(1024 * 1024);
		release();
		expect(await arrived).toEqual(['held', ...texts]);
	} finally {
		client.terminate();
	}
});

it('lets the event loop turn during a chain of messages that expand far', async () => {
	const { client, extension } = await connect();
	// About 90 bytes in, 60000 out: one socket read can carry hundreds.
	const bytes = deflated('e'.repeat(60000));
	let turned = -1;
	try {
		await new Promise((resolve, reject) => {
			let count = 0;
			setImmediate(() => { turned = count; });
			(function next(error) {
				if (error) return reject(error);
				if (count++ === 400) return resolve(undefined);
				extension.decompress(bytes, true, next);
			})();
		});
		expect(turned).toBeGreaterThan(0);
		expect(turned).toBeLessThan(40);
	} finally {
		client.terminate();
	}
});

it('inflates short messages in the same turn and stops trying ones that expand too far', async () => {
	const { client, extension } = await connect();
	const attempts = vi.spyOn(zlib.InflateRaw.prototype, '_processChunk');
	/** Whether the result was there before the event loop could turn. */
	const read = (bytes) => new Promise((resolve, reject) => {
		let turned = false;
		setImmediate(() => { turned = true; });
		extension.decompress(bytes, true, (error) => error ? reject(error) : resolve(!turned));
	});
	const short = deflated('short'), far = deflated('f'.repeat(200000));
	const dense = deflated(randomBytes(far.length * 2).toString('hex').slice(0, far.length * 2));
	expect(dense.length).toBeGreaterThan(far.length);
	try {
		expect(await read(short)).toBe(true);
		expect(await read(dense)).toBe(true);
		expect(attempts).toHaveBeenCalledTimes(2);
		expect(await read(far)).toBe(false);
		expect(await read(far)).toBe(false);
		expect(attempts).toHaveBeenCalledTimes(3);
		// Shorter messages stay inline, and one longer message that turns out
		// to fit brings the rest back.
		expect(await read(short)).toBe(true);
		expect(await read(dense)).toBe(false);
		expect(await read(dense)).toBe(true);
	} finally {
		attempts.mockRestore();
		client.terminate();
	}
});

it('delivers inflated messages in the context of the socket that received them', async () => {
	const { client, extension } = await connect();
	const scope = new AsyncLocalStorage();
	const read = (store, bytes, fin) => scope.run(store, () => new Promise((resolve, reject) => {
		extension.decompress(bytes, fin, (error, body) => error ? reject(error) : resolve([scope.getStore(), body.toString()]));
	}));
	try {
		const large = 'k'.repeat(90000);
		expect(await read('one', deflated('inline'), true)).toEqual(['one', 'inline']);
		expect(await read('two', deflated(large), true)).toEqual(['two', large]);
		const split = deflated(TEXT);
		expect(await read('three', split.subarray(0, 9), false)).toEqual(['three', '']);
		expect(await read('four', split.subarray(9), true)).toEqual(['four', TEXT]);
	} finally {
		scope.disable();
		client.terminate();
	}
});

it('reuses reset deflaters with matching windows and keeps fragmented sends separate', async () => {
	const { wss } = await import(pathToFileURL(join(payload.dir, 'handler/realtime.js')).href);
	const clients = [];
	const scope = new AsyncLocalStorage();
	const reset = vi.spyOn(zlib.DeflateRaw.prototype, 'reset');
	async function connect(bits) {
		const client = new WebSocket(server.origin.replace('http:', 'ws:') + '/ws', {
			perMessageDeflate: { serverMaxWindowBits: bits }
		});
		clients.push(client);
		await once(client, 'message');
		const peer = [...wss.clients].find((s) => s._socket.remotePort === client._socket.localPort);
		const extension = peer._extensions['permessage-deflate'];
		return { client, peer, extension };
	}
	function send(peer, fragment, fin) {
		return scope.run(peer, () => new Promise((resolve, reject) => {
			peer.send(fragment, { compress: true, fin }, (error) => {
				if (error) reject(error);
				else resolve(scope.getStore() === peer);
			});
		}));
	}
	async function complete({ client, peer, extension }, data, expected = data) {
		const message = once(client, 'message');
		expect(await send(peer, data, true)).toBe(true);
		const [bytes] = await message;
		expect(bytes.equals(Buffer.from(expected))).toBe(true);
		expect(extension._deflate).toBeNull();
	}
	try {
		const first = await connect(13);
		const second = await connect(13);
		const small = await connect(12);
		await complete(first, TEXT);
		const compressor = reset.mock.instances.at(-1);
		expect(compressor).toBeTruthy();
		await complete(second, TEXT);
		expect(reset.mock.instances.at(-1)).toBe(compressor);
		await complete(small, TEXT);
		expect(reset.mock.instances.at(-1)).not.toBe(compressor);

		// Incomplete messages have private streams. Interleave a different
		// socket's message and verify the continuation and the next message.
		await send(first.peer, TEXT, false);
		const fragment = first.extension._deflate;
		expect(fragment).toBeTruthy();
		await complete(second, randomBytes(98000));
		expect(first.extension._deflate).toBe(fragment);
		await complete(first, ' done', TEXT + ' done');
		expect(fragment.destroyed).toBe(true);
		await complete(first, TEXT);

		// More peers than the concurrency limit, with every connection open.
		const group = await Promise.all(Array.from({ length: 16 }, () => connect(13)));
		await Promise.all(group.map((member, i) => complete(member, TEXT + i)));
		expect([...new Set(reset.mock.instances)].filter((stream) => !stream.destroyed).length).toBeLessThanOrEqual(10);

		// Larger concurrent sends go through the bounded async deflater pool.
		const bigPayload = 'p'.repeat(24 * 1024);
		await Promise.all(group.map((member, i) => complete(member, bigPayload + i)));
		expect([...new Set(reset.mock.instances)].filter((stream) => !stream.destroyed).length).toBeLessThanOrEqual(12);
	} finally {
		reset.mockRestore();
		scope.disable();
		for (const client of clients) client.terminate();
	}
});

it('handles a large burst of pipelined compressed frames in one TCP write without re-entering the receiver', async () => {
	const { client, peer } = await connect();
	const warnings = [];
	const errors = [];
	const onWarning = (w) => warnings.push(w);
	const onError = (e) => errors.push(e);
	process.on('warning', onWarning);
	peer.on('error', onError);
	try {
		const count = 200;
		const expected = Array.from({ length: count }, (_, i) => `pipelined compressed message #${i}`);
		const burst = Buffer.concat(expected.map((msg) => frame(TEXT_FRAME | RSV1, deflated(msg))));
		const answer = receive(client, count);
		client._socket.write(burst);
		expect(await answer).toEqual(expected);
		// The connection must still be healthy after the burst (no ERR_MULTIPLE_CALLBACK).
		const after = receive(client, 1);
		client.send('still alive after burst');
		expect(await after).toEqual(['still alive after burst']);
		expect(errors).toEqual([]);
		expect(warnings).toEqual([]);
	} finally {
		process.off('warning', onWarning);
		peer.off('error', onError);
		client.terminate();
	}
});

it('deflates short outbound messages in the same turn and preserves AsyncLocalStorage', async () => {
	const { client, extension } = await connect();
	const scope = new AsyncLocalStorage();
	const write = (store, payload) => scope.run(store, () => new Promise((resolve, reject) => {
		let turned = false;
		setImmediate(() => { turned = true; });
		extension.compress(payload, true, (error, bytes) => {
			if (error) return reject(error);
			const inflated = zlib.inflateRawSync(Buffer.concat([bytes, TAIL]), { finishFlush: zlib.constants.Z_SYNC_FLUSH });
			resolve({ sameTurn: !turned, store: scope.getStore(), text: inflated.toString('utf8') });
		});
	}));
	try {
		expect(await write('s1', 'short outbound message')).toEqual({ sameTurn: true, store: 's1', text: 'short outbound message' });
		expect(await write('s2', '')).toEqual({ sameTurn: true, store: 's2', text: '' });
		expect(await write('s3', Buffer.from('buffer payload'))).toEqual({ sameTurn: true, store: 's3', text: 'buffer payload' });
		const large = 'L'.repeat(24 * 1024);
		const big = await write('s4', large);
		expect(big.store).toBe('s4');
		expect(big.text).toBe(large);
	} finally {
		scope.disable();
		client.terminate();
	}
});

it('treats a plain upgrade marker as user data in the built runtime', async () => {
	const client = new WebSocket(server.origin.replace('http:', 'ws:') + '/ws?plain=1');
	try {
		const response = once(client, 'upgrade');
		const opened = once(client, 'open');
		const marker = new Promise((resolve) => client.on('message', (frame) => {
			if (!frame.toString().startsWith('{"type":"welcome"')) resolve(frame);
		}));
		const [res] = await response;
		await opened;
		expect(res.headers['x-marker']).toBeUndefined();
		client.send('check');
		const frame = await marker;
		expect(frame.toString()).toBe('ordinary');
	} finally {
		client.terminate();
	}
});
