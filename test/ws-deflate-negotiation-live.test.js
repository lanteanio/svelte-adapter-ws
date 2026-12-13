import net from 'node:net';
import { AsyncLocalStorage } from 'node:async_hooks';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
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

it('compresses small text messages when compression is requested', async () => {
	const text = 'a short text message'.repeat(4);
	const { frame } = /** @type {any} */ (await exchange('permessage-deflate', text));
	expect(frame.opcode).toBe(1);
	expect(frame.rsv1).toBe(true);
	expect(zlib.inflateRawSync(Buffer.concat([frame.payload, TAIL]), {
		finishFlush: zlib.constants.Z_SYNC_FLUSH
	}).toString()).toBe(text);
});

it('reuses reset inflaters across peers with matching windows and limits in the caller context', async () => {
	const { wss } = await import(pathToFileURL(join(payload.dir, 'handler/realtime.js')).href);
	const clients = [];
	const scope = new AsyncLocalStorage();
	const reset = vi.spyOn(zlib.InflateRaw.prototype, 'reset');
	async function connect(bits) {
		const client = new WebSocket(server.origin.replace('http:', 'ws:') + '/ws', {
			perMessageDeflate: { clientMaxWindowBits: bits }
		});
		clients.push(client);
		await once(client, 'message');
		const peer = [...wss.clients].find((s) => s._socket.remotePort === client._socket.localPort);
		return peer._extensions['permessage-deflate'];
	}
	async function read(extension, text) {
		const bytes = zlib.deflateRawSync(Buffer.from(text), {
			windowBits: extension.params.client_max_window_bits, finishFlush: zlib.constants.Z_SYNC_FLUSH
		});
		const result = await scope.run(extension, () => new Promise((resolve, reject) => {
			extension.decompress(bytes.subarray(0, -4), true, (error, body) => {
				if (error) reject(error);
				else resolve({ body, caller: scope.getStore() });
			});
		}));
		expect(result.caller).toBe(extension);
		expect(result.body.toString()).toBe(text);
		expect(extension._inflate).toBeNull();
		return reset.mock.instances.at(-1);
	}
	try {
		const first = await connect(13);
		const second = await connect(13);
		const small = await connect(12);
		const shared = await read(first, TEXT);
		expect(shared).toBeTruthy();
		expect(await read(second, 'second')).toBe(shared);
		expect(await read(small, TEXT)).not.toBe(shared);
		second._maxPayload = 16;
		expect(await read(second, 'small')).not.toBe(shared);
		await expect(read(second, TEXT)).rejects.toMatchObject({ code: 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH' });
		expect(await read(first, TEXT)).toBe(shared);
		await Promise.all(Array.from({ length: 16 }, async (_, i) => {
			const extension = await connect(13);
			await read(extension, TEXT + i);
		}));
	} finally {
		reset.mockRestore();
		for (const client of clients) client.terminate();
	}
});

it('releases both native streams on a still-open socket after each compressed message', async () => {
	const { wss } = await import(pathToFileURL(join(payload.dir, 'handler/realtime.js')).href);
	const client = new WebSocket(server.origin.replace('http:', 'ws:') + '/ws', {
		perMessageDeflate: { threshold: 0 }
	});
	try {
		const welcome = once(client, 'message');
		await once(client, 'open');
		await welcome;
		const peer = [...wss.clients].find((s) => s._socket.remotePort === client._socket.localPort);
		const extension = peer._extensions['permessage-deflate'];
		expect(extension).toBeDefined();
		for (const text of [TEXT, TEXT + ' again']) {
			const message = once(client, 'message');
			client.send(text.slice(0, 1100), { compress: true, fin: false });
			await expect.poll(() => !!extension._inflate).toBe(true);
			client.send(text.slice(1100), { fin: true });
			const [frame] = await message;
			expect(frame.toString()).toBe(text);
			expect(extension._inflate).toBeNull();
			expect(extension._deflate).toBeNull();
		}
		expect(peer.readyState).toBe(WebSocket.OPEN);
	} finally {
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
	} finally {
		reset.mockRestore();
		scope.disable();
		for (const client of clients) client.terminate();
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
