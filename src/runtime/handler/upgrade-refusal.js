// An unsuccessful WebSocket handshake returns to HTTP on the same socket.
// Node detached its parser before emitting upgrade; only that parser and its
// adapter hooks are reinstalled, without announcing another TCP connection.
import { STATUS_CODES, validateHeaderName, validateHeaderValue } from 'node:http';
import { createRequire } from 'node:module';
import { setImmediateTimer, wallEpoch } from '../runtime.js';
import { assertResponseStatus, bodylessLength } from './http-helpers.js';
import { readResponseBytes } from './response-body.js';
import { responseConnectionHeaders, responseContentLength, isResponseHopHeader } from '../utils/response-headers.js';
import { HANDSHAKE_OWNED_HEADER_NAMES, isUpgradeResponse } from '../utils/upgrade-headers.js';

let _connectionListener = null;
try {
	({ _connectionListener } = createRequire(import.meta.url)('_http_server'));
} catch {
	// Node internal absent on an alternate runtime; refused handshakes close instead of returning to HTTP.
}
const PARSER_READY = Symbol.for('svelte-adapter-ws.httpParserReady');
const refusals = new WeakMap();
const handshakeOwned = new Set(HANDSHAKE_OWNED_HEADER_NAMES);
const tagOf = (/** @type {unknown} */ value) => Object.prototype.toString.call(value);

/**
 * The Response an upgrade hook answered with instead of accepting, or null
 * when the result is user data. Neither a Response nor an Error describes a
 * user, so admitting one would open a socket for a client the hook meant to
 * turn away. A returned Error takes the path of a thrown one.
 *
 * The tag is compared beside `instanceof` because a polyfilled fetch or
 * another realm brings its own classes.
 *
 * @param {unknown} result
 * @returns {Response | null}
 */
export function upgradeRefusalResponse(result) {
	const value = isUpgradeResponse(result) ? /** @type {any} */ (result).userData : result;
	if (value === null || typeof value !== 'object') return null;
	if (value instanceof Error || tagOf(value) === '[object Error]') throw value;
	return value instanceof Response || tagOf(value) === '[object Response]' ? value : null;
}

/** Release the body of a refusal nobody will read. @param {unknown} result */
export function discardUpgradeRefusal(result) {
	try {
		const body = upgradeRefusalResponse(result)?.body;
		if (body && !body.locked) body.cancel().catch(() => {});
	} catch { /* a returned Error holds nothing open */ }
}

/**
 * @typedef {{ status: number, headers: Array<[string, string]>, body: Buffer | null, declaredLength: string | null }} UpgradeRefusal
 */

/**
 * Read a refusal completely, so a body that fails leaves the handshake
 * unanswered and the caller can still send its 500. `holder.cancelResponse`
 * stops the read, as in readResponseBytes.
 *
 * @param {Response} response
 * @param {{ cancelResponse?: (() => void) | null }} holder
 * @returns {Promise<UpgradeRefusal>}
 */
export async function readUpgradeRefusal(response, holder) {
	/** @type {number} */
	let status;
	/** @type {Array<[string, string]>} */
	const headers = [];
	/** @type {string | null} */
	let declaredLength = null;
	try {
		status = response.status;
		const source = response.headers;
		assertResponseStatus(status);
		const nominated = responseConnectionHeaders(source);
		const hasGetSetCookie = typeof source.getSetCookie === 'function';
		for (const [rawName, rawValue] of source) {
			const name = String(rawName).toLowerCase();
			if ((hasGetSetCookie && name === 'set-cookie') || name === 'content-length' || handshakeOwned.has(name) || isResponseHopHeader(name, nominated)) continue;
			validateHeaderName(name);
			const value = String(rawValue);
			validateHeaderValue(name, value);
			headers.push([name, value]);
		}
		if (hasGetSetCookie && !nominated?.has('set-cookie')) {
			for (const cookie of source.getSetCookie()) {
				const value = String(cookie);
				validateHeaderValue('set-cookie', value);
				headers.push(['set-cookie', value]);
			}
		}
		declaredLength = responseContentLength(source);
	} catch (error) {
		discardUpgradeRefusal(response);
		throw error;
	}
	const body = response.body ? await readResponseBytes(response.body, holder) : null;
	return { status, headers, body, declaredLength };
}

/**
 * @param {import('node:stream').Duplex} socket
 * @param {UpgradeRefusal} refusal
 */
export function writeUpgradeRefusal(socket, refusal) {
	refusals.delete(socket);
	if (socket.destroyed) return;
	const { status, headers, body, declaredLength } = refusal;
	const length = body !== null ? String(body.byteLength) : bodylessLength(status, declaredLength, false);
	let head = 'HTTP/1.1 ' + status + ' ' + (STATUS_CODES[status] ?? '') + '\r\n';
	for (const [name, value] of headers) {
		if (name === 'date') continue;
		head += name + ': ' + value + '\r\n';
	}
	head += 'date: ' + new Date(wallEpoch()).toUTCString() + '\r\n'; // determinism-allow: formats the injected wall clock
	if (length !== null) head += 'content-length: ' + length + '\r\n';
	head += 'connection: close\r\n\r\n';
	try {
		socket.end(Buffer.concat([Buffer.from(head, 'latin1'), body ?? Buffer.alloc(0)]), () => socket.destroy());
	} catch { socket.destroy(); }
}

/**
 * @param {import('node:net').Socket} socket
 * @param {Buffer} head
 * @param {() => void} onError
 */
export function prepareUpgradeRefusal(socket, head, onError) {
	const state = { head, onError };
	refusals.set(socket, state);
	return (nextHead) => { state.head = nextHead; };
}

/** @param {import('node:net').Socket} socket */
export function forgetUpgradeRefusal(socket) {
	refusals.delete(socket);
}

/**
 * @param {any} socket node's HTTP socket, including its owning server
 * @param {string} response
 * @param {boolean} closeConnection
 */
export function finishUpgradeRefusal(socket, response, closeConnection) {
	const state = refusals.get(socket);
	refusals.delete(socket);
	if (socket.destroyed) return;
	if (closeConnection || !state || !socket.server || typeof _connectionListener !== 'function') {
		try { socket.end(response, () => socket.destroy()); } catch { socket.destroy(); }
		return;
	}
	// Keep unread bytes queued while the refusal drains. HTTP begins again
	// only after this response, so its parser cannot overtake the handshake.
	socket.pause();
	try {
		socket.write(response, (error) => {
			if (error || socket.destroyed) { socket.destroy(); return; }
			try {
				socket.removeListener('error', state.onError);
				_connectionListener.call(socket.server, socket);
				socket.server.emit(PARSER_READY, socket);
				if (state.head.length) socket.unshift(state.head);
				socket.resume();
			} catch { socket.destroy(); }
		});
	} catch { socket.destroy(); }
}

// The native HTTP turn permits a microtask to finish admission, but closes
// when the next request reaches a hook that is still awaiting application
// work. Retain at most the first read while making that decision.
/**
 * @param {import('node:net').Socket} socket
 * @param {Buffer} head
 */
export function watchPendingUpgrade(socket, head) {
	let scheduled = false;
	let pending = true;
	let nextHead = head;
	const check = () => {
		scheduled = true;
		setImmediateTimer(() => { if (pending) socket.destroy(); });
	};
	const onData = (chunk) => {
		socket.pause();
		nextHead = nextHead.length ? Buffer.concat([nextHead, chunk]) : chunk;
		if (!scheduled) check();
	};
	if (head.length) check();
	socket.once('data', onData);
	socket.resume();
	return () => {
		socket.pause();
		socket.removeListener('data', onData);
		pending = false;
		return nextHead;
	};
}
