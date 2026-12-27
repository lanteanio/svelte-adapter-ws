// @ts-check
// Closes the connection of a client that has stopped reading its answer, and
// keeps the one of a client that is still reading it when the server stops.
//
// Node keeps such a connection open for as long as the client does, with the
// open file, the buffers and the place among the requests in flight. A look
// at all connections every few seconds costs a request nothing.

import { Server as HttpServer } from 'node:http';
import { clearIntervalTimer, monotonicNow, setImmediateTimer, setIntervalTimer } from '../runtime.js';

const LOOK_MS = 10_000;
/** How long a connection stays open between two requests. Node adds a second. */
const IDLE_MS = 10_000;
/** How long nothing may leave the socket while something waits for it. */
const STALL_MS = 60_000;

/**
 * A proxy that gives up an idle connection after some seconds must do so before the
 * server does, or it sends the next request into a connection that has just closed.
 * After a request has held the event loop, the timers run before what has arrived
 * meanwhile is read, so an idle connection is closed only after a look at that.
 * @param {import('node:http').Server | import('node:https').Server} server
 */
export function closeIdleConnectionsLate(server) {
	server.keepAliveTimeout = IDLE_MS;
	server.on('timeout', (socket) => {
		const read = socket.bytesRead;
		setImmediateTimer(() => { if (socket.bytesRead === read) socket.destroy(); });
	});
}

/**
 * @param {import('node:http').Server | import('node:https').Server} server
 * @param {boolean} [websocket] - whether the server takes upgrades
 */
export function closeStalledResponses(server, websocket = false) {
	/** The bytes that had left each socket at the last look, and since when. @type {Map<import('node:net').Socket, { sent: number, since: number }>} */
	const open = new Map();
	/** @type {any} */
	let timer = null;

	function look() {
		const now = monotonicNow();
		for (const [socket, state] of open) {
			// TLS counts a write as pending until all of it is out. The socket
			// below it moves.
			const handle = /** @type {any} */ (socket)._handle;
			const native = handle?._parent ?? handle;
			const queued = native?.writeQueueSize ?? 0;
			if (native == null || (queued === 0 && socket.writableLength === 0)) {
				state.sent = -1;
				continue;
			}
			const sent = native.bytesWritten - queued;
			if (sent !== state.sent) {
				state.sent = sent;
				state.since = now;
			} else if (now - state.since >= STALL_MS) {
				socket.destroy();
			}
		}
	}

	/** @param {import('node:net').Socket} socket */
	function forget(socket) {
		if (!open.delete(socket)) return;
		socket.off('close', closed);
		if (open.size > 0) return;
		clearIntervalTimer(timer);
		timer = null;
	}

	/** @this {import('node:net').Socket} */
	function closed() { forget(this); }

	/** @param {import('node:net').Socket} socket */
	function watchForStall(socket) {
		if (socket.destroyed || open.has(socket)) return;
		open.set(socket, { sent: -1, since: 0 });
		socket.on('close', closed);
		if (timer === null) {
			timer = setIntervalTimer(look, LOOK_MS);
			timer.unref?.();
		}
	}
	server.on(server instanceof HttpServer ? 'connection' : 'secureConnection', watchForStall);
	// Node takes a connection for idle once the last answer was handed over, also
	// while its rest still waits for a slow visitor, and server.close() ends the idle
	// ones. Such an answer counts as unfinished until it is out. Since Node 26 a
	// connection counts as idle before its first request too. The stop waits for that
	// request, so the connection stays open here.
	server.closeIdleConnections = function closeIdleConnections() {
		/** @type {any[]} */
		const unsent = [];
		/** @type {any[]} */
		const unused = [];
		for (const /** @type {any} */ socket of open.keys()) {
			const answer = socket._httpMessage;
			if (answer === undefined) {
				socket._httpMessage = { finished: false };
				unused.push(socket);
			}
			if (socket.writableLength > 0 && answer?.finished) {
				answer.finished = false;
				unsent.push(answer);
			}
		}
		try { Object.getPrototypeOf(server).closeIdleConnections?.call(server); }
		finally {
			for (const answer of unsent) answer.finished = true;
			for (const socket of unused) socket._httpMessage = undefined;
		}
	};
	if (websocket) {
		// A WebSocket has its own limits.
		server.on('upgrade', (_req, socket) => forget(socket));
		// A refused handshake that keeps its connection returns to HTTP.
		server.on(Symbol.for('svelte-adapter-ws.httpParserReady'), watchForStall);
	}
}
