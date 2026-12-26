// The app `createTestServer` serves real sockets with.
//
// The dispatch in src/testing.js is written against one app contract: `ws(path, behavior)`,
// route registration, `publish` / `numSubscribers`, and `listen(port, cb)`
// whose callback token carries the bound port and the close function. The
// simulator injects the in-memory implementation of that contract
// (src/runtime/sim-inmemory.js); this is the default implementation over a
// real node:http server + the `ws` library - the same transport the production
// runtime rides - so createTestServer serves real sockets a test can dial.
//
// The server-side socket surface honors this adapter's facade contract: the
// family tri-state send result (0 enqueued behind backpressure, 1 sent clean,
// 2 dropped past maxBackpressure) synthesized from `bufferedAmount`, and the
// throw-on-closed behavior with the facade's own closed-socket message. A
// handle stays valid through its close dispatch (the close context reads
// userData) and is invalidated when that dispatch returns, so the
// closed-socket races the dispatch hardens against (a hook awaiting while the
// client closes) throw here exactly as they do on the live facade.

import { createServer as createHttpServer } from 'node:http';
import { WebSocket, WebSocketServer } from 'ws';
import { canonicalizeAddress } from '../runtime/utils/address.js';
import { applicationCloseReason } from '../runtime/utils/close-frame.js';
import { topicsAfterClose } from '../runtime/utils/socket-receiver.js';
import { containMessageWorkFailure } from '../runtime/utils/message-admission.js';
import { WEBSOCKET_VERSION } from '../runtime/utils/ws-handshake.js';
import { monotonicNow, wallEpoch, setTimer, clearTimer, setImmediateTimer } from '../runtime/runtime.js';
import {
	ALLOW_HEADER, acceptsRequestLine, answerExpectations, applyShouldUpgradeCallback, assertWritableStatus,
	bodylessLength, countHttpRequest, endOpenTurns, missesHost, refuseUnparsedForbiddenMethods, resumeAfterDeclinedUpgrade,
	scanRawFraming, send400 as refuseHttp, sendHost400, sendRequestLine400, servePipelined, stageHeaders, takesWebSocketRoute, upgradeTurn
} from '../runtime/handler/http-helpers.js';
import { installHttpReads } from '../runtime/handler/proxy-protocol.js';
import { beginFragments, pingPayload, sendFragment, sendLastFragment, socketPayload, socketTopic } from '../runtime/handler/socket-payload.js';
import { closeDrainOptions, endBehindCloseFrame, holdPeerClose, normalizePeerClose, onPeerClose, releasePeerClose } from '../runtime/handler/ws-close.js';
import { CLOSED_MESSAGE } from '../runtime/handler/ws-facade.js';
import { writeUpgradeRefusal } from '../runtime/handler/upgrade-refusal.js';

const NODE_WS_OPEN = 1;

/** @param {string | undefined} ip */
function peerAddress(ip) {
	return canonicalizeAddress(ip || '127.0.0.1');
}

/**
 * @param {string | undefined} host
 * @param {{ inflightRequests: number }} http - counts the requests being answered
 */
export function createNodeApp(host, http) {
	// As production: only the WebSocket route's requests go to the 'upgrade'
	// listener; every other request asking to upgrade is an ordinary one, and
	// so is whatever the client pipelined behind it, on every node.
	/** @param {import('node:http').IncomingMessage} req */
	const shouldUpgradeCallback = (req) => {
		if (wss !== null && takesWebSocketRoute(req, wsPathN)) return true;
		resumeAfterDeclinedUpgrade(req);
		return false;
	};
	const httpServer = createHttpServer({ shouldUpgradeCallback, requireHostHeader: false });
	applyShouldUpgradeCallback(httpServer, shouldUpgradeCallback);
	installHttpReads(httpServer);
	// A method node's parser refuses is answered like the ones it accepts,
	// as on the production server.
	refuseUnparsedForbiddenMethods(httpServer);
	/** @type {any} */
	let behavior = {};
	let wsPathN = '/ws';
	/** @type {InstanceType<typeof WebSocketServer> | null} */
	let wss = null;
	/** @type {Map<string, (res: any, req: any) => void>} exact routes keyed 'METHOD /path' */
	const routes = new Map();
	/** @type {Array<{ method: string, prefix: string, handler: (res: any, req: any) => void }>} */
	const wildcards = [];
	/** @type {Set<import('ws').WebSocket>} sockets finishing their TCP close handshake after ws.end() */
	const closingSockets = new Set();
	/** @type {Map<string, Set<any>>} topic -> subscribed wrappers */
	const topicSockets = new Map();
	/** @type {WeakMap<import('node:http').IncomingMessage, Array<[string, string]>>} */
	const upgradeExtraHeaders = new WeakMap();

	// - Server-side socket wrapper -------------------------------------------

	function wrapServerSocket(rawWs, userData, onEnded) {
		/** Valid through the close dispatch; flipped when it returns. */
		let invalid = false;
		/** The close this server started, reported as production does. */
		/** @type {{ code: number, reason: Buffer } | null} */
		let serverEnd = null;
		/** @type {Set<string>} */
		const topics = new Set();
		let joined = false;
		const enc = new TextEncoder();
		// Drain as the facade synthesizes it: a send that leaves bytes buffered
		// marks the socket pressured, and the write callback that finds the
		// buffer empty runs the behaviour's drain once for that episode.
		let pressured = false;
		const onFlushed = () => {
			if (pressured && !invalid && rawWs.readyState === NODE_WS_OPEN && rawWs.bufferedAmount === 0) {
				pressured = false;
				behavior.drain?.(wrapper);
			}
		};
		// On the prototype, where the close guard looks for the transport's own `end`.
		const wrapper = Object.create({
			_topics: topics,
			_raw: rawWs,
			_serverEnd() { return serverEnd; },
			_invalidate() {
				invalid = true;
				for (const t of topics) {
					const set = topicSockets.get(t);
					if (set) { set.delete(wrapper); if (set.size === 0) topicSockets.delete(t); }
				}
				topics.clear();
			},
			getUserData() {
				// Survives the close, as the family's socket does: the userData
				// object outlives the handle, and a request or send on the closed
				// socket refuses at the send.
				return userData;
			},
			send(message, isBinary = false, _compress = false) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				if (rawWs.bufferedAmount >= behavior.maxBackpressure) {
					// Past the ceiling the frame is shed, exactly as the facade
					// sheds it.
					behavior.dropped?.(wrapper, message, isBinary);
					if (behavior.closeOnBackpressureLimit) rawWs.terminate();
					return 2;
				}
				const payload = typeof message === 'string' || message instanceof Uint8Array
					? message
					: socketPayload(message);
				rawWs.send(payload, { binary: !!isBinary }, onFlushed);
				if (rawWs.bufferedAmount > 0) {
					pressured = true;
					return 0;
				}
				return 1;
			},
			subscribe(topic) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				topics.add(topic);
				joined = true;
				let set = topicSockets.get(topic);
				if (!set) { set = new Set(); topicSockets.set(topic, set); }
				set.add(wrapper);
				return true;
			},
			unsubscribe(topic) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				topic = socketTopic(topic);
				if (!topics.delete(topic)) return false;
				const set = topicSockets.get(topic);
				if (set) { set.delete(wrapper); if (set.size === 0) topicSockets.delete(topic); }
				return true;
			},
			publish(topic, message, isBinary = false, compress = false) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				// Publishes only once it has been on a topic, as in production.
				const set = joined ? topicSockets.get(topic) : undefined;
				if (!set) return false;
				let reached = false;
				for (const peer of [...set]) {
					if (peer === wrapper || peer._raw.readyState !== NODE_WS_OPEN) continue;
					try { peer.send(message, isBinary, compress); reached = true; } catch {}
				}
				return reached;
			},
			isSubscribed(topic) {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw topicsAfterClose('isSubscribed');
				return topics.has(socketTopic(topic));
			},
			getTopics() {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw topicsAfterClose('getTopics');
				return [...topics];
			},
			getBufferedAmount() {
				if (invalid || rawWs.readyState !== NODE_WS_OPEN) throw new Error(CLOSED_MESSAGE);
				return rawWs.bufferedAmount || 0;
			},
			getRemoteAddress() {
				if (invalid) throw new Error(CLOSED_MESSAGE);
				const ip = peerAddress(rawWs._socket?.remoteAddress);
				const parts = ip.split('.');
				return parts.length === 4
					? new Uint8Array(parts.map((n) => Number(n) & 0xff)).buffer
					: new Uint8Array([127, 0, 0, 1]).buffer;
			},
			getRemoteAddressAsText() {
				if (invalid) throw new Error(CLOSED_MESSAGE);
				return enc.encode(peerAddress(rawWs._socket?.remoteAddress)).buffer;
			},
			getRemotePort() { return rawWs._socket?.remotePort ?? 0; },
			ping(message) {
				if (rawWs.readyState !== 1) throw new Error(CLOSED_MESSAGE);
				const payload = pingPayload(message);
				if (rawWs.bufferedAmount >= behavior.maxBackpressure) {
					if (behavior.closeOnBackpressureLimit) rawWs.terminate();
					return 2;
				}
				rawWs.ping(payload, false, onFlushed);
				if (rawWs.bufferedAmount === 0) return 1;
				pressured = true;
				return 0;
			},
			sendFirstFragment(message, binary = false, compress = false) {
				return beginFragments(this, message, binary, compress, behavior.maxBackpressure);
			},
			sendFragment,
			sendLastFragment,
			cork(fn) {
				if (invalid) throw new Error(CLOSED_MESSAGE);
				fn();
				return this;
			},
			// The same close rule as production, before anything is sent.
			end(code, reason) {
				const sent = applicationCloseReason(code, reason);
				const wasOpen = rawWs.readyState === NODE_WS_OPEN;
				if (serverEnd === null && wasOpen) {
					serverEnd = { code: code ?? 0, reason: sent === undefined ? Buffer.alloc(0) : Buffer.from(typeof sent === 'string' ? Buffer.from(sent) : sent) };
				}
				try {
					if (code === undefined) rawWs.close();
					else if (sent === undefined) rawWs.close(code);
					else rawWs.close(code, typeof sent === 'string' ? sent : Buffer.from(sent.buffer, sent.byteOffset, sent.byteLength));
					endBehindCloseFrame(rawWs);
				} catch { /* already gone */ }
				if (wasOpen) onEnded?.();
			},
			close() {
				const wasOpen = rawWs.readyState === NODE_WS_OPEN;
				try { rawWs.terminate(); } catch { /* already gone */ }
				if (wasOpen) onEnded?.(1006);
			}
		});
		return wrapper;
	}

	// - HTTP request/response doubles ----------------------------------------

	/** @param {import('node:http').IncomingMessage} nodeReq @param {string} pathname @param {string} query */
	function makeReqDouble(nodeReq, pathname, query) {
		const headers = nodeReq.headers;
		const req = {
			getHeader: (k) => {
				const v = headers[String(k).toLowerCase()];
				if (v === undefined) return '';
				return Array.isArray(v) ? v.join(', ') : v;
			},
			// Line by line as sent, so a repeated header can be seen.
			forEach: (fn) => {
				const raw = nodeReq.rawHeaders;
				for (let i = 0; i < raw.length; i += 2) fn(raw[i].toLowerCase(), raw[i + 1]);
			},
			setYield: (yielded) => { req.yielded = yielded; },
			yielded: false,
			getQuery: () => query,
			getUrl: () => pathname,
			getMethod: () => String(nodeReq.method || 'GET').toLowerCase()
		};
		return req;
	}

	/** @param {import('node:http').IncomingMessage} nodeReq @param {import('node:http').ServerResponse} nodeRes */
	function makeHttpResDouble(nodeReq, nodeRes) {
		let statusCode = 200;
		let statusText = 'OK';
		/** @type {Map<string, string | string[]>} */
		const pendingHeaders = new Map();
		let aborted = false;
		let ended = false;
		/**
		 * The staged headers are checked whole and set before the status is
		 * written, so a header node refuses throws with nothing committed - not
		 * the status, and for a 204 or 304 not the "no body" that writeHead
		 * decides first. `end()` drops a Trailer: this double never streams, and
		 * node refuses one on any other answer; the bodyless answer's callers
		 * pass none. The staged answer is dropped and
		 * the throw handed back to the caller, whose own failure path answers it
		 * the way the runtime's lanes do. A throw once the head is out is a peer
		 * that is gone, and is swallowed.
		 *
		 * @param {unknown} err
		 */
		const unstage = (err) => {
			if (nodeRes.headersSent) return;
			pendingHeaders.clear();
			statusCode = 200;
			statusText = 'OK';
			nodeRes.statusMessage = '';
			ended = false;
			throw err;
		};
		const res = {
			onAborted: (cb) => {
				nodeRes.on('close', () => {
					if (!ended) { aborted = true; try { cb(); } catch { /* observer */ } }
				});
			},
			cork: (fn) => { fn(); return res; },
			writeStatus: (s) => {
				const sp = String(s).indexOf(' ');
				const nextStatus = Number.parseInt(String(s), 10);
				assertWritableStatus(nextStatus);
				statusCode = nextStatus;
				statusText = sp === -1 ? '' : String(s).slice(sp + 1);
				return res;
			},
			writeHeader: (name, value) => {
				const key = String(name).toLowerCase();
				const existing = pendingHeaders.get(key);
				const own = Buffer.isBuffer(value) ? value : String(value);
				if (existing === undefined) pendingHeaders.set(key, own);
				else if (Array.isArray(existing)) existing.push(own);
				else pendingHeaders.set(key, [existing, own]);
				return res;
			},
			getRemoteAddressAsText: () =>
				new TextEncoder().encode(peerAddress(nodeReq.socket?.remoteAddress)).buffer,
			end: (body, closeConnection = false) => {
				if (aborted || ended) return res;
				ended = true;
				if (closeConnection) pendingHeaders.set('connection', 'close');
				try {
					// uWS derives the length from the body handed to end(), so a
					// facade that leaves it off answers chunked where the real
					// server answers with a length, and leaves a HEAD reply -
					// whose body node strips - with no size at all. An app
					// testing against this harness would be reading framing the
					// runtime does not produce. Only filled in when the caller
					// wrote none, and never on a status defined to carry no
					// body. There is no write() on this facade, so end() always
					// sees the whole body.
					if (
						!pendingHeaders.has('content-length') &&
						statusCode >= 200 && statusCode !== 204 && statusCode !== 304
					) {
						const bytes = body === undefined || body === null
							? 0
							: typeof body === 'string' ? Buffer.byteLength(body) : body.byteLength;
						pendingHeaders.set('content-length', String(bytes));
					}
					stageHeaders(nodeRes, [...pendingHeaders].filter(([k]) => k !== 'trailer'));
					nodeRes.writeHead(statusCode, statusText || undefined);
					if (body === undefined || body === null) nodeRes.end();
					// A string goes as bytes: node writes the header block together
					// with a string body in the body's encoding, which would encode a
					// header value stageHeaders spelled as UTF-8 bytes a second time.
					else if (typeof body === 'string') nodeRes.end(Buffer.from(body));
					else if (Buffer.isBuffer(body)) nodeRes.end(body);
					else nodeRes.end(Buffer.from(body));
				} catch (err) { unstage(err); }
				return res;
			},
			endWithoutBody: (reportedContentLength, closeConnection = false) => {
				if (aborted || ended) return res;
				ended = true;
				if (closeConnection) pendingHeaders.set('connection', 'close');
				try {
					// uWS writes the REPORTED length here, and with none reported
					// it writes neither Content-Length nor Transfer-Encoding. The
					// callers report none only where no length may be said (a
					// 204, a 304 or HEAD that declared none), and node frames
					// none of those, so the wire matches.
					if (typeof reportedContentLength === 'number' && !pendingHeaders.has('content-length')) {
						pendingHeaders.set('content-length', String(reportedContentLength));
					}
					stageHeaders(nodeRes, [...pendingHeaders]);
					nodeRes.writeHead(statusCode, statusText || undefined);
					nodeRes.end();
				} catch (err) { unstage(err); }
				return res;
			},
			onData: (cb) => {
				/** @type {Buffer[]} */
				const chunks = [];
				nodeReq.on('data', (c) => { chunks.push(c); });
				nodeReq.on('end', () => {
					const all = chunks.length ? Buffer.concat(chunks) : Buffer.alloc(0);
					const ab = all.buffer.slice(all.byteOffset, all.byteOffset + all.byteLength);
					try { cb(ab, true); } catch { /* handler error path owns it */ }
				});
			}
		};
		return res;
	}

	/** Node refuses a header value the response cannot carry. That request gets a 500. */
	const runRoute = (handler, res, req) => {
		try {
			handler(res, req);
		} catch {
			res.writeStatus('500 Internal Server Error');
			res.writeHeader('content-type', 'text/plain');
			res.end('Internal Server Error');
		}
	};

	/**
	 * @param {import('node:http').IncomingMessage} nodeReq
	 * @param {import('node:http').ServerResponse} nodeRes
	 */
	const serveHttp = (nodeReq, nodeRes) => {
		// As production: a request line the native tier does not read is refused
		// 400 before any route runs, and the connection ends with it.
		if (!acceptsRequestLine(nodeReq)) {
			sendRequestLine400(nodeRes);
			return;
		}
		if (missesHost(nodeReq)) {
			sendHost400(nodeReq, nodeRes);
			return;
		}
		const url = nodeReq.url || '/';
		const qi = url.indexOf('?');
		const pathname = qi === -1 ? url : url.slice(0, qi);
		const query = qi === -1 ? '' : url.slice(qi + 1);
		const method = String(nodeReq.method || 'GET').toUpperCase();
		const handler = routes.get(method + ' ' + pathname) ?? routes.get('ANY ' + pathname);
		const res = makeHttpResDouble(nodeReq, nodeRes);
		if (handler) {
			const req = makeReqDouble(nodeReq, pathname, query);
			runRoute(handler, res, req);
			if (!req.yielded) return;
		}
		for (const w of wildcards) {
			if ((w.method !== method && w.method !== 'ANY') || !pathname.startsWith(w.prefix)) continue;
			const req = makeReqDouble(nodeReq, pathname, query);
			runRoute(w.handler, res, req);
			if (!req.yielded) return;
		}
		// A path no route serves keeps its connection, so ambiguous framing has to
		// end it here too.
		if (scanRawFraming(nodeReq.rawHeaders) !== null) {
			refuseHttp(nodeRes, true);
			return;
		}
		// The default route writes its HTML payload on HEAD as well.
		/** @type {any} */ (nodeRes)._hasBody = true;
		res.writeStatus('404 File Not Found');
		res.end('<html><body><h1>File Not Found</h1><hr><i>uWebSockets/20 Server</i></body></html>');
	};
	// As production: pipelined requests are served in their connection's
	// order, or the connection closes.
	const handleRequest = (req, res) => {
		countHttpRequest(http, req, res);
		servePipelined(req, res, serveHttp);
	};
	httpServer.on('request', handleRequest);
	answerExpectations(httpServer, handleRequest);

	// - The upgrade path ------------------------------------------------------

	/** @param {import('node:stream').Duplex} socket @param {number} status @param {string} text @param {Array<[string, string]>} headers */
	function writeRawRefusal(socket, status, text, headers) {
		const line = { 400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden', 404: 'Not Found', 426: 'Upgrade Required', 429: 'Too Many Requests', 500: 'Internal Server Error', 503: 'Service Unavailable', 504: 'Gateway Timeout' }[status] || 'Error';
		let head = `HTTP/1.1 ${status} ${line}\r\nConnection: close\r\n`;
		let hasType = false;
		for (const [name, value] of headers) {
			if (name.toLowerCase() === 'content-type') hasType = true;
			head += `${name}: ${value}\r\n`;
		}
		if (!hasType) head += 'Content-Type: text/plain\r\n';
		// As production: a refusal carries the server's Date too.
		head += 'Date: ' + new Date(wallEpoch()).toUTCString() + '\r\n'; // determinism-allow: formats the injected wall clock
		try {
			socket.write(head + `Content-Length: ${Buffer.byteLength(text)}\r\n\r\n` + text);
		} catch { /* peer already gone */ }
		socket.destroy();
	}

	/**
	 * The upgrade res double: usable across an admission hook's await (node
	 * parks the raw socket until we answer), refusals write a raw HTTP
	 * response, and `upgrade()` completes the handshake through the ws server.
	 */
	function makeUpgradeResDouble(nodeReq, socket, head, onSocketError) {
		let statusCode = 500;
		/** @type {Array<[string, string]>} headers written before end/upgrade */
		const pendingHeaders = [];
		let aborted = false;
		let settled = false;
		/** @type {(() => void) | null} */
		let abortedCb = null;
		const markAborted = () => {
			if (!settled && !aborted) { aborted = true; try { abortedCb?.(); } catch { /* observer */ } }
		};
		socket.on('close', markAborted);
		socket.on('end', markAborted);
		const res = {
			onAborted: (cb) => {
				abortedCb = cb;
				// Node parks upgrade sockets paused; resume so a peer FIN/RST
				// reaches the close/end listeners while async upgrade work runs.
				if (!settled && !aborted) socket.resume();
			},
			cork: (fn) => { fn(); return res; },
			writeStatus: (s) => { statusCode = Number.parseInt(String(s), 10) || 500; return res; },
			writeHeader: (name, value) => { pendingHeaders.push([String(name), String(value)]); return res; },
			getRemoteAddressAsText: () =>
				new TextEncoder().encode(peerAddress(nodeReq.socket?.remoteAddress)).buffer,
			end: (body) => {
				if (aborted || settled) return res;
				settled = true;
				writeRawRefusal(socket, statusCode, body == null ? '' : String(body), pendingHeaders);
				return res;
			},
			writeRefusal: (refusal) => {
				if (aborted || settled) return res;
				settled = true;
				writeUpgradeRefusal(socket, refusal);
				return res;
			},
			upgrade: (userData, _secKey, _secProtocol, _secExtensions, _context) => {
				if (aborted || settled) return;
				settled = true;
				// Headers written before the upgrade (the 101 + upgradeResponse
				// path) ride the handshake via the ws server's headers event.
				const extra = pendingHeaders.filter(([name]) => name.toLowerCase() !== 'content-type');
				if (extra.length > 0) upgradeExtraHeaders.set(nodeReq, extra);
				const ud = userData && typeof userData === 'object' ? userData : {};
				wss.handleUpgrade(nodeReq, socket, head, (rawWs) => {
					// ws owns the socket's error handling from here on.
					socket.removeListener('error', onSocketError);
					openNodeConnection(rawWs, ud);
				});
			}
		};
		return res;
	}

	function openNodeConnection(rawWs, userData) {
		// The error listener attaches before anything can close the socket - a
		// peer RST must never become an uncaught emitter throw. Oversize-frame
		// closes are the receiver cap doing its job, not an error to log.
		rawWs.on('error', (err) => {
			if (err?.code !== 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH') {
				console.error('[svelte-adapter-ws/runtime.testing] connection error:', err);
			}
		});
		let closed = false;
		let idleTimer = null;
		function finishClose(peerCode, peerReason) {
			if (closed) return;
			closed = true;
			// The close frames and the TCP end are still in flight.
			if (rawWs.readyState === 2) closingSockets.add(rawWs);
			const { code, reason } = wrapper._serverEnd() ?? normalizePeerClose(peerCode, peerReason);
			if (idleTimer !== null) { clearTimer(idleTimer); idleTimer = null; }
			const reasonBuf = reason || Buffer.alloc(0);
			const reasonAB = reasonBuf.buffer.slice(reasonBuf.byteOffset, reasonBuf.byteOffset + reasonBuf.byteLength);
			try {
				behavior.close?.(wrapper, code, reasonAB);
			} finally {
				// The handle outlives the socket only through its close
				// dispatch; from here every accessor throws the facade's
				// closed-socket message.
				wrapper._invalidate();
			}
		}

		const wrapper = wrapServerSocket(rawWs, userData, (code = 0) => {
			finishClose(code, Buffer.alloc(0));
		});

		// Idle reaping: the `ws` transport has no built-in idle timeout, so a
		// timer plus ping/pong stands in, exactly as the production runtime
		// does. A live peer answers the half-interval ping and the deadline
		// never fires; a vanished peer is terminated at the timeout.
		const idleTimeoutS = typeof behavior.idleTimeout === 'number' ? behavior.idleTimeout : 120;
		const sendPings = behavior.sendPingsAutomatically !== false;
		let lastActivity = monotonicNow();
		if (idleTimeoutS > 0 && !closed) {
			const halfMs = (idleTimeoutS * 1000) / 2;
			const idleTick = () => {
				idleTimer = null;
				if (rawWs.readyState !== NODE_WS_OPEN) return;
				const idleFor = monotonicNow() - lastActivity;
				if (idleFor >= idleTimeoutS * 1000) {
					try { rawWs.terminate(); } catch { /* closing */ }
					return;
				}
				if (sendPings && idleFor >= halfMs) {
					try { rawWs.ping(); } catch { /* closing */ }
				}
				idleTimer = setTimer(idleTick, halfMs);
				if (typeof idleTimer?.unref === 'function') idleTimer.unref();
			};
			idleTimer = setTimer(idleTick, halfMs);
			if (typeof idleTimer?.unref === 'function') idleTimer.unref();
		}
		rawWs.on('pong', () => { lastActivity = monotonicNow(); });

		rawWs.on('message', (raw, isBinary) => {
			if (closed) return;
			endOpenTurns();
			holdPeerClose(rawWs);
			setImmediateTimer(releasePeerClose, rawWs);
			lastActivity = monotonicNow();
			const buf = Buffer.isBuffer(raw)
				? raw
				: Array.isArray(raw) ? Buffer.concat(raw) : Buffer.from(raw);
			// The hooks read an ArrayBuffer of their own, not a slice of a read buffer.
			const message = buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength);
			Promise.resolve(behavior.message?.(wrapper, message, !!isBinary)).catch((err) => {
				containMessageWorkFailure(wrapper, err);
			});
		});

		rawWs.on('close', (peerCode, peerReason) => {
			closingSockets.delete(rawWs);
			finishClose(peerCode, peerReason);
		});
		onPeerClose(rawWs, finishClose);

		behavior.open?.(wrapper);
	}

	httpServer.on('upgrade', (nodeReq, socket, head) => {
		// Own the socket's error event for the whole admission window - until
		// the handshake completes nothing else is listening, and one RST from
		// an unauthenticated client must not take the process down.
		const onSocketError = () => socket.destroy();
		socket.on('error', onSocketError);
		const dispatch = () => {
			// As production: a handshake without a Host is refused as the
			// native tier refuses every Host-less request.
			if (missesHost(nodeReq)) {
				writeRawRefusal(socket, 400, 'Bad Request', []);
				return;
			}
			const url = nodeReq.url || '/';
			const qi = url.indexOf('?');
			const pathname = qi === -1 ? url : url.slice(0, qi);
			if (pathname !== wsPathN || wss === null) {
				writeRawRefusal(socket, 404, 'Not Found', []);
				return;
			}
			const query = qi === -1 ? '' : url.slice(qi + 1);
			const req = makeReqDouble(nodeReq, pathname, query);
			const res = makeUpgradeResDouble(nodeReq, socket, head, onSocketError);
			try {
				if (typeof behavior.upgrade === 'function') behavior.upgrade(res, req, {});
				else res.upgrade({}, '', '', '', {});
			} catch (err) {
				console.error('[svelte-adapter-ws/runtime.testing] upgrade dispatch threw:', err);
				res.end('Internal Server Error');
			}
		};
		// As production: a handshake waits its turn in the connection's line
		// and goes ahead once every HTTP answer before it is on the wire.
		endOpenTurns();
		const turn = upgradeTurn(nodeReq, socket);
		if (turn === null) {
			dispatch();
			return;
		}
		turn.then((ok) => {
			if (ok) dispatch();
			else socket.destroy();
		});
	});

	// - The app surface -------------------------------------------------------

	function route(method, path, handler) {
		if (path.endsWith('/*')) wildcards.push({ method, prefix: path.slice(0, -1), handler });
		else routes.set(method + ' ' + path, handler);
		return app;
	}

	const app = {
		ws(path, b) {
			wsPathN = path;
			behavior = b || {};
			wss = new WebSocketServer({
				noServer: true,
				// A frame waits until the one before it has finished its microtasks.
				allowSynchronousEvents: false,
				maxPayload: typeof behavior.maxPayloadLength === 'number' ? behavior.maxPayloadLength : 1024 * 1024,
				...closeDrainOptions(WebSocket, behavior.closeDrainTimeoutMs),
				perMessageDeflate: false,
				// Echo the client's offered subprotocol, as the production
				// runtime does: a client that offered one hard-fails its
				// handshake when the echo is missing.
				handleProtocols: (protocols) => {
					const first = protocols.values().next().value;
					return first === undefined ? false : first;
				}
			});
			// Mirrors production: the server's own Date follows the app's headers.
			wss.on('headers', (headers, req) => {
				const extra = upgradeExtraHeaders.get(req);
				if (extra) for (const [name, value] of extra) headers.push(`${name}: ${value}`);
				headers.push('Date: ' + new Date(wallEpoch()).toUTCString()); // determinism-allow: formats the injected wall clock
			});
			return app;
		},
		get(path, handler) { return route('GET', path, handler); },
		head(path, handler) { return route('HEAD', path, handler); },
		post(path, handler) { return route('POST', path, handler); },
		options(path, handler) { return route('OPTIONS', path, handler); },
		any(path, handler) { return route('ANY', path, handler); },
		publish(topic, message, isBinary = false, _compress = false) {
			const set = topicSockets.get(topic);
			if (!set) return false;
			// Whether the topic had a live subscriber, as production reports it: a
			// send shed behind backpressure still reached one.
			let reached = false;
			for (const w of [...set]) {
				try { w.send(message, isBinary, false); reached = true; } catch { /* closed mid-walk */ }
			}
			return reached;
		},
		countedSubscriber(ws, topic) {
			return topicSockets.get(topic)?.has(ws) && ws._raw.readyState === NODE_WS_OPEN;
		},
		numSubscribers(topic) {
			const set = topicSockets.get(topic);
			if (!set) return 0;
			let n = 0;
			for (const w of set) if (w._raw.readyState === NODE_WS_OPEN) n++;
			return n;
		},
		/** `listen(port, cb)` or `listen(host, port, cb)`; the host is the one of `createNodeApp`. */
		listen(...args) {
			const [port, cb] = args.slice(-2);
			const onError = (error) => cb(null, error);
			httpServer.once('error', onError);
			httpServer.listen({ port, host }, () => {
				httpServer.off('error', onError);
				const address = httpServer.address();
				const boundPort = address && typeof address === 'object' ? address.port : port;
				cb({
					port: boundPort,
					closingCount() { return closingSockets.size; },
					close() {
						httpServer.closeIdleConnections?.();
						// ws already tracks every accepted socket until its TCP close.
						for (const raw of wss?.clients ?? []) { try { raw.terminate(); } catch { /* already gone */ } }
						closingSockets.clear();
						httpServer.close();
						httpServer.closeAllConnections?.();
					}
				});
			});
			return app;
		}
	};

	return app;
}

// - Helpers of the request edge ------------------------------------------------
//
// The dispatch calls these on the response double above, with the names and
// arguments the request edge has for them.

/** The app counts the requests it is answering, so a route needs nothing around it. */
export function trackHttp(_counters, handler) {
	return handler;
}

export function onHttpAborted(res, callback) {
	res.onAborted(callback);
}

export function endText(res, text, headOnly, closeConnection = false) {
	if (headOnly) res.endWithoutBody(text.length, closeConnection);
	else res.end(text, closeConnection);
}

export function send400(res, headOnly = false, closeConnection = false) {
	res.cork(() => {
		res.writeStatus('400 Bad Request');
		res.writeHeader('content-type', 'text/plain');
		endText(res, 'Bad Request', headOnly, closeConnection);
	});
}

export function send405(res, headOnly = false, closeConnection = false) {
	res.cork(() => {
		res.writeStatus('405 Method Not Allowed');
		res.writeHeader('allow', ALLOW_HEADER);
		res.writeHeader('content-type', 'text/plain');
		endText(res, 'Method Not Allowed', headOnly, closeConnection);
	});
}

/** Whether the framing headers of a request are ambiguous, as `scanRawFraming` answers. */
export function scanFraming(req) {
	const raw = [];
	req.forEach((name, value) => raw.push(name, value));
	return scanRawFraming(raw);
}

export function sendFramingRefusal(res, headOnly = false) {
	send400(res, headOnly, true);
}

/** node:http drains the body of a request that is refused unread. */
export function refuseRequest(res, req, write) {
	if (scanFraming(req) !== null) sendFramingRefusal(res, req.getMethod() === 'head');
	else write(false);
}

export function sendHandshakeRefusal(res, status) {
	if (status === 400) {
		send400(res);
		return;
	}
	res.cork(() => {
		res.writeStatus('426 Upgrade Required');
		res.writeHeader('upgrade', 'websocket');
		res.writeHeader('connection', 'Upgrade');
		res.writeHeader('sec-websocket-version', WEBSOCKET_VERSION);
		res.writeHeader('content-type', 'text/plain');
		res.end('Upgrade Required');
	});
}

export function endBodyless(res, status, declaredLength, headOnly) {
	const length = bodylessLength(status, declaredLength, headOnly);
	if (length === null) res.endWithoutBody();
	else res.endWithoutBody(length);
}

/** What the dispatch asks of the listen socket. */
export const nodeListenSocket = {
	us_socket_local_port: (socket) => socket.port,
	us_listen_socket_close: (socket) => { socket.close(); }
};
