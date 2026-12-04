import { WS_PLATFORM } from './runtime/utils/ws-symbols.js';
import { setOperationalEventSink } from './runtime/diagnostic.js';

export const DELIVERY_ENTRY_OVERHEAD = 128;
export const DELIVERY_SECRET_SENTINEL = 'SECRET_CREDENTIAL_DO_NOT_LEAK';

/**
 * Build a deterministic, synthetic, credential-free payload for a delivery
 * conformance action. Portable across JS, ws, bunserve, and C++ followers.
 *
 * @param {{
 *   frameClass?: 'application' | 'control',
 *   payloadId: string,
 *   binary?: boolean,
 *   topic?: string,
 *   sizeClass?: 'zero' | 'normal' | 'limit-adjacent',
 *   padBytes?: number,
 *   sizeBytes?: number,
 *   malformed?: boolean
 * }} action
 * @param {number} maxPendingBytes
 * @returns {{
 *   frameClass: 'application' | 'control',
 *   payloadId: string,
 *   binary: boolean,
 *   topic: string,
 *   payload: string | Uint8Array,
 *   sizeBytes: number,
 *   accountedBytes: number,
 *   malformed: boolean
 * }}
 */
export function materializeDeliveryPayload(action, maxPendingBytes) {
	const frameClass = action.frameClass === 'control' ? 'control' : 'application';
	const payloadId = String(action.payloadId);
	const topic = typeof action.topic === 'string' && action.topic.length > 0 ? action.topic : 'room';
	const binary = frameClass === 'application' && action.binary === true;
	const malformed = frameClass === 'application' && !binary && action.malformed === true;

	let payload;
	if (malformed) {
		// Unclosed JSON embedding a synthetic sentinel so invariant 10 verifies
		// parser errors never leak raw payload or credential text into diagnostics.
		payload = `{"topic":"${topic}","event":"ev","data":"${payloadId}:${DELIVERY_SECRET_SENTINEL}"`;
	} else if (frameClass === 'control') {
		if (action.sizeClass === 'zero' || action.sizeBytes === 0) {
			payload = '';
		} else {
			let pad = typeof action.padBytes === 'number' && action.padBytes >= 0 ? Math.floor(action.padBytes) : 0;
			if (action.sizeClass === 'limit-adjacent' && action.padBytes === undefined) {
				pad = Math.max(0, maxPendingBytes - DELIVERY_ENTRY_OVERHEAD - 40);
			}
			payload = pad > 0
				? JSON.stringify({ type: 'note', id: payloadId, p: 'c'.repeat(pad) })
				: JSON.stringify({ type: 'note', id: payloadId });
		}
	} else if (binary) {
		let len = typeof action.sizeBytes === 'number' && action.sizeBytes >= 0 ? Math.floor(action.sizeBytes) : 16;
		if (action.sizeClass === 'zero') len = 0;
		else if (action.sizeClass === 'limit-adjacent' && action.sizeBytes === undefined) {
			len = Math.max(1, maxPendingBytes - DELIVERY_ENTRY_OVERHEAD);
		}
		const bytes = new Uint8Array(len);
		const tag = payloadId.length > 0 ? payloadId.charCodeAt(payloadId.length - 1) & 0xff : 0x42;
		bytes.fill(tag);
		payload = bytes;
	} else {
		let pad = typeof action.padBytes === 'number' && action.padBytes >= 0 ? Math.floor(action.padBytes) : 0;
		if (action.sizeClass === 'zero') {
			payload = JSON.stringify({ topic, event: 'ev', data: '' });
		} else {
			if (action.sizeClass === 'limit-adjacent' && action.padBytes === undefined) {
				const baseLen = Buffer.byteLength(JSON.stringify({ topic, event: 'ev', data: payloadId + ':' }));
				pad = Math.max(0, Math.floor((maxPendingBytes - DELIVERY_ENTRY_OVERHEAD) / 2) - baseLen);
			}
			const data = pad > 0 ? payloadId + ':' + 'x'.repeat(pad) : payloadId;
			payload = JSON.stringify({ topic, event: 'ev', data });
		}
	}

	const sizeBytes = binary ? payload.byteLength : Buffer.byteLength(payload);
	const accountedBytes = (frameClass === 'application' && !binary ? 2 : 1) * sizeBytes + DELIVERY_ENTRY_OVERHEAD;
	return { frameClass, payloadId, binary, topic, payload, sizeBytes, accountedBytes, malformed };
}

/**
 * Execute portable actions against the supplied prepared-frame boundary.
 * Payload bytes, transport states and asynchronous decisions are virtual so
 * the same history can run against the queue primitive or an adapter worker.
 *
 * @param {{ maxPendingBytes: number, timeoutMs: number, closeOnOverflow: boolean, startEpoch: number }} cfg
 * @param {ReturnType<typeof import('./runtime/sim-core.js').createScheduler>} scheduler
 * @param {ReturnType<typeof import('./runtime/utils/delivery-authorization.js').createDeliveryAuthorization>} gate
 */
export function createDeliveryConformanceDriver(cfg, scheduler, gate) {
	/** @type {Map<string, any>} */
	const sockets = new Map();
	/** @type {Map<object, string>} */
	const socketIds = new Map();
	/** @type {Map<number, { resolve: (v: any) => void, reject: (e: any) => void, settled: boolean, connectionId: string, payloadId: string }>} */
	const pendingResolvers = new Map();
	/** @type {Map<string, { payloadId: string, acquires: number, releases: number, live: boolean }>} */
	const payloadRefs = new Map();
	/** @type {Array<{ connectionId: string, payloadId: string, frameClass: 'application' | 'control', at: number }>} */
	const sent = [];
	/** @type {Array<{ event: string, reason: string, closeCode: number | null, connectionId: string }>} */
	const diagnostics = [];
	/** @type {any[]} */
	const rawDiagnostics = [];

	const policy = {
		revision: 1,
		mode: 'allow-sync',
		/** @type {string[]} */
		deniedTopics: [],
		/** @type {any} */
		reentrantAction: null
	};

	let nextAuthId = 1;
	let generation = 1;
	let activeId = 'conn-1';
	/** @type {string | null} */
	let previousId = null;
	let controlPolicyCalls = 0;
	let doubleSettlements = 0;
	let forbiddenSendAttempts = 0;

	/** @type {WeakMap<object, { payloadId: string, frameClass: 'application' | 'control' }>} */
	const binaryPayloadMeta = new WeakMap();

	function registerPayloadMeta(conn, payload, meta) {
		if (typeof payload === 'string') {
			let list = conn.textPayloadMeta.get(payload);
			if (!list) conn.textPayloadMeta.set(payload, list = []);
			list.push(meta);
		} else {
			binaryPayloadMeta.set(payload, meta);
		}
	}

	function consumePayloadMeta(conn, payload) {
		if (typeof payload === 'string') {
			const list = conn.textPayloadMeta.get(payload);
			if (list && list.length > 0) return list.shift();
			return { payloadId: 'unknown', frameClass: 'application' };
		}
		return binaryPayloadMeta.get(payload) ?? { payloadId: 'unknown', frameClass: 'application' };
	}

	function acquireRef(payloadId) {
		const rec = payloadRefs.get(payloadId);
		if (rec) { rec.acquires++; rec.live = true; }
		else payloadRefs.set(payloadId, { payloadId, acquires: 1, releases: 0, live: true });
	}

	function releaseRef(payloadId) {
		const rec = payloadRefs.get(payloadId);
		if (!rec) { payloadRefs.set(payloadId, { payloadId, acquires: 0, releases: 1, live: false }); return; }
		rec.releases++;
		rec.live = false;
	}

	function releaseRemainingHeldFor(conn) {
		for (const pid of conn.heldIds) releaseRef(pid);
		conn.heldIds.length = 0;
		conn.textPayloadMeta.clear();
	}

	function makeSocket(id) {
		const conn = {
			id,
			closed: false,
			closing: false,
			closeCode: null,
			endCalls: 0,
			buffered: 0,
			heldIds: [],
			textPayloadMeta: new Map(),
			ws: null
		};
		const ws = {
			id,
			send(payload) {
				if (conn.closed) {
					forbiddenSendAttempts++;
					throw new Error('Invalid access of closed uWS.WebSocket');
				}
				const meta = consumePayloadMeta(conn, payload);
				const heldIdx = conn.heldIds.indexOf(meta.payloadId);
				if (heldIdx !== -1) {
					conn.heldIds.splice(heldIdx, 1);
					releaseRef(meta.payloadId);
				}
				sent.push({ connectionId: id, payloadId: meta.payloadId, frameClass: meta.frameClass, at: scheduler.now() });
				return 1;
			},
			getBufferedAmount() {
				if (conn.closed) throw new Error('Invalid access of closed uWS.WebSocket');
				return conn.buffered;
			},
			getUserData() {
				return { id, [WS_PLATFORM]: { requestId: id } };
			},
			end(code) {
				conn.endCalls++;
				if (conn.endCalls > 1) doubleSettlements++;
				if (!conn.closed) {
					conn.closed = true;
					conn.closing = false;
					conn.closeCode = code ?? 1000;
					gate.closed(ws);
					releaseRemainingHeldFor(conn);
				}
			},
			close() {
				if (!conn.closed) {
					conn.closed = true;
					conn.closing = false;
					conn.closeCode = 1006;
					gate.closed(ws);
					releaseRemainingHeldFor(conn);
				}
			},
			isSubscribed() { return true; }
		};
		conn.ws = ws;
		sockets.set(id, conn);
		socketIds.set(ws, id);
		return conn;
	}

	let active = makeSocket(activeId);

	const disposeSink = setOperationalEventSink((record) => {
		rawDiagnostics.push(record);
		if (record?.component !== 'runtime.delivery-authorization') return;
		diagnostics.push({
			event: record.event,
			reason: record.attributes?.reason ?? 'unknown',
			closeCode: record.attributes?.closeCode ?? null,
			connectionId: record.attributes?.requestId ?? activeId
		});
	});

	gate.configure((ws, delivery) => {
		if (delivery && delivery.kind === undefined) controlPolicyCalls++;
		const connId = socketIds.get(ws) ?? activeId;
		const conn = sockets.get(connId);
		const reentrant = policy.reentrantAction;
		if (reentrant !== null) {
			policy.reentrantAction = null;
			if (reentrant.type === 'close' && reentrant.mode === 'direct') {
				ws.end(reentrant.code ?? 4401, 'policy-close');
			} else if (reentrant.type === 'close') {
				gate.end(ws, reentrant.code ?? 4001, reentrant.reason ?? 'closing');
				if (conn && !conn.closed) conn.closing = true;
			} else if (reentrant.type === 'enqueue') {
				const nestedFrame = materializeDeliveryPayload(reentrant, cfg.maxPendingBytes);
				if (conn && !conn.closed) {
					registerPayloadMeta(conn, nestedFrame.payload, { payloadId: nestedFrame.payloadId, frameClass: nestedFrame.frameClass });
					const neededHeldWrites = nestedFrame.frameClass === 'control' ? 1 : 2;
					let heldWrites = 0;
					let isHeld = false;
					const nestedReceipt = {
						status: 2,
						get held() { return isHeld; },
						set held(v) {
							isHeld = Boolean(v);
							if (v === true) {
								heldWrites++;
								if (heldWrites === neededHeldWrites) {
									acquireRef(nestedFrame.payloadId);
									conn.heldIds.push(nestedFrame.payloadId);
								}
							}
						},
						onDrop() {}
					};
					if (nestedFrame.frameClass === 'control') {
						gate.control(ws, nestedFrame.payload, false, nestedReceipt);
					} else {
						gate.send(ws, nestedFrame.payload, nestedFrame.binary, false, nestedFrame.topic, null, nestedReceipt);
					}
					gate.deferOperation(() => {
						if (heldWrites < neededHeldWrites && !conn.closed && typeof nestedFrame.payload === 'string') {
							const list = conn.textPayloadMeta.get(nestedFrame.payload);
							if (list) {
								const idx = list.findIndex((m) => m.payloadId === nestedFrame.payloadId);
								if (idx !== -1) list.splice(idx, 1);
							}
						}
					});
				}
			}
		}
		if (policy.deniedTopics.includes(delivery.topic)) return false;
		if (policy.mode === 'allow-sync') return true;
		if (policy.mode === 'deny-sync') return false;
		if (policy.mode === 'throw-sync') throw new Error('policy-error');
		if (policy.mode === 'invalid-sync') return /** @type {any} */ ('not-a-boolean');
		const authId = nextAuthId++;
		return new Promise((resolve, reject) => {
			pendingResolvers.set(authId, {
				resolve,
				reject,
				settled: false,
				connectionId: connId,
				payloadId: typeof delivery.data === 'string' ? delivery.data.split(':', 1)[0] : 'bin'
			});
		});
	}, { maxPendingBytes: cfg.maxPendingBytes, timeoutMs: cfg.timeoutMs });

	async function step(action) {
		let outcome = {};
		switch (action.type) {
			case 'enqueue': {
				const frame = materializeDeliveryPayload(action, cfg.maxPendingBytes);
				const receipt = { held: false, status: 2 };
				const wasClosed = active.closed;
				if (!wasClosed) {
					registerPayloadMeta(active, frame.payload, { payloadId: frame.payloadId, frameClass: frame.frameClass });
				}
				try {
					let status;
					if (frame.frameClass === 'control') {
						status = gate.control(active.ws, frame.payload, false, receipt);
						if (status === 0 && !active.closed) {
							acquireRef(frame.payloadId);
							active.heldIds.push(frame.payloadId);
						} else if (status === 2 && typeof frame.payload === 'string') {
							const list = active.textPayloadMeta.get(frame.payload);
							if (list) list.pop();
						}
					} else {
						const beforeAuth = nextAuthId;
						status = gate.send(active.ws, frame.payload, frame.binary, false, frame.topic, null, receipt);
						if (status === 0 && !active.closed && receipt.held) {
							acquireRef(frame.payloadId);
							active.heldIds.push(frame.payloadId);
						} else if (status === 2 && typeof frame.payload === 'string') {
							const list = active.textPayloadMeta.get(frame.payload);
							if (list) list.pop();
						}
						if (nextAuthId > beforeAuth) outcome.authId = nextAuthId - 1;
					}
					outcome.status = status;
				} catch {
					outcome.status = 'closed-error';
				}
				await scheduler.drainMicrotasks();
				break;
			}
			case 'policyChange': {
				policy.revision++;
				if (action.mode !== undefined) policy.mode = action.mode;
				if (Array.isArray(action.deniedTopics)) policy.deniedTopics = [...action.deniedTopics];
				if (action.reentrantAction !== undefined) policy.reentrantAction = action.reentrantAction;
				outcome = { policyRevision: policy.revision };
				break;
			}
			case 'transport': {
				if (!active.closed) {
					if (action.state === 'blocked') {
						active.buffered = typeof action.bufferedBytes === 'number' && action.bufferedBytes > 0 ? action.bufferedBytes : 64;
						outcome = { bufferedBytes: active.buffered, drained: true };
					} else {
						active.buffered = 0;
						const drained = gate.drain(active.ws);
						await scheduler.drainMicrotasks();
						outcome = { bufferedBytes: 0, drained };
					}
				} else {
					outcome = { bufferedBytes: 0, drained: false };
				}
				break;
			}
			case 'resolve': {
				const targetAuthId = action.authId ?? [...pendingResolvers.entries()].find(([, v]) => v.connectionId === activeId && !v.settled)?.[0] ?? null;
				const rec = targetAuthId !== null ? pendingResolvers.get(targetAuthId) : null;
				if (!rec || rec.settled) {
					outcome = { settled: false, ignored: true };
					break;
				}
				rec.settled = true;
				if (action.outcome === 'allow') rec.resolve(true);
				else if (action.outcome === 'deny') rec.resolve(false);
				else if (action.outcome === 'reject') rec.reject(new Error('async-policy-rejection'));
				else rec.resolve('invalid-non-boolean');
				await scheduler.drainMicrotasks();
				outcome = { settled: true };
				break;
			}
			case 'advance': {
				const target = action.toDeadline === true
					? (action._modelTargetNow ?? (scheduler.now() + (action.deltaMs ?? 1)))
					: scheduler.now() + Math.max(0, Number(action.deltaMs) || 0);
				await scheduler.advanceTo(target);
				outcome = { nowMs: scheduler.now() };
				break;
			}
			case 'close': {
				const mode = action.mode ?? 'peer';
				if (!active.closed) {
					if (mode === 'graceful') {
						if (gate.pendingBytes(active.ws) > 0 || gate.holding > 0) active.closing = true;
						gate.end(active.ws, action.code ?? 4001, action.reason ?? 'closing');
					} else if (mode === 'abrupt') {
						active.ws.close();
					} else {
						active.ws.end(action.code ?? 1000, action.reason ?? 'peer-close');
					}
				}
				await scheduler.drainMicrotasks();
				outcome = { closed: active.closed };
				break;
			}
			case 'replace': {
				if (!active.closed) active.ws.end(1000, 'replaced');
				previousId = activeId;
				generation++;
				activeId = action.connectionId ?? ('conn-' + generation);
				active = makeSocket(activeId);
				await scheduler.drainMicrotasks();
				outcome = { connectionId: activeId };
				break;
			}
			case 'lateDrain': {
				const id = action.targetConnectionId ?? previousId ?? activeId;
				const conn = sockets.get(id);
				const drained = conn ? gate.drain(conn.ws) : false;
				await scheduler.drainMicrotasks();
				outcome = { drained };
				break;
			}
			default:
				throw new TypeError('Unknown delivery conformance action: ' + String(action.type));
		}
		return outcome;
	}

	function snapshot() {
		const closeCodes = {};
		const lifecycles = {};
		for (const [id, c] of sockets) {
			closeCodes[id] = c.closeCode;
			lifecycles[id] = c.closed ? 'closed' : (c.closing ? 'closing' : 'open');
		}
		return {
			nowMs: scheduler.now(),
			activeConnectionId: activeId,
			lifecycle: active.closed ? 'closed' : (active.closing ? 'closing' : 'open'),
			closeCode: active.closeCode,
			closeCodes,
			lifecycles,
			pendingPayloadBytes: gate.pendingBytes(active.ws),
			holdingCount: gate.holding,
			sent: sent.map((s) => ({ connectionId: s.connectionId, payloadId: s.payloadId, frameClass: s.frameClass })),
			diagnostics: diagnostics.map((d) => ({ event: d.event, reason: d.reason, closeCode: d.closeCode, connectionId: d.connectionId })),
			payloadRefs: [...payloadRefs.values()].map((r) => ({ ...r })),
			forbiddenSendAttempts,
			controlPolicyCalls,
			doubleSettlements,
			rawDiagnostics
		};
	}

	function cleanup() {
		gate.reset();
		disposeSink();
	}

	return { step, snapshot, cleanup };
}
