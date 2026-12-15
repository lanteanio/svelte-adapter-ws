import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { getRuntimeEnv } from '../../src/runtime/runtime.js';
import { buildRuntime } from './build-runtime.js';

const wire = { capability: 'delivery-trace:1', schemaVersion: 1 };
const hello = Buffer.from(JSON.stringify({ type: 'hello', caps: [wire.capability] }));

/** The trace's bytes are also the byte sizes charged by the reference model. */
function traceFrame(action, limit) {
	const topic = action.topic || 'room';
	const id = action.payloadId;
	let pad = typeof action.padBytes === 'number' && action.padBytes >= 0 ? Math.floor(action.padBytes) : 0;
	if (action.frameClass === 'control') {
		if (action.sizeClass === 'limit-adjacent' && action.padBytes === undefined) pad = Math.max(0, limit - 128 - 40);
		const payload = action.sizeClass === 'zero' || action.sizeBytes === 0
			? '' : JSON.stringify(pad > 0 ? { type: 'note', id, p: 'c'.repeat(pad) } : { type: 'note', id });
		return { topic, id, payload, control: true, binary: false };
	}
	if (action.binary === true) {
		let bytes = typeof action.sizeBytes === 'number' && action.sizeBytes >= 0 ? Math.floor(action.sizeBytes) : 16;
		if (action.sizeClass === 'zero') bytes = 0;
		else if (action.sizeClass === 'limit-adjacent' && action.sizeBytes === undefined) bytes = Math.max(1, limit - 128);
		const payload = new Uint8Array(bytes).fill(id.length > 0 ? id.charCodeAt(id.length - 1) & 0xff : 0x42);
		return { topic, id, payload, control: false, binary: true };
	}
	if (action.malformed === true) {
		const payload = `{"topic":"${topic}","event":"ev","data":"${id}:SECRET_CREDENTIAL_DO_NOT_LEAK"`;
		return { topic, id, payload, control: false, binary: false, malformed: true };
	}
	if (action.sizeClass === 'limit-adjacent' && action.padBytes === undefined) {
		const base = Buffer.byteLength(JSON.stringify({ topic, event: 'ev', data: id + ':' }));
		pad = Math.max(0, Math.floor((limit - 128) / 2) - base);
	}
	const data = action.sizeClass === 'zero' ? '' : (pad > 0 ? id + ':' + 'x'.repeat(pad) : id);
	return { topic, id, data, payload: JSON.stringify({ topic, event: 'ev', data }), control: false, binary: false };
}

// Model the raw ws send callback and bufferedAmount. The production facade
// runs cork callbacks directly. Real socket status and drain timing under
// cork are covered separately in ws-idle-backpressure-real.test.js.
class TraceTransport extends EventEmitter {
	readyState = 1;
	bufferedAmount = 0;
	writeCallback = null;

	constructor(onWrite, onCloseRequest) {
		super();
		this.onWrite = onWrite;
		this.onCloseRequest = onCloseRequest;
	}

	send(payload, { binary }, callback) {
		this.writeCallback = callback;
		this.onWrite(payload, binary);
	}

	close(code = 1000, reason = '') {
		this.onCloseRequest();
		this.peerClose(code, reason);
	}

	peerClose(code = 1000, reason = '') {
		if (this.readyState === 3) return;
		this.readyState = 3;
		this.bufferedAmount = 0;
		this.emit('close', code, Buffer.from(reason));
	}

	terminate() { this.close(1006); }

	drain() { this.writeCallback?.(); }
}

function frameKey(payload, binary) {
	return binary ? 'binary:' + Buffer.from(payload).toString('base64') : 'text:' + payload;
}

/** Import one actual built worker per transport limit before entering a synchronous sutFactory. */
export async function buildProductionDeliveryTraceFactory(configs) {
	const runtimes = new Map();
	const payloads = [];
	function key(cfg) { return `${cfg.maxPendingBytes}:${cfg.closeOnOverflow === true}`; }
	try {
		for (const cfg of configs) {
			if (runtimes.has(key(cfg))) continue;
			const payload = buildRuntime({
				replace: {
					WS_ENABLED: 'true',
					WS_OPTIONS: JSON.stringify({
						allowedOrigins: ['https://trace.invalid'],
						maxBackpressure: cfg.maxPendingBytes,
						closeOnBackpressureLimit: cfg.closeOnOverflow === true,
						idleTimeout: 0
					})
				},
				wsHandlerSource: `
					export function open(ws) { ws.getUserData().observeOpen(ws); }
					export function close(ws, { code }) { ws.getUserData().observeClose(code); }
				`
			});
			payloads.push(payload);
			// Expose the post-upgrade entry point at the transport boundary of this
			// test payload. The worker's setup, facade, handlers and callbacks are
			// the emitted runtime code.
			appendFileSync(path.join(payload.dir, 'handler/realtime.js'), '\nexport { openConnection };\n');
			const gatePath = path.join(payload.dir, 'utils/delivery-authorization.js');
			const gateSource = readFileSync(gatePath, 'utf8');
			const backlogRegistration = 'backlogs.set(ws, backlog);';
			assert.equal(gateSource.split(backlogRegistration).length, 2, 'locate the worker backlog registration');
			// Retain the queue containers for inspection after removal from the
			// gate's lookup too. A removed queue still has to release its entries.
			writeFileSync(gatePath, gateSource.replace(backlogRegistration,
				backlogRegistration + '\n\t\ttraceBacklogs.set(backlog, ws);') +
				'\nexport const traceBacklogs = new Map();\n');
			const load = (file) => import(pathToFileURL(path.join(payload.dir, file)).href);
			const [realtime, platformModule, { deliveryAuthorization }, { sendControl }, wireModule, state, symbols, runtime, diagnostic, { traceBacklogs }] =
				await Promise.all([
					load('handler/realtime.js'), load('handler/platform.js'), load('handler/delivery-authorization.js'),
					load('handler/control-egress.js'), load('handler/wire-fanout.js'), load('handler/state.js'),
					load('utils/ws-symbols.js'), load('runtime.js'), load('diagnostic.js'), load('utils/delivery-authorization.js')
				]);
			// These workers exercise the delivery path without starting a server.
			// No lifecycle shutdown will release their import-time registration.
			const { releaseAdvertisedReplayAuthority } = await load('utils/epoch.js');
			releaseAdvertisedReplayAuthority(platformModule.platform);
			runtimes.set(key(cfg), {
				realtime, platformModule, gate: deliveryAuthorization, sendControl, wireModule, state, symbols, runtime, diagnostic, traceBacklogs
			});
		}
	} catch (error) {
		for (const payload of payloads) payload.cleanup();
		throw error;
	}
	return {
		sutFactory(cfg, scheduler) {
			const runtime = runtimes.get(key(cfg));
			assert.ok(runtime, `missing built worker for ${key(cfg)}`);
			return createProductionTrace(cfg, scheduler, runtime);
		},
		cleanup() { for (const payload of payloads) payload.cleanup(); }
	};
}

function createProductionTrace(cfg, scheduler, built) {
	const { gate, realtime, platformModule: { platform, relayPublish }, sendControl, wireModule, state,
		symbols: { trackedSubscribe, WS_SUBSCRIPTIONS }, runtime, diagnostic, traceBacklogs } = built;
	runtime.setRuntimeEnv(getRuntimeEnv(), { force: true });
	assert.equal(gate.armed, false);
	assert.equal(gate.holding, 0);
	assert.equal(state.wsConnections.size, 0);
	assert.equal(traceBacklogs.size, 0);

	const connections = new Map();
	const sockets = new Map();
	const pending = new Map();
	const refs = new Set();
	const queueEntries = new WeakMap();
	const sent = [];
	const diagnostics = [];
	const rawDiagnostics = [];
	let generation = 1;
	let previous = null;
	let nextAuth = 1;
	let forbiddenSendAttempts = 0;
	let controlPolicyCalls = 0;
	let doubleSettlements = 0;
	let mode = 'allow-sync';
	let deniedTopics = [];
	let reentrant = null;

	function payloadRefs() {
		const held = new Set();
		for (const [{ queue }, socket] of traceBacklogs) {
			const conn = sockets.get(socket);
			for (const entry of queue) {
				if (entry === undefined) continue;
				assert.ok(conn && !conn.closed,
					`payload-ref-once: a queue retained an entry after ${conn?.id ?? 'an unknown socket'} closed`);
				let ref = queueEntries.get(entry);
				if (ref === undefined) {
					ref = { payloadId: 'queue-entry-' + refs.size, acquires: 1, releases: 0, live: true };
					queueEntries.set(entry, ref);
					refs.add(ref);
				}
				held.add(ref);
			}
		}
		for (const ref of refs) {
			const live = held.has(ref);
			if (ref.live && !live) ref.releases++;
			ref.live = live;
		}
		return [...refs].map(ref => ({ ...ref }));
	}

	function open(id) {
		const conn = { id, socket: null, closing: false, closed: false, code: null, directPolicyCloses: 0, offered: new Map() };
		const raw = new TraceTransport((payload, binary) => {
			if (raw.readyState === 3) forbiddenSendAttempts++;
			// The runtime sends the welcome frame before it calls the app open hook.
			if (conn.socket === null) return;
			const offer = conn.offered.get(frameKey(payload, binary))?.shift();
			if (offer) offer.sent = true;
			sent.push({ connectionId: id, payloadId: offer?.frame.id ?? 'unknown', frameClass: offer?.frame.control ? 'control' : 'application' });
		}, () => {
			if (raw.readyState === 3) doubleSettlements++;
		});
		conn.raw = raw;
		connections.set(id, conn);
		realtime.openConnection(raw, {
			observeOpen(socket) { conn.socket = socket; sockets.set(socket, conn); },
			observeClose(code) {
				if (conn.closed) doubleSettlements++;
				conn.closed = true;
				conn.closing = false;
				conn.code = code;
				conn.offered.clear();
			}
		}, id);
		assert.ok(conn.socket, 'the built worker opened the scripted transport');
		raw.emit('message', hello, false);
		return conn;
	}

	const dispose = diagnostic.setOperationalEventSink((record) => {
		if (record.component !== 'runtime.delivery-authorization') return;
		rawDiagnostics.push(record);
		diagnostics.push({ event: record.event, reason: record.attributes.reason, closeCode: record.attributes.closeCode, connectionId: record.attributes.requestId });
	});

	platform.authorizeDelivery((socket, delivery) => {
		if (delivery.kind === undefined) controlPolicyCalls++;
		const conn = sockets.get(socket);
		const action = reentrant;
		reentrant = null;
		if (action?.type === 'enqueue') {
			enqueue(conn, action);
		} else if (action?.type === 'close') {
			if (action.mode === 'direct') {
				conn.directPolicyCloses++;
				socket.end(action.code ?? 4401, 'policy-close');
			} else {
				conn.closing = true;
				gate.end(socket, action.code ?? 4001, action.reason ?? 'closing');
			}
		}
		if (deniedTopics.includes(delivery.topic) || mode === 'deny-sync') return false;
		if (mode === 'allow-sync') return true;
		if (mode === 'throw-sync') throw new Error('policy-error');
		if (mode === 'invalid-sync') return 'not-a-boolean';
		const auth = nextAuth++;
		return new Promise((resolve, reject) => pending.set(auth, { conn, resolve, reject, settled: false }));
	}, { timeoutMs: cfg.timeoutMs });

	let active = open('conn-1');

	function enqueue(conn, action) {
		const frame = traceFrame(action, cfg.maxPendingBytes);
		const wasClosed = conn.closed;
		const wasClosing = conn.closing;
		const beforeDirectCloses = conn.directPolicyCloses;
		const beforeDrops = state.counters.droppedFrames;
		const offer = { frame, sent: false };
		const key = frameKey(frame.payload, frame.binary);
		let queue = conn.offered.get(key);
		if (!queue) conn.offered.set(key, queue = []);
		queue.push(offer);
		let accepted;
		if (!frame.control && !wasClosed && !conn.socket.getUserData()[WS_SUBSCRIPTIONS].has(frame.topic)) {
			assert.equal(trackedSubscribe(conn.socket, frame.topic), true);
		}
		if (frame.control) {
			accepted = sendControl(conn.socket, frame.payload) === 0;
		} else if (frame.binary) {
			accepted = wireModule.deliverStatelessWireFanout(wire, frame.payload, {
				topic: frame.topic, envelope: '{}', seq: 0, connections: [conn.socket],
				ensureId: () => 1, isPoisoned: () => false, poison() {},
				// Supply the fixture's already-framed bytes, including zero-length
				// frames. The production walk and transport still own the write.
				buildFrame: (_schema, _id, _seq, payload) => payload
			});
		} else if (frame.malformed) {
			relayPublish(frame.topic, frame.payload, false, null);
			accepted = true;
		} else {
			accepted = platform.publish(frame.topic, 'ev', frame.data, { seq: false, relay: false });
		}
		// Trace status counts handoff to the raw transport separately from an
		// authorization hold. Public publish and control expose admission only.
		if (offer.sent) return 1;
		let status = 2;
		if (wasClosed || conn.directPolicyCloses !== beforeDirectCloses) status = 'closed-error';
		else if (accepted && !conn.closed && !wasClosing && state.counters.droppedFrames === beforeDrops) return 0;
		const index = queue.indexOf(offer);
		if (index !== -1) queue.splice(index, 1);
		return status;
	}

	async function step(action) {
		let outcome = {};
		switch (action.type) {
			case 'enqueue': outcome.status = enqueue(active, action); break;
			case 'policyChange':
				if (action.mode !== undefined) mode = action.mode;
				if (Array.isArray(action.deniedTopics)) deniedTopics = action.deniedTopics;
				if (action.reentrantAction !== undefined) reentrant = action.reentrantAction;
				break;
			case 'transport':
				if (active.closed) break;
				if (action.state === 'blocked') active.raw.bufferedAmount = action.bufferedBytes > 0 ? action.bufferedBytes : 64;
				else { active.raw.bufferedAmount = 0; active.raw.drain(); }
				break;
			case 'resolve': {
				const id = action.authId ?? [...pending].find(([, decision]) => decision.conn === active && !decision.settled)?.[0];
				const decision = pending.get(id);
				if (!decision || decision.settled) break;
				decision.settled = true;
				if (action.outcome === 'reject') decision.reject(new Error('async-policy-rejection'));
				else if (action.outcome === 'allow' || action.outcome === 'deny') decision.resolve(action.outcome === 'allow');
				else decision.resolve('invalid-non-boolean');
				break;
			}
			case 'advance': {
				const target = action.toDeadline === true ? action._modelTargetNow : scheduler.now() + Math.max(0, Number(action.deltaMs) || 0);
				await scheduler.advanceTo(target);
				break;
			}
			case 'close':
				if (active.closed) break;
				if (action.mode === 'graceful') {
					if (gate.holding > 0) active.closing = true;
					gate.end(active.socket, action.code ?? 4001, action.reason ?? 'closing');
				} else if (action.mode === 'abrupt') active.raw.peerClose(1006);
				else active.raw.peerClose(action.code ?? 1000, action.reason ?? 'peer-close');
				break;
			case 'replace':
				active.raw.peerClose(1000, 'replaced');
				previous = active;
				generation++;
				active = open(action.connectionId ?? ('conn-' + generation));
				break;
			case 'lateDrain': {
				const conn = action.targetConnectionId === undefined ? (previous ?? active) : connections.get(action.targetConnectionId);
				conn?.raw.drain();
				outcome.drained = conn !== undefined && !conn.closed;
				break;
			}
			default: throw new TypeError('Unknown production trace action ' + action.type);
		}
		await scheduler.drainMicrotasks();
		return outcome;
	}

	function snapshot() {
		const lifecycle = (conn) => conn.closed ? 'closed' : (conn.closing ? 'closing' : 'open');
		return {
			activeConnectionId: active.id, lifecycle: lifecycle(active), closeCode: active.code,
			closeCodes: Object.fromEntries([...connections].map(([id, conn]) => [id, conn.code])),
			lifecycles: Object.fromEntries([...connections].map(([id, conn]) => [id, lifecycle(conn)])),
			pendingPayloadBytes: gate.pendingBytes(active.socket), holdingCount: gate.holding,
			sent: sent.slice(), diagnostics: diagnostics.slice(), payloadRefs: payloadRefs(),
			forbiddenSendAttempts, controlPolicyCalls, doubleSettlements, rawDiagnostics
		};
	}

	function cleanup() {
		for (const conn of connections.values()) conn.raw.peerClose();
		gate.reset();
		traceBacklogs.clear();
		dispose();
		runtime.resetRuntimeEnv();
	}

	return { step, snapshot, cleanup };
}
