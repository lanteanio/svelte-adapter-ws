import { deliveryAuthorization, deliveryAuthorizationArmed } from './delivery-authorization.js';
import { isUint8Array } from 'node:util/types';
import { codecVersion } from './wire-envelope.js';
import { publishShared } from './ws-facade.js';
import { isWireVersion, WIRE_FLAG_NO_SEQ, WIRE_NO_SEQ_CAP, buildBinaryFrame, buildBinaryGenerationFrame } from '../wire.js';
import { WS_CAPS, WS_SUBSCRIPTIONS } from '../utils.js';

const SEND_THROWN = 3;

function send(io, ws, value, binary, cache = io.cache, publication = null) {
	if (io.send) return io.send(ws, value, binary, io.topic, cache);
	try { return deliveryAuthorizationArmed ? deliveryAuthorization.send(ws, value, binary, io.compress, io.topic, cache) : publishShared(ws, value, binary, io.compress, publication); }
	catch {
		if (io.counters) io.counters.closedWsAborts++;
		return SEND_THROWN;
	}
}

/** Encode the one payload reused by a stateless subscriber walk. */
export function encodeStatelessWirePayload(wire, event, data) {
	const payload = wire.encode(event, data);
	if (payload != null && !isUint8Array(payload)) throw new TypeError('wire.encode must return Uint8Array or null');
	return payload;
}

// An excluding shared publish uses per-socket ids, so it must not promote a
// cold topic just to decide whether to serialize. On a promoted topic the
// cohort count already answers unless the sender might be its only reader.
export function createWireWalkJsonCheck({ connections, members, capCounts, sharedTopics, jsonRefs, hasPoisoned, isPoisoned }) {
	return function needsJson(topic, wire, excludeWs) {
		const shared = wire.shared;
		const cap = wire.capability;
		const entry = shared ? sharedTopics.get(topic) : undefined;
		if (entry !== undefined && entry.capability === cap) {
			const readers = jsonRefs(topic);
			if (readers > 1) return true;
			if (readers === 1) {
				if (!connections.has(excludeWs)) return true;
				try { if (!excludeWs.isSubscribed(entry.json)) return true; }
				catch { return true; }
			}
			if (!hasPoisoned(cap)) return false;
		} else if (connections.size > 0 && capCounts.count(cap) >= connections.size && !hasPoisoned(cap)) {
			return false;
		}
		if (!shared) return true;

		// Worker totals cannot locate a JSON reader or a peer degraded by a
		// dropped per-socket id. Check the same recipients as the delivery walk.
		for (const ws of members(topic)) {
			if (ws === excludeWs) continue;
			let ud;
			try { ud = ws.getUserData(); } catch { continue; }
			if (ud[WS_SUBSCRIPTIONS]?.has(topic) && (!ud[WS_CAPS]?.has(cap) || isPoisoned(ud, cap))) return true;
		}
		return false;
	};
}

/**
 * Deliver one already-encoded stateless payload to a subscriber set. Both the
 * production platform and the test platform call this implementation, so the
 * encode-once walk cannot drift between them.
 *
 * Without an `envelope`, `getEnvelope` is asked for the JSON form whenever a
 * recipient needs it and none is held yet. It returns null when the value has
 * no JSON form; that recipient is skipped, and the caller, which counts those
 * answers, reports them.
 *
 * @param {{ capability: string, schemaVersion: number }} wire
 * @param {Uint8Array | null} payload
 * @param {{
 *   topic: string,
 *   version?: number,
 *   envelope: string | null,
 *   getEnvelope?: () => (string | null),
 *   seq: number,
 *   excludeWs?: any,
 *   connections: Iterable<any>,
 *   ensureId: (ws: any, ud: any, topic: string) => number,
 *   isPoisoned: (ud: any, capability: string) => boolean,
 *   poison: (ws: any, ud: any, capability: string) => void,
 *   send?: (ws: any, value: string | Uint8Array, binary: boolean, topic: string, cache?: object | null) => unknown,
 *   compress?: boolean,
 *   counters?: { closedWsAborts: number },
 *   buildFrame?: typeof buildBinaryFrame,
 *   buildGenerationFrame?: typeof buildBinaryGenerationFrame,
 *   epoch?: number | null,
 *   cache?: object | null
 * }} io
 */
export function deliverStatelessWireFanout(wire, payload, io) {
	/** @type {Map<number, { payload: Uint8Array, frame: Buffer | null }>} */
	const frames = new Map();
	const json = { frame: null };
	const version = io.version ?? codecVersion(wire);
	const buildFrame = io.buildFrame || buildBinaryFrame;
	const buildGenFrame = io.buildGenerationFrame || buildBinaryGenerationFrame;
	const epoch = io.epoch != null && io.seq > 0 ? io.epoch : null;
	let envelope = io.envelope;
	let delivered = false;
	for (const ws of io.connections) {
		if (ws === io.excludeWs) continue;
		let ud;
		try { ud = ws.getUserData(); } catch { continue; }
		const subscriptions = ud[WS_SUBSCRIPTIONS];
		if (!subscriptions || !subscriptions.has(io.topic)) continue;

		const caps = ud[WS_CAPS];
		if (payload == null || !caps || !caps.has(wire.capability) || io.isPoisoned(ud, wire.capability)) {
			if (envelope == null) {
				envelope = io.getEnvelope();
				if (envelope == null) continue;
			}
			if (send(io, ws, envelope, false, io.cache, json) !== SEND_THROWN) delivered = true;
			continue;
		}

		const id = io.ensureId(ws, ud, io.topic);
		if (id === -1) {
			io.poison(ws, ud, wire.capability);
			if (envelope == null) {
				envelope = io.getEnvelope();
				if (envelope == null) continue;
			}
			if (send(io, ws, envelope, false, io.cache, json) !== SEND_THROWN) delivered = true;
			continue;
		}

		// Only wire.noseq:1 peers may omit zero. Cache this layout by
		// the negated id, which no assigned id (always positive) can be.
		const noSeq = io.seq === 0 && caps.has(WIRE_NO_SEQ_CAP);
		const key = noSeq ? -id : id;
		let frame = frames.get(key);
		if (!frame) {
			const bytes = epoch !== null
				? buildGenFrame(version, id, io.seq, epoch, payload)
				: buildFrame(noSeq ? version | WIRE_FLAG_NO_SEQ : version, id, io.seq, payload);
			frame = { payload: bytes, frame: null };
			frames.set(key, frame);
		}
		if (send(io, ws, frame.payload, true, io.cache, frame) !== SEND_THROWN) delivered = true;
	}
	return delivered;
}

function batchJsonEnvelope(io, index) {
	return io.getEnvelope ? io.getEnvelope(index) : io.envelopes[index];
}

function batchJsonCache(io, index) {
	return io.getCache ? io.getCache(index) : io.caches?.[index];
}

function buildStatefulEntryFrame(buildFrame, buildGenFrame, schemaVersion, frameVersion, epoch, id, seq, bytes) {
	return epoch !== null && seq > 0
		? buildGenFrame(schemaVersion, id, seq, epoch, bytes)
		: buildFrame(frameVersion, id, seq, bytes);
}

function sendStatefulJsonEntry(io, index) {
	const original = io.indices?.[index] ?? index;
	const publication = io.publications ? io.publications[original] ??= { frame: null } : null;
	return send(io, io.ws, batchJsonEnvelope(io, index), false, batchJsonCache(io, index), publication);
}

function sendStatefulJsonFrom(io, ex, start) {
	let result = 1;
	for (let i = start; i < io.datas.length; i++) {
		if (ex !== null && ex[i] === io.ws) continue;
		result = sendStatefulJsonEntry(io, i);
		if (result === SEND_THROWN) break;
	}
	return result;
}

/**
 * Encode and deliver one stateful codec batch to one subscriber. This is the
 * production batch primitive; test helpers execute the same function.
 *
 * @param {{
 *   wire: { capability: string, schemaVersion: number, encode: Function },
 *   event: string,
 *   datas: unknown[],
 *   envelopes?: string[] | null,
 *   getEnvelope?: (index: number) => string,
 *   getCache?: (index: number) => (object | null),
 *   publications?: {frame: Buffer | null}[],
 *   indices?: number[] | null,
 *   seqs: number[],
 *   epoch?: number | null,
 *   excludes?: unknown[] | null,
 *   includedCount?: number,
 *   state: any,
 *   ws: any,
 *   ud: any,
 *   topic: string,
 *   ensureId: (ws: any, ud: any, topic: string) => number,
 *   poison: (ws: any, ud: any, capability: string) => void,
 *   send?: (ws: any, value: string | Uint8Array, binary: boolean, topic: string, cache?: object | null) => unknown,
 *   compress?: boolean,
 *   counters?: { closedWsAborts: number },
 *   buildFrame?: typeof buildBinaryFrame,
 *   buildGenerationFrame?: typeof buildBinaryGenerationFrame,
 *   caches?: Array<object | null> | null
 * }} io
 */
export function deliverStatefulWireBatch(io) {
	const buildFrame = io.buildFrame || buildBinaryFrame;
	const buildGenFrame = io.buildGenerationFrame || buildBinaryGenerationFrame;
	const epoch = io.epoch != null ? io.epoch : null;
	const caps = io.ud?.[WS_CAPS];
	const override = io.state.schemaVersion;
	const schemaVersion = typeof override === 'number' ? override : codecVersion(io.wire);
	const frameVersion = caps?.has(WIRE_NO_SEQ_CAP) ? schemaVersion | WIRE_FLAG_NO_SEQ : schemaVersion;
	// Payloads arrive already read out of the caller's entries. When this
	// subscriber is not excluded from any entry, pass the snapshotted array
	// directly with zero per-subscriber cloning; only when entries are skipped
	// for this socket do we compact one minimal view for the batch codec.
	const ex = io.excludes || null;
	let updates;
	let lastIncluded = io.datas.length - 1;
	if (ex !== null) {
		const len = io.datas.length;
		const cap = io.includedCount;
		updates = cap !== undefined ? new Array(cap) : [];
		let n = 0;
		lastIncluded = -1;
		for (let i = 0; i < len; i++) {
			if (ex[i] === io.ws) continue;
			updates[n++] = io.datas[i];
			lastIncluded = i;
		}
		if (n === 0) return 1;
		if (cap !== undefined && n !== cap) updates.length = n;
	} else {
		updates = io.datas;
	}

	if (!isWireVersion(schemaVersion)) return sendStatefulJsonFrom(io, ex, 0);
	const payload = io.wire.encode(io.event + '-batch', { updates }, io.state);
	if (payload == null) {
		let result = 1;
		for (let i = 0; i < io.datas.length; i++) {
			if (ex !== null && ex[i] === io.ws) continue;
			const entryPayload = io.wire.encode(io.event, io.datas[i], io.state);
			if (entryPayload == null) {
				result = sendStatefulJsonEntry(io, i);
				continue;
			}
			if (!isUint8Array(entryPayload)) throw new TypeError('wire.encode must return Uint8Array or null');
			const id = io.ensureId(io.ws, io.ud, io.topic);
			if (id === -1) {
				io.poison(io.ws, io.ud, io.wire.capability);
				return sendStatefulJsonFrom(io, ex, i);
			}
			result = send(io, io.ws, buildStatefulEntryFrame(buildFrame, buildGenFrame, schemaVersion, frameVersion, epoch, id, io.seqs[i], entryPayload), true);
			if (result === SEND_THROWN) return result;
			if (result === 2) {
				io.poison(io.ws, io.ud, io.wire.capability);
				return sendStatefulJsonFrom(io, ex, i + 1);
			}
		}
		return result;
	}

	if (!isUint8Array(payload)) throw new TypeError('wire.encode must return Uint8Array or null');
	const id = io.ensureId(io.ws, io.ud, io.topic);
	if (id === -1) {
		io.poison(io.ws, io.ud, io.wire.capability);
		return sendStatefulJsonFrom(io, ex, 0);
	}
	const result = send(io, io.ws, buildStatefulEntryFrame(buildFrame, buildGenFrame, schemaVersion, frameVersion, epoch, id, io.seqs[lastIncluded], payload), true);
	if (result === 2) io.poison(io.ws, io.ud, io.wire.capability);
	return result;
}
