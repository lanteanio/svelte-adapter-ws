import { WS_CAPS, WS_SUBSCRIPTIONS } from '../utils/ws-symbols.js';
import { completeSerializedEnvelope, envelopeData } from '../utils/epoch.js';
import { WIRE_NO_SEQ_CAP, WIRE_FLAG_NO_SEQ, buildBinaryFrame, buildBinaryGenerationFrame } from '../wire.js';

// The caller has validated the prefix, admission and sequence authority.
// A null body is a decision, not an invitation to serialize after stamping.
export function binaryOnly(wire, payload, excludeWs, topic, readers, mayPromote = true) {
	if (payload == null) return false;
	const capability = wire.capability;
	if (!readers.counts.has(capability)) return false;
	if (readers.empty(topic)) return true;
	let noJson = false;
	if (wire.shared) {
		const entry = readers.prepare(topic, capability, mayPromote && !excludeWs);
		noJson = entry?.capability === capability && readers.json(topic) === 0;
		if (!excludeWs) return noJson;
	}
	if (!readers.poisoned(capability) && (noJson || readers.counts.count(capability) >= readers.connections.size)) return true;

	// An exclusion bypasses shared fan-out and can remove the only JSON
	// reader. Check the same recipients as the stateless delivery walk.
	const subscribers = readers.subscribers(topic);
	if (!subscribers) return true;
	for (const peer of subscribers) {
		if (peer === excludeWs) continue;
		const ws = readers.socket(peer);
		if (!ws || ws === excludeWs) continue;
		let ud;
		try { ud = ws.getUserData(); } catch { continue; }
		if (!ud[WS_SUBSCRIPTIONS]?.has(topic)) continue;
		if (!ud[WS_CAPS]?.has(capability) || readers.isPoisoned(ud, capability)) return false;
	}
	return true;
}

// A failed announcement or reentrant membership change can make a JSON
// reader appear after admission. Try its representation once per frame.
// Count missed connections without retaining the error or payload in a timer.
export function lateWireEnvelope(prefix, data, seq, missed, epoch) {
	let value;
	return (count = 1) => {
		if (value === undefined) {
			try { value = completeSerializedEnvelope(prefix + envelopeData(data), seq, null, epoch); }
			catch { value = null; }
		}
		if (value === null) missed.count += count;
		return value;
	};
}

// A missing schema version is written as zero.
export function codecVersion(wire) {
	const version = wire?.schemaVersion;
	return version === undefined ? 0 : version;
}

export function wireFrame(version, id, seq, payload, caps, epoch) {
	if (seq > 0 && epoch != null) return buildBinaryGenerationFrame(version, id, seq, epoch, payload);
	return buildBinaryFrame(seq === 0 && caps?.has(WIRE_NO_SEQ_CAP) ? version | WIRE_FLAG_NO_SEQ : version, id, seq, payload);
}

// A stateful codec can promise that no dictionary will accept this value.
// Origin failures abort before stamping. A received frame already committed,
// so a failed preflight there falls back to the usual per-connection codec.
export function codecDeclinesWire(wire, event, data, isRelay) {
	try {
		const canEncode = wire.canEncode;
		return typeof canEncode === 'function' && canEncode.call(wire, event, data) === false;
	} catch (error) {
		if (!isRelay) throw error;
		return false;
	}
}

// A codec may decline the group but still encode individual updates.
export function codecDeclinesWireBatch(wire, event, datas, excludes) {
	const canEncode = wire.canEncode;
	if (typeof canEncode !== 'function' || canEncode.call(wire, event + '-batch', { updates: datas }) !== false) return false;
	for (let i = 0; i < datas.length; i++) {
		if (canEncode.call(wire, event, datas[i]) !== false) return false;
	}
	// An exclusion changes the codec's input. Even when the full batch and
	// every single decline, a codec may accept the remaining batch. Check
	// each distinct nonempty view once, independent of the room size.
	if (excludes) {
		const recipients = new Set(excludes);
		for (const peer of recipients) {
			if (peer == null) continue;
			const updates = datas.filter((_, i) => excludes[i] !== peer);
			if (updates.length && canEncode.call(wire, event + '-batch', { updates }) !== false) return false;
		}
	}
	return true;
}
