import { completeSerializedEnvelope, envelopeData } from '../utils/epoch.js';
import { WIRE_NO_SEQ_CAP, WIRE_FLAG_NO_SEQ, buildBinaryFrame, buildBinaryGenerationFrame } from '../wire.js';

// The caller has validated the prefix, admission and sequence authority.
// A null body is a decision, not an invitation to serialize after stamping.
export function binaryOnly(wire, payload, excluding, topic, prepare, empty, jsonReaders, connections, counts, poisoned, mayPromote = true) {
	if (payload == null || !counts.has(wire.capability)) return false;
	if (empty(topic)) return true;
	if (wire.shared) {
		// A promoted topic knows its JSON readers, also when the publish walks
		// its connections to leave one out. Connections elsewhere do not matter.
		const matches = prepare(topic, wire.capability, mayPromote && !excluding)?.capability === wire.capability;
		if (matches) return jsonReaders(topic) === 0 && (!excluding || !poisoned(wire.capability));
		if (!excluding) return false;
	}
	return connections.size > 0 && !poisoned(wire.capability) && counts.count(wire.capability) >= connections.size;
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

// The original binary header wrote a missing version as zero.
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
