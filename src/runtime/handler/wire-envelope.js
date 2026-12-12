import { completeSerializedEnvelope, envelopeData } from '../utils/epoch.js';
import { REPLAY_GENERATION_CAP, withEnvelopeEpoch } from '../replay-generation.js';
import { WIRE_NO_SEQ_CAP, WIRE_FLAG_NO_SEQ, buildBinaryFrame, buildBinaryGenerationFrame } from '../wire.js';

// The caller has validated the prefix, admission and sequence authority.
// A null body is a decision, not an invitation to serialize after stamping.
export function binaryOnly(wire, payload, shared, topic, promoted, jsonReaders, connections, counts, poisoned) {
	if (payload == null || !counts.has(wire.capability)) return false;
	if (shared) return promoted.get(topic)?.capability === wire.capability && jsonReaders(topic) === 0;
	return connections.size > 0 && !poisoned(wire.capability) && counts.count(wire.capability) >= connections.size;
}

// A failed announcement or reentrant membership change can make a JSON
// reader appear after admission. Try its representation once per frame.
// Count missed connections without retaining the error or payload in a timer.
export function lateWireEnvelope(prefix, data, seq, missed) {
	let value;
	return (count = 1) => {
		if (value === undefined) {
			try { value = completeSerializedEnvelope(prefix + envelopeData(data), seq, null); }
			catch { value = null; }
		}
		if (value === null) missed.count += count;
		return value;
	};
}

export function wantsEpoch(caps, epoch) {
	return epoch != null && caps?.has(REPLAY_GENERATION_CAP);
}

export function wireFrame(version, id, seq, payload, caps, epoch) {
	if (seq > 0 && wantsEpoch(caps, epoch)) return buildBinaryGenerationFrame(version, id, seq, epoch, payload);
	return buildBinaryFrame(seq === 0 && caps?.has(WIRE_NO_SEQ_CAP) ? version | WIRE_FLAG_NO_SEQ : version, id, seq, payload);
}

export function wireEnvelope(value, caps, epoch) {
	return value != null && wantsEpoch(caps, epoch) ? withEnvelopeEpoch(value, epoch) : value;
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
