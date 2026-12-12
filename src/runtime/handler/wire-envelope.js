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
