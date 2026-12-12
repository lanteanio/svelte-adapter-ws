import { isUint8Array } from 'node:util/types';
import { WS_SUBSCRIPTIONS, WS_CAPS } from '../utils/ws-symbols.js';
import { monotonicNow, setTimer, clearTimer } from '../runtime.js';
import { emitOperationalEvent } from '../diagnostic.js';
import { ADAPTER_ERROR_IDS } from '../error-registry.js';
import { privateValueMetadata } from '../utils/observability-privacy.js';
import { createRelayCodecReporter } from '../utils/relay-codec-report.js';

export const RELAY_CODEC_FAILED = Symbol('relay-codec-failed');

/**
 * One relay-receive encode. An undefined state calls the stateless arity.
 * @param {any} wire @param {string} event @param {unknown} data @param {any} state
 * @param {{ failure: string | null, connections: number }} report
 */
export function encodeRelayWirePayload(wire, event, data, state, report) {
	try {
		const payload = state === undefined ? wire.encode(event, data) : wire.encode(event, data, state);
		if (payload == null || isUint8Array(payload)) return payload;
		report.failure = 'invalid-payload';
	} catch {
		report.failure = 'encode-threw';
	}
	return RELAY_CODEC_FAILED;
}

/** Scope failure windows and connection counts to the receiving server. */
export function createRelayWireEncoding(wsConnections, wireStatePoisoned) {
	const reportUnsentJsonFallback = createRelayCodecReporter({
		monotonicNow,
		setTimer,
		clearTimer,
		emit(attributes) {
			try {
				emitOperationalEvent({
					source: 'svelte-adapter-ws',
					component: 'runtime.wire',
					event: 'wire.json-fallback.unserializable',
					severity: 'error',
					dataClass: 'pseudonymous',
					message: 'A wire publish value had no JSON form when a connection needed its JSON envelope; that connection did not receive the frame.',
					attributes: {
						errorId: ADAPTER_ERROR_IDS.WIRE_FALLBACK_UNSERIALIZABLE,
						// The registered codec identifier, not application data.
						capability: attributes.capability,
						topic: attributes.topic === null ? null : privateValueMetadata(attributes.topic, 'topic'),
						connections: attributes.connections,
						repeated: attributes.repeated
					}
				});
			} catch { /* reporting must not escape a publish that already went out */ }
		}
	});

	const reportRelayCodecFailure = createRelayCodecReporter({
		monotonicNow,
		setTimer,
		clearTimer,
		emit(attributes) {
			try {
				emitOperationalEvent({
					source: 'svelte-adapter-ws',
					component: 'runtime.relay',
					event: 'relay.codec.failed',
					severity: 'error',
					dataClass: 'pseudonymous',
					message: 'A relayed wire codec failed to encode on this worker; the affected connections received that frame as JSON.',
					attributes: {
						errorId: ADAPTER_ERROR_IDS.RELAY_CODEC_FAILED,
						failure: attributes.failure,
						// The registered codec identifier, not application data.
						capability: attributes.capability,
						topic: attributes.topic === null ? null : privateValueMetadata(attributes.topic, 'topic'),
						connections: attributes.connections,
						repeated: attributes.repeated
					}
				});
			} catch { /* reporting must not escape the relay receive */ }
		}
	});

	function stateless(wire, event, data, topic) {
		const report = { failure: null, connections: 0 };
		const payload = encodeRelayWirePayload(wire, event, data, undefined, report);
		if (payload !== RELAY_CODEC_FAILED) return payload;
		reportRelayCodecFailure(wire.capability, report.failure, topic, () => {
			let connections = 0;
			for (const ws of wsConnections) {
				let ud;
				try { ud = ws.getUserData(); } catch { continue; }
				if (ud[WS_SUBSCRIPTIONS]?.has(topic) && ud[WS_CAPS]?.has(wire.capability) && !wireStatePoisoned(ud, wire.capability)) connections++;
			}
			return connections;
		});
		return null;
	}
	return {
		stateless,
		report(wire, topic, result) {
			reportRelayCodecFailure(wire.capability, result.failure, topic, () => result.connections);
		},
		unsent(capability, topic, count) {
			reportUnsentJsonFallback(capability, 'no-json-form', topic, () => count);
		},
		dispose() {
			reportRelayCodecFailure.dispose();
			reportUnsentJsonFallback.dispose();
		}
	};
}
