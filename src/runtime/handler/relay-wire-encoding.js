import { WS_SUBSCRIPTIONS, WS_CAPS } from '../utils/ws-symbols.js';
import { monotonicNow, setTimer, clearTimer } from '../runtime.js';
import { emitOperationalEvent } from '../diagnostic.js';
import { ADAPTER_ERROR_IDS } from '../error-registry.js';
import { privateValueMetadata } from '../utils/observability-privacy.js';
import { createRelayCodecReporter } from '../utils/relay-codec-report.js';
import { receivesTopic } from '../utils/subscription-topics.js';
import { CODEC_FAILED, encodeContained } from './wire-fanout.js';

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
					message: 'A wire codec failed to encode for connections on this worker; they received that frame as JSON.',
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
			} catch { /* reporting must not escape the fan-out */ }
		}
	});

	function stateless(wire, event, data, topic) {
		const report = { failure: null, connections: 0 };
		const payload = encodeContained(wire, event, data, undefined, report);
		if (payload !== CODEC_FAILED) return payload;
		reportRelayCodecFailure(wire.capability, report.failure, topic, () => {
			let connections = 0;
			for (const ws of wsConnections) {
				let ud;
				try { ud = ws.getUserData(); } catch { continue; }
				if (receivesTopic(ud[WS_SUBSCRIPTIONS], topic) && ud[WS_CAPS]?.has(wire.capability) && !wireStatePoisoned(ud, wire.capability)) connections++;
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
