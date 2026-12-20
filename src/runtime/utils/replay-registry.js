// A built handler and a plugin can be separate copies of the package.
// They share synchronous reservations, scoped by authority or platform,
// and the last still-running server supplies epochs for unbound readers.
const key = /* @__PURE__ */ Symbol.for('adapter-ws.replay-registry');

export function replayRegistry() {
	const host = /** @type {any} */ (globalThis);
	return host[key] ??= { owners: new Map(), inFlight: null, fallback: null, standalone: null };
}
