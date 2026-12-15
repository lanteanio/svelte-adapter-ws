import * as Y from 'yjs';
import { randomU32 } from '../../client-runtime.js';

// Compute one correction per observed root. Deliver it only after every facet
// sees the same basis. Unsubscribing during delivery cancels that callback.
function correction(before, after) {
	if (before instanceof Y.Map) {
		const keys = new Set([...before.keys(), ...after.keys()]);
		for (const key of keys) {
			if (before.has(key) === after.has(key) && Object.is(before.get(key), after.get(key))) keys.delete(key);
		}
		return keys.size ? () => new Set(keys) : null;
	}
	if (before instanceof Y.Array) {
		const length = before.length;
		const items = after.toArray();
		if (length === items.length && before.toArray().every((value, i) => Object.is(value, items[i]))) return null;
		return () => {
			const delta = [];
			if (length) delta.push({ delete: length });
			if (items.length) delta.push({ insert: items.slice() });
			return delta;
		};
	}
	return before.toString() === after.toString() ? null : () => undefined;
}

/**
 * Restore the server snapshot without emitting compensating edits. A local
 * delete cannot be undone by merging the server's copy of the deleted item,
 * and an undo would create local structs that could upload on a later grant.
 * @param {Y.Doc} doc
 * @param {Uint8Array | null} diff
 * @param {Uint8Array | null} sv
 * @param {Set<{ type: any, cb: Function }>} observers
 */
export function restoreSnapshot(doc, diff, sv, observers) {
	// Yjs encodes an empty document as [0, 0]. No bytes means the
	// authority could not supply a snapshot.
	if (!diff?.length) return false;
	const staged = new Y.Doc({ gc: doc.gc });
	try {
		Y.applyUpdate(staged, diff);
		// Yjs queues missing dependencies without throwing. A complete server
		// snapshot may retain them too. Require its vector to verify that case.
		if (!sv?.length && (staged.store.pendingStructs || staged.store.pendingDs)) return false;
		if (sv?.length) {
			for (const [id, clock] of Y.decodeStateVector(sv)) {
				if (Y.getState(staged.store, id) < clock) return false;
			}
		}
	} catch {
		return false;
	}
	const changes = new Map();
	const listeners = [...observers];
	const watched = new Set(listeners.map(listener => listener.type));
	for (const [name, type] of doc.share) {
		const next = staged.get(name, type.constructor);
		if (watched.has(type)) changes.set(type, correction(type, next));
	}

	// As in Y.Doc.get when specializing a root, preserve the existing root
	// object (including its observers) and reparent both kinds of item chains.
	// Dropping the old store also drops rejected tombstones and pending bytes.
	let id = randomU32();
	while (id === doc.clientID || doc.store.clients.has(id) || staged.store.clients.has(id)) id = (id + 1) >>> 0;
	doc.clientID = id;
	doc.store = staged.store;
	for (const [name, source] of staged.share) {
		const target = doc.get(name);
		target._map = source._map;
		target._start = source._start;
		target._length = source._length;
		if (target._searchMarker) target._searchMarker.length = 0;
		for (const tail of target._map.values()) {
			for (let item = tail; item; item = item.left) item.parent = target;
		}
		for (let item = target._start; item; item = item.right) item.parent = target;
	}
	for (const listener of listeners) {
		const payload = changes.get(listener.type);
		if (!payload || !observers.has(listener)) continue;
		const { cb } = listener;
		try { cb(payload()); } catch { /* isolate observers as on a live apply */ }
	}
	return true;
}
