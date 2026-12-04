// Codecs for the batch commit report. Each throws on an entry carrying
// `boom`; otherwise it declines the frame, so capable clients read JSON.
const COMMIT_STATELESS = {
	capability: 'fixture.commit:1',
	schemaVersion: 1,
	encode(_event, data) {
		if (data && data.boom) throw new Error('codec boom');
		return null;
	}
};
// A stateless codec whose `state` read throws once its trap is sprung. The
// delivery policy springs it when the first entry reaches a socket, so the
// next entry's publish throws after one entry was delivered: every value has
// a JSON form and the codec never throws on encode, so nothing refuses the
// batch up front.
const trappedCommitCodec = (trap) => ({
	capability: COMMIT_STATELESS.capability,
	schemaVersion: 1,
	encode: COMMIT_STATELESS.encode,
	get state() {
		if (trap.sprung) throw new Error('state boom');
		return undefined;
	}
});
function reusedBufferCodec() {
	const bytes = Buffer.alloc(1);
	return {
		capability: COMMIT_STATELESS.capability,
		schemaVersion: 1,
		encode(_event, data) {
			bytes[0] = data.n;
			return bytes.subarray(0);
		}
	};
}
const COMMIT_STATEFUL = {
	capability: 'fixture.commitstate:1',
	schemaVersion: 1,
	state: { onAttach() { return {}; } },
	encode(_event, data) {
		const updates = data && Array.isArray(data.updates) ? data.updates : [data];
		if (updates.some((update) => update && update.boom)) throw new Error('codec boom');
		return null;
	}
};

export function publishWireBatchCommitHooks() {
	// A batch to publish from inside the delivery policy's next decision.
	let deferredBatch = null;
	// A socket to tell, from inside a delivery decision, that the policy ran.
	let orderProbe = null;
	// The trap of the trapped codec in use, sprung by the next delivered item.
	let stateTrap = null;

	// The fixture items over the wire: `jsonBoom` becomes a payload whose
	// toJSON throws, the same delivery failure on every surface.
	const batchEntries = (items) => items.map((item) => ({
		data: item.jsonBoom ? { n: item.n, toJSON() { throw new Error('json boom'); } } : item,
		seq: item.seq
	}));
	const describeError = (cause) => cause instanceof AggregateError
		? { name: 'AggregateError', messages: cause.errors.map((error) => error.message) }
		: { name: cause.name, messages: [cause.message] };

	function init({ platform }) {
		platform.authorizeDelivery((ws, delivery) => {
			if (stateTrap !== null && delivery.event === 'item') stateTrap.sprung = true;
			if (orderProbe !== null && delivery.event === 'item') {
				const probe = orderProbe;
				orderProbe = null;
				platform.send(probe, 'contract', 'policy-side', null);
			}
			if (delivery.event === 'trigger-deferred' && deferredBatch !== null) {
				const batch = deferredBatch;
				deferredBatch = null;
				// Published while the policy is deciding: the call is deferred and
				// reports when it runs, after this decision.
				platform.publishWireBatch(batch.topic, 'item', batchEntries(batch.items), COMMIT_STATELESS,
					{ onCommit: (entry) => batch.committed.push(entry.data.n) });
				batch.duringDecision = batch.committed.length;
			}
			return true;
		});
	}

	async function message(ws, { data, platform }) {
		const request = JSON.parse(Buffer.from(data).toString());
		if (request.type === 'commit-batch') {
			await platform.subscribe(ws, request.topic);
			const committed = [];
			let error = null;
			let result = null;
			let thrown = null;
			const onCommit = request.badHook ? 'not a function' : (entry) => {
				if (request.hookThrows) throw new Error('hook boom');
				if (request.orderProbe && entry.index === 0) platform.send(ws, 'contract', 'hook-side', null);
				committed.push({ index: entry.index, n: entry.data.n, seq: entry.seq ?? null });
			};
			if (request.orderProbe) orderProbe = ws;
			const wire = request.trapState
				? trappedCommitCodec(stateTrap = { sprung: false })
				: request.reuseBuffer ? reusedBufferCodec() : request.stateful ? COMMIT_STATEFUL : COMMIT_STATELESS;
			try {
				result = platform.publishWireBatch(request.topic, 'item', batchEntries(request.items), wire, { onCommit });
			} catch (cause) {
				error = cause.message;
				thrown = describeError(cause);
			} finally {
				stateTrap = null;
			}
			platform.send(ws, 'contract', 'commit-report', { ref: request.ref, result, committed, error, thrown });
			return;
		}
		if (request.type === 'deferred-batch') {
			await platform.subscribe(ws, request.topic);
			const batch = { topic: request.topic, items: request.items, committed: [], duringDecision: null };
			deferredBatch = batch;
			platform.send(ws, 'contract', 'trigger-deferred', null);
			setTimeout(() => {
				platform.send(ws, 'contract', 'deferred-report', { ref: request.ref, duringDecision: batch.duringDecision, committed: batch.committed });
			}, 50);
			return;
		}
	}

	return { init, message };
}
