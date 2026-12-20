const STATE = Symbol.for('fixture.disconnect-recovery.state');
const SELECT_BATCH = Symbol.for('fixture.disconnect-recovery.select-batch');

async function park(ws, name) {
	const state = globalThis[STATE];
	state.events.push(name);
	state.ud = ws.getUserData();
	if (!state.instrumented) {
		state.instrumented = true;
		const send = ws.send;
		ws.send = function (...args) {
			if (state.closedSeen) state.lateSends.push(args[0]);
			return send.apply(this, args);
		};
		const subscribe = ws.subscribe;
		ws.subscribe = function (...args) {
			if (state.closedSeen) state.lateSubscribes.push(args[0]);
			return subscribe.apply(this, args);
		};
	}
	if (name !== state.step) return;
	state.entered.resolve();
	await state.gate.promise;
	state.released.resolve();
}

export async function subscribe(ws) {
	await park(ws, 'subscribe');
	return true;
}

async function subscribeBatchHook(ws) {
	await park(ws, 'subscribeBatch');
	return {};
}

export let subscribeBatch;
globalThis[SELECT_BATCH] = (enabled) => {
	subscribeBatch = enabled ? subscribeBatchHook : undefined;
};

export async function resume(ws, { lastSeenSeqs, platform }) {
	const state = globalThis[STATE];
	await park(ws, 'resume');
	if (state.live) platform.send(ws, 'probe', 'history', { topics: Object.keys(lastSeenSeqs) });
}

export function close(ws) {
	const state = globalThis[STATE];
	if (!state) return;
	state.events.push('close');
	state.closedSeen = true;
	state.ud ??= ws.getUserData();
	state.closed.resolve();
}
