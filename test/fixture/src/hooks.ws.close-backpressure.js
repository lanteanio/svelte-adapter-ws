const targets = new Map();
const closed = new Map();
const ceiling = 65_536;
const filler = new Uint8Array(1024 * 1024).fill(0xab);

export function upgrade({ url }) {
	return { backpressureTestId: new URL(url, 'http://fixture.invalid').searchParams.get('backpressure') };
}

export function open(ws) {
	const id = ws.getUserData().backpressureTestId;
	if (id !== null) targets.set(id, ws);
}

export function message(ws, { data, platform }) {
	const msg = JSON.parse(Buffer.from(data).toString());
	const target = targets.get(msg.id);
	const reply = (event, info) => platform.send(ws, 'bp-observer', event, { ...info, nonce: msg.nonce });
	if (msg.type === 'status') {
		reply('status', { active: target !== undefined, closed: closed.get(msg.id) ?? null, connections: platform.connections });
		return;
	}
	if (msg.type !== 'close-under-pressure' || target === undefined) return;

	// The transport owns its actual kernel and user-space write queues. Each
	// attempt sends at most 32 MiB to a paused local reader, then proves a write
	// was shed while the adapter's configured threshold was exceeded.
	let accepted = 0;
	while (accepted < 32 && target.getBufferedAmount() < ceiling) {
		if (target.send(filler, true) === 2) break;
		accepted++;
	}
	const queued = target.getBufferedAmount();
	const shed = target.send('over the cap');
	target.end(msg.code, msg.reason);
	reply('closing', { queued, accepted, shed });
}

export function close(ws, { code, message }) {
	const id = ws.getUserData().backpressureTestId;
	if (id === null) return;
	targets.delete(id);
	closed.set(id, { code, reason: Buffer.from(message).toString('utf8') });
}
