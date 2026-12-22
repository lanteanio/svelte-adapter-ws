import { afterEach, expect, it, vi } from 'vitest';
import { connect } from '../src/client.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../src/client-runtime.js';
import { WIRE_REVISION } from '../src/runtime/utils/wire-revision.js';

let connection;
let handlers;
const sockets = [];
class Socket {
	constructor() { this.readyState = 0; this.sent = []; sockets.push(this); }
	open() { this.readyState = 1; this.onopen(); }
	send(data) { this.sent.push(JSON.parse(data)); }
	// The peer never answers, so the close stays pending.
	close() { this.readyState = 2; }
	welcome(wireRevision) { this.onmessage({ data: JSON.stringify({ type: 'welcome', sessionId: 's1', wireRevision }) }); }
}

function start(options) {
	vi.useFakeTimers();
	setRuntimeEnv({ rng: { float: () => 0.5 } });
	handlers = {};
	vi.stubGlobal('WebSocket', Socket);
	vi.stubGlobal('window', {
		addEventListener(type, fn) { handlers[type] = fn; },
		removeEventListener(type) { delete handlers[type]; }
	});
	connection = connect({ url: 'ws://localhost/ws', reconnectInterval: 100, ...options });
	const statuses = [];
	connection.status.subscribe(status => statuses.push(status));
	return statuses;
}

afterEach(() => {
	connection.close();
	sockets.length = 0;
	resetRuntimeEnv();
	vi.useRealTimers();
	vi.unstubAllGlobals();
});

it('increases the delay while every incompatible welcome arrives after grace', async () => {
	start();
	for (const delay of [100, 220, 484]) {
		const attempts = sockets.length;
		sockets.at(-1).open();
		await vi.advanceTimersByTimeAsync(1000);
		sockets.at(-1).welcome(undefined);
		await vi.advanceTimersByTimeAsync(delay - 1);
		expect(sockets).toHaveLength(attempts);
		await vi.advanceTimersByTimeAsync(2);
		expect(sockets).toHaveLength(attempts + 1);
	}
});

it('ignores a late open and welcome on a socket that is already closing', async () => {
	const statuses = start();
	const [first] = sockets;
	handlers.offline();
	expect(first.readyState).toBe(2);
	first.onopen();
	first.welcome(WIRE_REVISION + 1);
	first.welcome(WIRE_REVISION);
	await vi.advanceTimersByTimeAsync(1000);
	expect(statuses).not.toContain('open');
	expect(first.sent).toEqual([]);
	expect(sockets).toHaveLength(1);
	// The handshake limit still settles the attempt without an online event.
	await vi.advanceTimersByTimeAsync(14000);
	await vi.advanceTimersByTimeAsync(100);
	expect(sockets).toHaveLength(2);
});

it('leaves no attempt timer when the network returns with no retries left', () => {
	const statuses = start({ maxReconnectAttempts: 0 });
	const timers = vi.getTimerCount();
	sockets[0].open();
	expect(vi.getTimerCount()).toBe(timers);
	handlers.offline();
	handlers.online();
	expect(statuses.at(-1)).toBe('failed');
	expect(sockets).toHaveLength(1);
	expect(vi.getTimerCount()).toBe(timers - 1);
});
