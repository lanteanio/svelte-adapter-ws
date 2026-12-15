import { once } from 'node:events';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import WebSocket from 'ws';
import { expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { WS_CAPS } from '../src/runtime/utils/ws-symbols.js';

async function exerciseProduction(run) {
	const payload = buildRuntime({
		native: true,
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 })
		},
		wsHandlerSource: `
			import { connection } from '../test-connection.js';
			export function open(ws) { connection.socket = ws; }
			export function drain() { connection.drains++; }
		`,
		files: { 'test-connection.js': 'export const connection = { socket: undefined, drains: 0 };' }
	});

	let runtime;
	let client;
	try {
		runtime = await bootRuntime(payload);
		const load = (file) => import(pathToFileURL(path.join(payload.dir, file)).href);
		const { connection } = await load('test-connection.js');
		const { deliveryAuthorization } = await load('handler/delivery-authorization.js');
		const { relayPublishWire } = await load('handler/platform.js');
		const { sendControl } = await load('handler/control-egress.js');
		const { wss } = await load('handler/realtime.js');
		const resume = await load('handler/resume-buffer.js');
		client = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
		await once(client, 'open');
		await expect.poll(() => connection.socket).toBeDefined();
		await run({
			gate: deliveryAuthorization, platform: runtime.handler.platform, socket: connection.socket,
			client, raw: wss.clients.values().next().value, connection, sendControl, resume, relayPublishWire
		});
	} finally {
		client?.terminate();
		try {
			await runtime?.close();
		} finally {
			payload.cleanup();
		}
	}
}

it('holds production platform delivery and keeps control frames in order', async () => {
	await exerciseProduction(async ({ gate, platform, socket, client, sendControl }) => {
		const reported = [];
		const frames = [];
		const decision = Promise.withResolvers();
		gate.configure((recipient, delivery) => {
			expect(recipient).toBe(socket);
			reported.push(delivery);
			return decision.promise;
		});
		client.on('message', (frame) => frames.push(JSON.parse(frame.toString())));

		expect(platform.send(socket, 'room', 'event', { visible: true })).toBe(0);
		expect(platform.bufferedAmount(socket)).toBeGreaterThan(0);
		sendControl(socket, '{"type":"test-control"}');
		expect(reported).toEqual([
			{ topic: 'room', event: 'event', data: { visible: true }, binary: false, kind: 'message' }
		]);

		decision.resolve(true);
		await expect.poll(() => frames.at(-1)).toEqual({ type: 'test-control' });
		expect(frames.slice(-2)).toEqual([
			{ topic: 'room', event: 'event', data: { visible: true } },
			{ type: 'test-control' }
		]);
		expect(platform.bufferedAmount(socket)).toBe(0);
	});
});

it.each([
	{ outcome: 'denial', code: 1013, decide: () => false },
	{ outcome: 'failure', code: 1011, decide: () => { throw new Error('policy unavailable'); } }
])('skips application drain while a policy $outcome closes the connection', async ({ code, decide }) => {
	await exerciseProduction(async ({ gate, platform, socket, client, raw, connection, sendControl }) => {
		const peerClose = once(client, 'close');
		const closeRequests = [];
		const writes = [];
		const rawClose = raw.close;
		let buffered = 1;
		client.on('message', (frame) => writes.push(JSON.parse(frame.toString())));
		Object.defineProperty(raw, 'bufferedAmount', { configurable: true, get: () => buffered });
		raw.close = (...args) => closeRequests.push(args);
		try {
			platform.authorizeDelivery(() => {
				buffered = 64;
				return decide();
			});
			expect(platform.send(socket, 'room', 'held', null)).toBe(0);
			expect(sendControl(socket, '{"type":"test-control"}')).toBe(0);
			expect(gate.pendingBytes(socket)).toBeGreaterThan(0);

			buffered = 0;
			await expect.poll(() => closeRequests.length).toBe(1);
			const [actualCode, reason] = closeRequests[0];
			expect(actualCode).toBe(code);
			expect(raw.readyState).toBe(WebSocket.OPEN);
			expect(gate.pendingBytes(socket)).toBe(0);
			expect(gate.holding).toBe(0);
			expect(gate.drain(socket)).toBe(false);
			socket._checkDrain();
			expect(connection.drains).toBe(0);

			buffered = 0;
			rawClose.call(raw, actualCode, reason);
			expect((await peerClose)[0]).toBe(code);
			expect(writes.filter(frame => frame.event === 'held' || frame.type === 'test-control')).toEqual([]);
		} finally {
			raw.close = rawClose;
			delete raw.bufferedAmount;
		}
	});
});

it.each(['an option getter', 'JSON serialization'])('checks a policy installed during %s', async (when) => {
	await exerciseProduction(async ({ platform, socket, client }) => {
		const decisions = [];
		const closed = once(client, 'close');
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const configure = () => platform.authorizeDelivery((_recipient, delivery) => {
			decisions.push(delivery.event);
			return false;
		});
		const options = when === 'an option getter' ? { get seq() { configure(); return false; } } : { seq: false };
		const data = when === 'JSON serialization' ? { toJSON() { configure(); return 1; } } : 1;
		platform.publish('room', 'checked', data, options);
		expect((await closed)[0]).toBe(1013);
		expect(decisions).toEqual(['checked']);
	});
});

it('skips the options-body lookup for an unarmed direct wire publish', async () => {
	await exerciseProduction(async ({ platform, socket, client }) => {
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const received = once(client, 'message');
		const options = { seq: false };
		const codec = { capability: 'test.unarmed-direct:1', schemaVersion: 1, encode: () => Uint8Array.of(1) };
		const get = WeakMap.prototype.get;
		let lookups = 0;
		WeakMap.prototype.get = function (key) {
			if (key === options) lookups++;
			return get.call(this, key);
		};
		try {
			expect(platform.publishWire('room', 'direct', { visible: true }, codec, options)).toBe(true);
			expect(lookups).toBe(0);
			// Prove the same counter sees a lookup once a policy is installed.
			platform.authorizeDelivery(() => true);
			expect(platform.publishWire('room', 'control', null, codec, options)).toBe(true);
			expect(lookups).toBeGreaterThan(0);
		} finally {
			WeakMap.prototype.get = get;
		}
		const [frame] = await received;
		expect(JSON.parse(frame.toString())).toEqual({ topic: 'room', event: 'direct', data: { visible: true } });
	});
});

it('ignores public extra arguments that imitate a prepared publish body', async () => {
	await exerciseProduction(async ({ platform, socket, client }) => {
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const received = once(client, 'message');
		expect(platform.publish.length).toBe(4);
		const forged = '{"topic":"room","event":"forged","data":"replacement"}';
		expect(platform.publish(
			'room', 'actual', 'original', { seq: false, relay: false },
			Symbol.for('adapter-ws.publish-prepared'), forged
		)).toBe(true);
		const [frame] = await received;
		expect(JSON.parse(frame.toString())).toEqual({ topic: 'room', event: 'actual', data: 'original' });
	});
});

it('keeps a deferred publish body stable when its input is mutated', async () => {
	await exerciseProduction(async ({ platform, socket, client }) => {
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const frames = [];
		client.on('message', (frame) => {
			const parsed = JSON.parse(frame.toString());
			if (parsed.topic === 'room') frames.push(parsed);
		});
		const data = { value: 'before' };
		let deferred;
		platform.authorizeDelivery((_recipient, delivery) => {
			if (delivery.event === 'trigger') {
				deferred = platform.publish('room', 'deferred', data, { seq: false, relay: false });
				data.value = 'after';
			}
			return true;
		});
		platform.publish('room', 'trigger', null, { seq: false, relay: false });
		expect(deferred).toBe(true);
		await expect.poll(() => frames.map((frame) => frame.event)).toEqual(['trigger', 'deferred']);
		expect(frames[1].data).toEqual({ value: 'before' });
	});
});

it('serializes the deferred wire body again when authorization resets before replay', async () => {
	await exerciseProduction(async ({ gate, platform, socket, client }) => {
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const frames = [];
		client.on('message', (frame) => {
			const parsed = JSON.parse(frame.toString());
			if (parsed.topic === 'room') frames.push(parsed);
		});
		let serializations = 0;
		const data = { value: 'before', toJSON() { serializations++; return { value: this.value }; } };
		const codec = { capability: 'test.deferred-reset:1', schemaVersion: 1, encode: () => null };
		let deferred;
		platform.authorizeDelivery((_recipient, delivery) => {
			if (delivery.event === 'trigger') {
				deferred = platform.publishWire('room', 'deferred', data, codec, { seq: false, relay: false });
				gate.reset();
				data.value = 'after';
			}
			return true;
		});
		platform.publish('room', 'trigger', null, { seq: false, relay: false });
		expect(deferred).toBe(true);
		await expect.poll(() => frames.map((frame) => frame.event)).toEqual(['trigger', 'deferred']);
		expect(frames[1].data).toEqual({ value: 'after' });
		expect(serializations).toBe(2);
	});
});

it('keeps relay authority and origin sequence when a deferred wire publish replays after reset', async () => {
	await exerciseProduction(async ({ gate, platform, socket, client, relayPublishWire }) => {
		const capability = 'test.deferred-relay-reset:1';
		const codec = { capability, schemaVersion: 1, encode: () => null };
		platform.registerWireCodec(codec);
		client.send(JSON.stringify({ type: 'hello', caps: [capability] }));
		await expect.poll(() => socket.getUserData()[WS_CAPS]?.has(capability)).toBe(true);
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const frames = [];
		client.on('message', (frame) => {
			const parsed = JSON.parse(frame.toString());
			if (parsed.topic === 'room') frames.push(parsed);
		});
		const data = { value: 'before' };
		let deferred;
		platform.authorizeDelivery((_recipient, delivery) => {
			if (delivery.event === 'trigger') {
				deferred = relayPublishWire('room', 'deferred-relay', data, capability, 99, false);
				gate.reset();
				data.value = 'after';
			}
			return true;
		});
		platform.publish('room', 'trigger', null, { seq: false, relay: false });
		expect(deferred).toBe(true);
		await expect.poll(() => frames.map((frame) => frame.event)).toEqual(['trigger', 'deferred-relay']);
		expect(frames[1]).toMatchObject({ seq: 99, data: { value: 'before' } });
	});
});

it.each(['batch', 'publishBatched-fast', 'publishBatched-slow', 'publishWireBatch', 'sendWireBatch', 'sendWire'])('serializes %s bodies again when authorization resets before replay', async (lane) => {
	await exerciseProduction(async ({ gate, platform, socket, client }) => {
		if (lane === 'publishBatched-fast') {
			client.send(JSON.stringify({ type: 'hello', caps: ['batch'] }));
			await expect.poll(() => socket.getUserData()[WS_CAPS]?.has('batch')).toBe(true);
		}
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const frames = [];
		client.on('message', (frame) => frames.push(frame.toString()));
		let serializations = 0;
		const data = { value: 'before', toJSON() { serializations++; return { value: this.value }; } };
		const codec = { capability: `test.deferred-${lane}:1`, schemaVersion: 1, encode: () => null };
		platform.authorizeDelivery((_recipient, delivery) => {
			if (delivery.event === 'trigger') {
				const message = { topic: 'room', event: 'deferred', data, options: { seq: false, relay: false } };
				if (lane === 'batch') platform.batch([message]);
				else if (lane.startsWith('publishBatched')) platform.publishBatched([message]);
				else if (lane === 'publishWireBatch') platform.publishWireBatch('room', 'deferred', [{ data }], codec, { seq: false, relay: false });
				else if (lane === 'sendWireBatch') platform.sendWireBatch(socket, 'room', 'deferred', [{ data }], codec);
				else platform.sendWire(socket, 'room', 'deferred', data, codec, { seq: false });
				gate.reset();
				data.value = 'after';
			}
			return true;
		});
		platform.publish('room', 'trigger', null, { seq: false, relay: false });
		await expect.poll(() => frames.some((frame) => frame.includes('"event":"deferred"'))).toBe(true);
		expect(frames.filter((frame) => frame.includes('"event":"deferred"')).join('\n')).toContain('"value":"after"');
		expect(frames.filter((frame) => frame.includes('"event":"deferred"')).join('\n')).not.toContain('"value":"before"');
		expect(serializations).toBe(2);
	});
});

it.each(['an option getter', 'codec encoding'])('checks a binary publish when a policy is installed during %s', async (when) => {
	await exerciseProduction(async ({ platform, socket, client }) => {
		const capability = 'test.policy-install:1';
		const closed = once(client, 'close');
		const checked = [];
		const configure = () => platform.authorizeDelivery((_recipient, delivery) => {
			checked.push([delivery.topic, delivery.binary]);
			return false;
		});
		let optionReads = 0;
		const options = { get seq() { optionReads++; if (when === 'an option getter') configure(); return false; } };
		const codec = {
			capability, schemaVersion: 1,
			encode() {
				if (when === 'codec encoding') configure();
				return Uint8Array.of(1);
			}
		};
		client.send(JSON.stringify({ type: 'hello', caps: [capability] }));
		await expect.poll(() => socket.getUserData()[WS_CAPS]?.has(capability)).toBe(true);
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		platform.publishWire('room', 'checked', 1, codec, options);
		expect((await closed)[0]).toBe(1013);
		expect(optionReads).toBe(1);
		expect(checked).toEqual([['room', true]]);
	});
});

it('clears the worker policy flag after init fails and arms it after retry', async () => {
	const payload = buildRuntime({
		native: true,
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: `
			let attempt = 0;
			export function init({ platform }) {
				platform.authorizeDelivery(() => true);
				if (++attempt === 1) throw new Error('init failed');
			}
		`
	});
	try {
		const load = (file) => import(pathToFileURL(path.join(payload.dir, file)).href);
		const { fireInitOnce } = await load('handler/realtime.js');
		const worker = await load('handler/delivery-authorization.js');
		await expect(fireInitOnce()).rejects.toThrow('init failed');
		expect(worker.deliveryAuthorizationArmed).toBe(false);
		expect(worker.deliveryAuthorization.armed).toBe(false);
		await fireInitOnce();
		expect(worker.deliveryAuthorizationArmed).toBe(true);
		expect(worker.deliveryAuthorization.armed).toBe(true);
	} finally {
		payload.cleanup();
	}
});

it.each([false, true])('signals a late resume drop or closes once when the marker drops (%s)', async (dropMarker) => {
	await exerciseProduction(async ({ gate, platform, socket, client, resume }) => {
		const frames = [];
		const decision = Promise.withResolvers();
		const refused = Promise.withResolvers();
		const closed = once(client, 'close');
		client.on('message', (frame) => frames.push(JSON.parse(frame.toString())));
		gate.configure((_recipient, delivery) => delivery.event === 'held' ? decision.promise : true);
		const send = socket.send;
		socket.send = function (payload, ...args) {
			const event = JSON.parse(payload).event;
			if (event === (dropMarker ? 'truncated' : 'flushed')) {
				refused.resolve();
				return 2;
			}
			return send.call(this, payload, ...args);
		};
		expect(platform.send(socket, 'room', 'held', null)).toBe(0);
		const handle = resume.beginResumeCapture(['room'], socket);
		handle.entries[0].buffer.overflow = dropMarker;
		if (!dropMarker) handle.entries[0].buffer.frames.push({
			seq: 2, envelope: '{"topic":"room","event":"flushed","data":null}', compress: false
		});
		expect(resume.flushResumeTopic(handle, 'room', 0)).toBe(false);
		decision.resolve(true);
		await refused.promise;
		if (dropMarker) {
			const [code, reason] = await closed;
			expect([code, reason.toString()]).toEqual([1013, 'Resume incomplete']);
			expect(frames.some((frame) => frame.event === 'truncated')).toBe(false);
		} else {
			gate.drain(socket);
			await expect.poll(() => frames.at(-1)?.event).toBe('truncated');
			expect(frames.slice(-2).map((frame) => frame.event)).toEqual(['held', 'truncated']);
		}
	});
});

it('drops held production writes when the recipient closes during its decision', async () => {
	await exerciseProduction(async ({ gate, platform, socket, client }) => {
		const frames = [];
		const closed = once(client, 'close');
		client.on('message', (frame) => frames.push(JSON.parse(frame.toString())));
		gate.configure((recipient) => {
			expect(platform.send(recipient, 'room', 'nested', 1)).toBe(0);
			recipient.end(4401, 'closed by policy');
			return true;
		});
		platform.send(socket, 'room', 'outer', 2);

		const [code] = await closed;
		expect(code).toBe(4401);
		expect(frames).toEqual([]);
		expect(gate.holding).toBe(0);
	});
});

it('finishes an armed publish when its commit hook throws', async () => {
	await exerciseProduction(async ({ platform, socket, client }) => {
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		const frames = [];
		client.on('message', (frame) => {
			const parsed = JSON.parse(frame.toString());
			if (parsed.topic === 'room') frames.push(parsed.event);
		});
		platform.authorizeDelivery((_recipient, delivery) => {
			if (delivery.event === 'outer') {
				platform.publish('room', 'nested', 2, { seq: false, relay: false });
			}
			return true;
		});
		expect(() => platform.publish('room', 'outer', 1, {
			seq: false,
			relay: false,
			onCommit() { throw new Error('commit failed'); }
		})).toThrow('commit failed');
		await expect.poll(() => frames).toEqual(['outer', 'nested']);
	});
});

it('commits a production batch before a policy-issued publish', async () => {
	await exerciseProduction(async ({ gate, platform, socket, client }) => {
		const events = [];
		const frames = [];
		expect(await platform.subscribe(socket, 'room')).toBeNull();
		client.on('message', (frame) => frames.push(JSON.parse(frame.toString())));
		gate.configure((_socket, delivery) => {
			events.push('decide ' + delivery.event);
			if (delivery.event === 'first') {
				const nested = { value: 1 };
				platform.publish('room', 'nested', nested, {
					onCommit() { events.push('commit nested'); }
				});
				nested.value = 2;
			}
			return true;
		});
		platform.batch([
			{ topic: 'room', event: 'first', data: null, options: { onCommit() { events.push('commit first'); } } },
			{ topic: 'room', event: 'second', data: null, options: { onCommit() { events.push('commit second'); } } }
		]);
		expect(events).toEqual([
			'decide first', 'commit first', 'decide second', 'commit second', 'decide nested', 'commit nested'
		]);
		await expect.poll(() => frames.at(-1)?.event).toBe('nested');
		expect(frames.slice(-3).map((entry) => entry.event)).toEqual(['first', 'second', 'nested']);
		expect(frames.at(-1).data).toEqual({ value: 1 });
	});
});
