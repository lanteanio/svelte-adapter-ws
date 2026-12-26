import { describe, it, expect, afterEach } from 'vitest';

let uWS;
try {
	uWS = (await import('ws')).default;
} catch {
	uWS = null;
}

const describeUWS = uWS ? describe : describe.skip;

let server;

/**
 * Connect a ws client and capture every text frame the server sends.
 */
async function connectAndCapture(url) {
	const { WebSocket } = await import('ws');
	const ws = new WebSocket(url);
	const frames = [];
	const waiters = [];
	ws.on('message', (raw) => {
		const text = raw.toString();
		const parsed = (() => { try { return JSON.parse(text); } catch { return null; } })();
		const frame = { text, parsed };
		frames.push(frame);
		for (let i = waiters.length - 1; i >= 0; i--) {
			if (waiters[i].pred(frame)) {
				waiters[i].resolve(frame);
				waiters.splice(i, 1);
			}
		}
	});
	await new Promise((resolve, reject) => {
		ws.on('open', resolve);
		ws.on('error', reject);
	});
	return {
		ws,
		frames,
		waitFor(pred, timeout = 1000) {
			const existing = frames.find(pred);
			if (existing) return Promise.resolve(existing);
			return new Promise((resolve, reject) => {
				const timer = setTimeout(() => {
					const idx = waiters.findIndex(w => w.pred === pred);
					if (idx >= 0) waiters.splice(idx, 1);
					reject(new Error('waitFor timed out'));
				}, timeout);
				waiters.push({ pred, resolve: (f) => { clearTimeout(timer); resolve(f); } });
			});
		}
	};
}

describeUWS('subscribe ack protocol', () => {
	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('acks a successful subscribe with the original ref', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer();

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'chat', ref: 42 }));

		const ack = await client.waitFor(f => f.parsed?.type === 'subscribed');
		expect(ack.parsed.topic).toBe('chat');
		expect(ack.parsed.ref).toBe(42);

		client.ws.close();
	});

	it('emits subscribe-denied with FORBIDDEN when the hook returns false', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			handler: { subscribe() { return false; } }
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'chat', ref: 1 }));

		const ack = await client.waitFor(f => f.parsed?.type === 'subscribe-denied');
		expect(ack.parsed.topic).toBe('chat');
		expect(ack.parsed.ref).toBe(1);
		expect(ack.parsed.reason).toBe('FORBIDDEN');

		client.ws.close();
	});

	it('forwards a string return value as the denial reason', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			handler: { subscribe() { return 'UNAUTHENTICATED'; } }
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'private', ref: 7 }));

		const ack = await client.waitFor(f => f.parsed?.type === 'subscribe-denied');
		expect(ack.parsed.reason).toBe('UNAUTHENTICATED');

		client.ws.close();
	});

	it('emits subscribe-denied with INVALID_TOPIC for malformed topics', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer();

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		// Topic with embedded NUL is invalid
		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'bad\0topic', ref: 9 }));

		const ack = await client.waitFor(f => f.parsed?.type === 'subscribe-denied');
		expect(ack.parsed.reason).toBe('INVALID_TOPIC');
		expect(ack.parsed.ref).toBe(9);

		client.ws.close();
	});

	it('stays silent when the client did not send a ref (back-compat)', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			handler: { subscribe() { return false; } }
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'chat' })); // no ref

		await new Promise(r => setTimeout(r, 80));
		const acks = client.frames.filter(f => f.parsed?.type === 'subscribed' || f.parsed?.type === 'subscribe-denied');
		expect(acks).toHaveLength(0);

		client.ws.close();
	});

	it('emits one ack per topic for subscribe-batch with a ref', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			handler: {
				subscribe(_ws, topic) { return topic.startsWith('admin') ? 'FORBIDDEN' : undefined; }
			}
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({
			type: 'subscribe-batch',
			topics: ['public:a', 'admin:logs', 'public:b'],
			ref: 99
		}));

		// Wait for three acks (one per topic)
		await new Promise(r => setTimeout(r, 100));
		const acks = client.frames
			.filter(f => f.parsed?.type === 'subscribed' || f.parsed?.type === 'subscribe-denied')
			.map(f => f.parsed);
		expect(acks).toHaveLength(3);
		expect(acks.every(a => a.ref === 99)).toBe(true);
		const byTopic = Object.fromEntries(acks.map(a => [a.topic, a]));
		expect(byTopic['public:a'].type).toBe('subscribed');
		expect(byTopic['public:b'].type).toBe('subscribed');
		expect(byTopic['admin:logs'].type).toBe('subscribe-denied');
		expect(byTopic['admin:logs'].reason).toBe('FORBIDDEN');

		client.ws.close();
	});

	it('calls subscribeBatch once with all validated topics', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const calls = [];
		server = await createTestServer({
			handler: {
				subscribeBatch(_ws, topics) {
					calls.push([...topics]);
					return {};
				}
			}
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({
			type: 'subscribe-batch',
			topics: ['a', 'b', 'c'],
			ref: 1
		}));

		await new Promise(r => setTimeout(r, 80));
		expect(calls).toHaveLength(1);
		expect(calls[0]).toEqual(['a', 'b', 'c']);

		client.ws.close();
	});

	it('subscribeBatch decisions drive per-topic acks', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			handler: {
				subscribeBatch(_ws, topics) {
					const denials = {};
					for (const t of topics) {
						if (t.startsWith('admin')) denials[t] = 'FORBIDDEN';
						if (t.startsWith('locked')) denials[t] = 'PLAN_LOCKED';
					}
					return denials;
				}
			}
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({
			type: 'subscribe-batch',
			topics: ['public:a', 'admin:logs', 'locked:beta', 'public:b'],
			ref: 5
		}));

		await new Promise(r => setTimeout(r, 80));
		const acks = client.frames
			.filter(f => f.parsed?.type === 'subscribed' || f.parsed?.type === 'subscribe-denied')
			.map(f => f.parsed);
		const byTopic = Object.fromEntries(acks.map(a => [a.topic, a]));
		expect(byTopic['public:a'].type).toBe('subscribed');
		expect(byTopic['public:b'].type).toBe('subscribed');
		expect(byTopic['admin:logs']).toEqual({ type: 'subscribe-denied', topic: 'admin:logs', ref: 5, reason: 'FORBIDDEN' });
		expect(byTopic['locked:beta']).toEqual({ type: 'subscribe-denied', topic: 'locked:beta', ref: 5, reason: 'PLAN_LOCKED' });

		client.ws.close();
	});

	it('subscribeBatch is not called for INVALID_TOPIC entries', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const seen = [];
		server = await createTestServer({
			handler: {
				subscribeBatch(_ws, topics) {
					seen.push([...topics]);
					return {};
				}
			}
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		const tooLong = 'x'.repeat(300);
		client.ws.send(JSON.stringify({
			type: 'subscribe-batch',
			topics: ['ok', tooLong, 'also-ok'],
			ref: 3
		}));

		await new Promise(r => setTimeout(r, 80));
		expect(seen).toHaveLength(1);
		expect(seen[0]).toEqual(['ok', 'also-ok']);
		const denied = client.frames.find(f => f.parsed?.type === 'subscribe-denied' && f.parsed.topic === tooLong);
		expect(denied?.parsed.reason).toBe('INVALID_TOPIC');

		client.ws.close();
	});

	it('falls back to per-topic subscribe when subscribeBatch is not exported', async () => {
		const { createTestServer } = await import('../src/testing.js');
		const calls = [];
		server = await createTestServer({
			handler: {
				subscribe(_ws, topic) {
					calls.push(topic);
					return topic === 'b' ? 'FORBIDDEN' : undefined;
				}
			}
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({
			type: 'subscribe-batch',
			topics: ['a', 'b', 'c'],
			ref: 11
		}));

		await new Promise(r => setTimeout(r, 80));
		expect(calls).toEqual(['a', 'b', 'c']);
		const acks = client.frames
			.filter(f => f.parsed?.type === 'subscribed' || f.parsed?.type === 'subscribe-denied')
			.map(f => f.parsed);
		const byTopic = Object.fromEntries(acks.map(a => [a.topic, a]));
		expect(byTopic['a'].type).toBe('subscribed');
		expect(byTopic['b'].type).toBe('subscribe-denied');
		expect(byTopic['c'].type).toBe('subscribed');

		client.ws.close();
	});

	it('treats undefined return from subscribeBatch as "allow everything"', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			handler: {
				subscribeBatch() { /* no return */ }
			}
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({
			type: 'subscribe-batch',
			topics: ['a', 'b'],
			ref: 1
		}));

		await new Promise(r => setTimeout(r, 80));
		const acks = client.frames
			.filter(f => f.parsed?.type === 'subscribed' || f.parsed?.type === 'subscribe-denied')
			.map(f => f.parsed);
		expect(acks).toHaveLength(2);
		expect(acks.every(a => a.type === 'subscribed')).toBe(true);

		client.ws.close();
	});

	it('skips per-topic subscribe hook when subscribeBatch is exported', async () => {
		const { createTestServer } = await import('../src/testing.js');
		let perTopicCalls = 0;
		server = await createTestServer({
			handler: {
				subscribe() { perTopicCalls++; },
				subscribeBatch() { return {}; }
			}
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({
			type: 'subscribe-batch',
			topics: ['a', 'b', 'c'],
			ref: 1
		}));

		await new Promise(r => setTimeout(r, 80));
		expect(perTopicCalls).toBe(0);

		client.ws.close();
	});

	it('does not subscribe at the WS level when the hook denies', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({
			handler: { subscribe() { return 'FORBIDDEN'; } }
		});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');
		client.ws.send(JSON.stringify({ type: 'subscribe', topic: 'forbidden', ref: 1 }));
		await client.waitFor(f => f.parsed?.type === 'subscribe-denied');

		// Publishing to the topic should reach zero subscribers
		expect(server.platform.subscribers('forbidden')).toBe(0);
		const delivered = server.platform.publish('forbidden', 'test', {});
		expect(delivered).toBe(false);

		client.ws.close();
	});

	it('denies batch topics past the 256 cap with BATCH_OVERFLOW instead of dropping them silently', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');

		const topics = Array.from({ length: 260 }, (_, i) => 't' + i);
		client.ws.send(JSON.stringify({ type: 'subscribe-batch', topics, ref: 7 }));
		await client.waitFor(f =>
			f.parsed?.type === 'subscribe-denied' && f.parsed.topic === 't259');

		const denied = client.frames.filter(f => f.parsed?.type === 'subscribe-denied');
		expect(denied.map(f => f.parsed.topic).sort()).toEqual(['t256', 't257', 't258', 't259']);
		for (const f of denied) {
			expect(f.parsed.reason).toBe('BATCH_OVERFLOW');
			expect(f.parsed.ref).toBe(7);
		}
		await client.waitFor(f =>
			f.parsed?.type === 'subscribed' && f.parsed.topic === 't255');
		expect(client.frames.filter(f => f.parsed?.type === 'subscribed').length).toBe(256);
		// The capped topics subscribed; the overflow topics never did.
		expect(server.platform.subscribers('t0')).toBe(1);
		expect(server.platform.subscribers('t255')).toBe(1);
		expect(server.platform.subscribers('t256')).toBe(0);
		expect(server.platform.subscribers('t259')).toBe(0);

		client.ws.close();
	});

	it('keeps batch overflow silent when the batch itself was ref-less', async () => {
		const { createTestServer } = await import('../src/testing.js');
		server = await createTestServer({});

		const client = await connectAndCapture(server.wsUrl);
		await client.waitFor(f => f.parsed?.type === 'welcome');

		const topics = Array.from({ length: 258 }, (_, i) => 'u' + i);
		client.ws.send(JSON.stringify({ type: 'subscribe-batch', topics }));
		await new Promise(r => setTimeout(r, 80));

		// Silent mode: no acks and no denials, but the capped prefix subscribed.
		expect(client.frames.filter(f => f.parsed?.type === 'subscribe-denied').length).toBe(0);
		expect(client.frames.filter(f => f.parsed?.type === 'subscribed').length).toBe(0);
		expect(server.platform.subscribers('u0')).toBe(1);
		expect(server.platform.subscribers('u257')).toBe(0);

		client.ws.close();
	});
});
