// Arming client subscription authorization on a running production server.
// A single subscribe frame accepted before that point is withdrawn and answered
// with the usual denial. A topic the server granted afterwards stays.

import { afterAll, beforeAll, expect, it } from 'vitest';
import { buildFixtureOnce } from './helpers/fixture-build.js';
import { connectRealClient, hasUWS, startRealRuntime } from './helpers/real-runtime.js';

let runtime;
let client;
beforeAll(async () => {
	expect(buildFixtureOnce('default')).toBe(true);
	runtime = await startRealRuntime();
	client = await connectRealClient(runtime.wsUrl);
}, 400000);
afterAll(async () => {
	client?.close();
	await runtime?.stop();
});

it.runIf(hasUWS)('withdraws a client subscription and keeps a later server grant', async () => {
	const { platform } = runtime.handler;
	for (const [topic, ref] of [['arming:raw', 1], ['arming:granted', 2], ['arming:silent', undefined]]) {
		client.send({ type: 'subscribe', topic, ref });
	}
	await expect.poll(() => platform.subscribers('arming:silent')).toBe(1);
	const sockets = [];
	platform.forEachSubscriber('arming:granted', ws => sockets.push(ws));
	expect(sockets).toHaveLength(1);
	expect(await platform.subscribe(sockets[0], 'arming:granted')).toBeNull();

	expect(platform.authorizeWireSubscribe('strict')).toBe('strict');

	expect(platform.subscribers('arming:raw')).toBe(0);
	expect(platform.subscribers('arming:silent')).toBe(0);
	expect(platform.subscribers('arming:granted')).toBe(1);
	expect((await client.waitFor(f => f?.type === 'subscribe-denied', 2000))?.parsed)
		.toEqual({ type: 'subscribe-denied', topic: 'arming:raw', ref: 1, reason: 'FORBIDDEN' });
	platform.publish('arming:raw', 'put', 1);
	platform.publish('arming:granted', 'put', 2);
	expect((await client.waitFor(f => f?.event === 'put', 2000))?.parsed).toMatchObject({ topic: 'arming:granted', data: 2 });
	expect(client.frames.filter(line => line.includes('"event":"put"'))).toHaveLength(1);
	expect(client.frames.filter(line => line.includes('subscribe-denied'))).toHaveLength(1);
});
