import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, onTestFinished } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { WS_PENDING_REQUESTS } from '../src/runtime/utils/ws-symbols.js';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';
import { bootViteDev } from './helpers/vite-dev.js';

async function built() {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource: 'export function open() {}'
	});
	onTestFinished(() => payload.cleanup());
	const runtime = await bootRuntime(payload);
	onTestFinished(() => runtime.close());
	const { platform } = await import(pathToFileURL(join(payload.dir, 'handler/platform.js')).href);
	return { platform, wsUrl: 'ws://127.0.0.1:' + runtime.port + '/ws' };
}

const owners = [
	['another build', built],
	['a test server', async () => {
		const test = await createTestServer({});
		onTestFinished(() => test.close());
		return test;
	}],
	['Vite', async () => {
		let platform;
		const dev = await bootViteDev({
			pluginOptions: { allowedOrigins: '*' },
			handler: { init(ctx) { platform = ctx.platform; } }
		});
		onTestFinished(() => dev.close());
		return { platform, wsUrl: 'ws://127.0.0.1:' + dev.port + '/ws' };
	}]
];

it.each(owners)('isolates overlapping request timers from a build and %s on one socket', async (_, boot) => {
	const owner = await boot();
	const other = await built();
	const client = await connectRealClient(owner.wsUrl);
	onTestFinished(() => client.close());
	client.send({ type: 'subscribe', topic: 'room', ref: 42 });
	expect(await client.waitFor(f => f?.type === 'subscribed' && f.ref === 42, 2000)).not.toBeNull();
	let peer;
	owner.platform.forEachSubscriber('room', ws => { peer = ws; });
	const refs = [];
	for (const [platform, event] of [[owner.platform, 'one'], [other.platform, 'two']]) {
		const result = platform.request(peer, event, {});
		result.catch(() => {});
		const frame = await client.waitFor(f => f?.type === 'request' && f.event === event, 2000);
		refs.push({ ref: frame.parsed.ref, result, event });
	}
	expect(refs[0].ref).not.toBe(refs[1].ref);
	for (const { ref, event } of refs.toReversed()) client.send({ type: 'reply', ref, data: event });
	expect(await Promise.all(refs.map(r => r.result))).toEqual(['one', 'two']);

	// The first issuer would now reuse the second issuer's settled ref.
	const next = owner.platform.request(peer, 'three', {});
	const third = await client.waitFor(f => f?.event === 'three', 2000);
	client.send({ type: 'reply', ref: refs[1].ref, data: 'late' });
	client.send({ type: 'reply', ref: third.parsed.ref, data: 'current' });
	expect(await next).toBe('current');

	const pending = peer.getUserData()[WS_PENDING_REQUESTS];
	let nested;
	const failure = new Error('serialization failed');
	await expect(owner.platform.request(peer, 'bad', {
		toJSON() {
			nested = other.platform.request(peer, 'nested', {});
			throw failure;
		}
	})).rejects.toBe(failure);
	expect(pending.size).toBe(1);
	const closed = expect(nested).rejects.toThrow(/closed/i);
	client.close();
	await closed;
	expect(pending.size).toBe(0);
}, 30000);
