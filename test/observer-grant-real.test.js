// A page asks for the snapshot of a room, behind an upgrade hook and without a
// subscribe hook. The answer needs the same server grant as a subscribe.

import { afterAll, beforeAll, expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

let payload, runtime, client;
beforeAll(async () => {
	payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }) },
		wsHandlerSource: `
			export function upgrade() { return {}; }
			export async function open(ws, { platform }) { await platform.subscribe(ws, 'granted'); }
			export async function message(ws, { data, platform }) {
				const { room } = JSON.parse(Buffer.from(data).toString());
				platform.send(ws, 'answers', room, await platform.checkSubscribe(ws, room, { requireGrant: true }));
			}
		`
	});
	runtime = await bootRuntime(payload);
	client = await connectRealClient('ws://127.0.0.1:' + runtime.port + '/ws');
});
afterAll(async () => {
	client?.close();
	await runtime?.close();
	await payload?.cleanup();
});

async function ask(room) {
	client.send({ room });
	return (await client.waitFor((frame) => frame?.topic === 'answers' && frame.event === room, 3000))?.parsed.data;
}

it('is refused for a room the server has not granted', async () => {
	expect(await ask('somebody-else')).toBe('FORBIDDEN');
	client.send({ type: 'subscribe', topic: 'somebody-else', ref: 1 });
	expect((await client.waitFor((frame) => frame?.ref === 1, 3000))?.parsed.type).toBe('subscribe-denied');
});

it('is answered for a room the server has granted', async () => {
	expect(await ask('granted')).toBe(null);
});
