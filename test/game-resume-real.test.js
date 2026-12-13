import { describe, expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { bootViteDev } from './helpers/vite-dev.js';
import { connectRealClient, hasUWS, startRealRuntime } from './helpers/real-runtime.js';

const handler = {
	resume(ws, { lastSeenSeqs, platform }) {
		if (lastSeenSeqs?.['game-resume'] != null) {
			platform.publishGame(ws, 'game-resume', 'own-game', 1);
			platform.publishGame(null, 'game-resume', 'server-game', 2);
		}
	}
};

const surfaces = [
	['production', hasUWS, async () => {
		const runtime = await startRealRuntime({ variant: 'capwire' });
		return { url: runtime.wsUrl, stop: () => runtime.stop() };
	}],
	['createTestServer', hasUWS, async () => {
		const server = await createTestServer({ handler });
		return { url: server.wsUrl, stop: () => server.close() };
	}],
	['Vite dev', true, async () => {
		const dev = await bootViteDev({ handler });
		return { url: 'ws://127.0.0.1:' + dev.port + '/ws', headers: { origin: 'http://127.0.0.1:' + dev.port }, stop: () => dev.close() };
	}]
];

for (const [surface, enabled, boot] of surfaces) {
	(enabled ? describe : describe.skip)('game recovery on ' + surface, () => {
		it('excludes the sender while capturing another publication', async () => {
			const server = await boot();
			let raw;
			try {
				raw = await connectRealClient(server.url, { headers: server.headers });
				const topic = 'game-resume';
				const ref = 34;
				raw.send({ type: 'subscribe', topic, ref, recover: { offset: 0 } });
				expect(await raw.waitFor(p => p?.ref === ref && p.type === 'subscribed', 2000)).not.toBeNull();
				expect(await raw.waitFor(p => p?.event === 'server-game', 2000)).not.toBeNull();
				expect(raw.frames.flatMap(frame => {
					const p = JSON.parse(frame);
					return p.topic === topic && p.event ? [p.event] : [];
				})).toEqual(['server-game']);
			} finally {
				raw?.close();
				await server.stop();
			}
		}, 400000);
	});
}
