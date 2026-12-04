import { once } from 'node:events';
import { expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const ORIGIN = 'http://127.0.0.1';
const replayModule = new URL('../src/plugins/replay/server.js', import.meta.url).href;

it('waits for subscription authorization before replaying history in the built runtime', async () => {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: [ORIGIN] }) },
		wsHandlerSource: `
			import { createReplay } from ${JSON.stringify(replayModule)};
			const replay = createReplay({ size: 10 });
			let releaseSubscribe;
			const canSubscribe = new Promise((resolve) => { releaseSubscribe = resolve; });
			let requested = false;
			export function open(ws, { platform }) {
				replay.publish(platform, 'chat', 'message', 'previous');
			}
			export async function subscribe(ws, topic) {
				if (topic === 'chat' && !requested) {
					requested = true;
					ws.send(JSON.stringify({ type: 'gate-ready' }));
				}
				await canSubscribe;
			}
			export function message(ws, ctx) {
				if (ctx.msg?.type === 'release') releaseSubscribe();
				else replay.hooks.message(ws, ctx);
			}
		`
	});
	let runtime;
	let ws;
	try {
		runtime = await bootRuntime(payload);
		ws = new WebSocket('ws://127.0.0.1:' + runtime.port + '/ws', { origin: ORIGIN });
		await once(ws, 'open');
		const atGate = once(ws, 'gate-ready');
		const end = once(ws, 'replay-end');
		const frames = [];
		ws.on('message', (raw) => {
			const frame = JSON.parse(raw.toString());
			if (frame.type === 'gate-ready') ws.emit('gate-ready');
			if (frame.topic !== '__replay:chat') return;
			frames.push(frame);
			if (frame.event === 'end' || frame.event === 'denied') ws.emit('replay-end');
		});
		ws.send(JSON.stringify({ type: 'subscribe', topic: 'chat', ref: 1 }));
		await atGate;
		ws.send(JSON.stringify({ type: 'replay', topic: 'chat', since: 0, reqId: 2 }));
		ws.send(JSON.stringify({ type: 'release' }));
		await end;
		expect(frames.map((frame) => frame.event)).toEqual(['msg', 'end']);
		expect(frames[0].data.data).toBe('previous');
	} finally {
		ws?.terminate();
		try { await runtime?.close(); }
		finally { await payload.cleanup(); }
	}
}, 15000);
