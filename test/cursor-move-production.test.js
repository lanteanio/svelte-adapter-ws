import { expect, it } from 'vitest';
import { encodeCursorMove } from '../src/plugins/cursor/codec.js';
import { buildBinaryFrame } from '../src/runtime/wire.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

it('routes negotiated cursor moves through the built message hook with full precision', async () => {
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: `export function message(ws, { msg }) {
			if (msg?.type === 'cursor') ws.send(JSON.stringify({ received: msg }));
		}`
	});
	let runtime;
	let client;
	try {
		runtime = await bootRuntime(payload);
		client = await connectRealClient('ws://127.0.0.1:' + runtime.port + '/ws');
		const bind = { type: 'ingress-bind', id: 1, kind: 'cursor.move:1', target: { topic: 'board' } };
		client.send(bind);
		client.send({ type: 'hello', caps: ['wire.ingress:1'] });
		expect(await client.waitFor((frame) => frame?.type === 'ingress-ok')).not.toBeNull();
		expect(client.frames.map((frame) => JSON.parse(frame)).some((frame) => frame.id === bind.id)).toBe(false);

		client.send(bind);
		expect(await client.waitFor((frame) => frame?.type === 'ingress-bound' && frame.id === bind.id)).not.toBeNull();
		const data = { x: 1 / 3, y: -Math.PI * 1024 };
		client.ws.send(buildBinaryFrame(1, bind.id, 1, encodeCursorMove(data)));
		const received = await client.waitFor((frame) => frame?.received?.type === 'cursor');
		expect(received?.parsed.received).toEqual({ type: 'cursor', topic: 'board', data });
	} finally {
		client?.close();
		try { await runtime?.close(); }
		finally { await payload.cleanup(); }
	}
}, 15000);
