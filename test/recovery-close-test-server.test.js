import { once } from 'node:events';
import { expect, it } from 'vitest';
import { createTestServer } from '../src/testing.js';
import { mayHoldAfterClose } from '../src/connection.js';
import { connectRealClient } from './helpers/real-runtime.js';

it('marks a recovery close after a refused test-server resume flush', async () => {
	const refused = [];
	const closes = [];
	const server = await createTestServer({ handler: {
		resume(ws, { platform }) {
			const send = ws.send;
			ws.send = function (payload, ...args) {
				const frame = typeof payload === 'string' ? JSON.parse(payload) : null;
				if (frame?.event === 'tick' || frame?.event === 'truncated') {
					refused.push(frame.event);
					return 2;
				}
				return send.call(this, payload, ...args);
			};
			platform.publish('room', 'tick', 1);
		},
		close(_ws, context) {
			closes.push({ code: context.code, recovery: context.recovery, held: mayHoldAfterClose(context) });
		}
	} });
	let peer;
	try {
		peer = await connectRealClient(server.wsUrl);
		const closed = once(peer.ws, 'close');
		peer.send({ type: 'subscribe', topic: 'room', ref: 1, recover: { offset: 0 } });
		const [code, reason] = await closed;
		expect([code, String(reason)]).toEqual([1013, 'Resume incomplete']);
		expect(refused).toEqual(['tick', 'truncated']);
		expect(closes).toEqual([{ code: 1013, recovery: true, held: true }]);
	} finally {
		peer?.close();
		await server.close();
	}
});
