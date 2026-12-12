import { expect, it } from 'vitest';
import { connectRealClient, startRealRuntime } from './helpers/real-runtime.js';

it('authorizes an unheld presence tap in the built handler without joining the roster', async () => {
	const server = await startRealRuntime({ variant: 'plugintaps' });
	const clients = [];
	async function connect() {
		const client = await connectRealClient(server.wsUrl);
		clients.push(client);
		return client;
	}
	try {
		const member = await connect();
		const observer = await connect();
		const topic = 'open-room';
		const tap = '__presence:' + topic;
		const state = frame => frame?.topic === tap && frame.event === 'state';
		member.send({ type: 'presence-join', topic });
		const roster = await member.waitFor(state);
		expect(Object.keys(roster.parsed.data)).toHaveLength(1);
		observer.send({ type: 'subscribe', topic: tap, ref: 1 });
		expect(await observer.waitFor(frame => frame?.type === 'subscribed' && frame.ref === 1)).not.toBeNull();
		const snapshot = await observer.waitFor(state);
		expect(snapshot.parsed.data).toEqual(roster.parsed.data);
		const late = await connect();
		late.send({ type: 'presence-join', topic });
		const updated = await late.waitFor(state);
		expect(Object.keys(updated.parsed.data)).toHaveLength(2);
		expect(await observer.waitFor(frame => frame?.topic === tap && frame.event === 'diff')).not.toBeNull();
	} finally {
		for (const client of clients) client.ws.terminate();
		await server.stop();
	}
}, 120000);
