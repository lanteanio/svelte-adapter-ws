// One page that joins and leaves a group in turn, on the development and the
// test server: a list and a join per cooldown.

import { expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createGroup } from '../src/plugins/groups/server.js';
import { createTestServer } from '../src/testing.js';
import { bootViteDev } from './helpers/vite-dev.js';

/** @param {string} url @param {typeof import('vitest').expect} expect */
async function checkPacedGroup(url, expect, group, headers) {
	const socket = new WebSocket(url, { headers }), frames = [];
	socket.on('message', (raw) => frames.push(JSON.parse(raw.toString())));
	await new Promise((resolve, reject) => { socket.on('open', resolve); socket.on('error', reject); });
	const send = (type, ref) => socket.send(JSON.stringify({ type, topic: '__group:lobby', ref }));
	const until = async (done) => {
		for (const deadline = Date.now() + 5000; !done(); await new Promise((resolve) => setTimeout(resolve, 2))) {
			if (Date.now() > deadline) throw new Error('no answer: ' + JSON.stringify(frames.slice(-3)));
		}
	};
	try {
		const started = performance.now();
		let ref = 0;
		while (performance.now() - started < 1200) {
			send('subscribe', ++ref);
			await until(() => frames.some((frame) => frame.type === 'subscribed' && frame.ref === ref));
			if (performance.now() - started < 1200) send('unsubscribe');
		}
		const lists = frames.filter((frame) => frame.event === 'members').length;
		expect(lists).toBeGreaterThan(2);
		expect(lists).toBeLessThanOrEqual(1 + Math.ceil((performance.now() - started) / 250));
		expect(group.count()).toBe(1);
	} finally {
		socket.terminate();
	}
}

it('paces the joins of one page on createTestServer', async () => {
	const group = createGroup('lobby');
	const server = await createTestServer({ handler: group.hooks });
	try { await checkPacedGroup(server.wsUrl, expect, group); } finally { await server.close(); }
}, 30000);

it('paces the joins of one page in Vite', async () => {
	const group = createGroup('lobby');
	const dev = await bootViteDev({ handler: group.hooks });
	try { await checkPacedGroup('ws://127.0.0.1:' + dev.port + '/ws', expect, group, { origin: 'http://127.0.0.1:' + dev.port }); } finally { await dev.close(); }
}, 30000);
