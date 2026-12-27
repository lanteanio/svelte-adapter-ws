// Several clients that send without a pause, each in a process of its own,
// against the built server. Node reads 2 MiB from each of them in one turn.

import { fork } from 'node:child_process';
import { once } from 'node:events';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createLoopHold } from '../src/runtime/utils/loop-hold.js';
import { freePort } from './helpers/real-runtime.js';
import { buildFixtureOnce } from './helpers/fixture-build.js';

const here = (file) => fileURLToPath(new URL(file, import.meta.url));

describe.runIf(process.platform === 'linux')('six clients that send without a pause', () => {
	let child, port, log = '';
	beforeAll(async () => {
		expect(buildFixtureOnce()).toBe(true);
		port = await freePort();
		child = fork(here('./helpers/static-backpressure-child.js'), [path.join(here('./fixture'), 'static'), String(port)], {
			stdio: ['ignore', 'pipe', 'pipe', 'ipc'], env: { ...process.env, ORIGIN: `http://127.0.0.1:${port}` }
		});
		for (const stream of [child.stdout, child.stderr]) stream.on('data', (chunk) => { log += chunk; });
		await once(child, 'message');
	}, 400000);
	afterAll(() => { child?.kill('SIGKILL'); });

	it('are closed until the others have their turn, and a quiet client stays', async () => {
		const quiet = new WebSocket(`ws://127.0.0.1:${port}/ws`);
		await once(quiet, 'open');
		const named = () => log.split('ADAPTER-ERR-LOOP-HELD').length - 1;
		// On a machine that handles all of it in time nobody has to go. On a busy one the
		// senders do not always fill the turns, so they get more than one try.
		for (let round = 0, longest = 601; round < 5 && longest > 600 && named() === 0; round++) {
			const senders = Array.from({ length: 6 }, () => fork(here('./helpers/raw-sender.js'), [String(port), '{"rpc":"board/known","args":[1200]}']));
			const codes = Promise.all(senders.map(async (sender) => (await once(sender, 'message'))[0]));
			let over = false;
			longest = 0;
			codes.then(() => { over = true; });
			while (!over) {
				const start = performance.now();
				expect((await fetch(`http://127.0.0.1:${port}/healthz`)).status).toBe(200);
				longest = Math.max(longest, performance.now() - start);
				await new Promise((resolve) => setTimeout(resolve, 20));
			}
			const closed = (await codes).filter((code) => code !== null);
			expect(closed.every((code) => code === 4429)).toBe(true);
			// Counted where the server names them: a sender on a busy machine may hear of its
			// close too late.
			if (round === 4 && longest > 600) await expect.poll(named, { timeout: 3000 }).toBeGreaterThan(0);
		}
		expect(quiet.readyState).toBe(WebSocket.OPEN);
		quiet.terminate();
	}, 60000);
});

describe('turns of the event loop that follow each other', () => {
	const MB = 1024 * 1024;
	/** Six connections of which four fill each turn, with `pause` ms between two turns. Returns the turn that closes one. */
	const flood = (pause, turnMs) => {
		let time = 0, turn = () => {};
		const hold = createLoopHold(() => time, (callback) => { turn = callback; });
		const clients = Array.from({ length: 6 }, () => ({}));
		for (let i = 0, next = 0; i < 20; i++) {
			for (let k = 0; k < 4; k++, next++) {
				for (let n = 0; n < 31; n++) {
					time += turnMs / 124;
					if (hold.holds(clients[next % 6], MB / 16)) return i;
				}
			}
			turn();
			time += pause;
		}
		return null;
	};

	it('count as one when they are long', () => {
		expect(flood(0, 900)).toBe(1);
	});

	it('leave a connection alone that sends one part after the other', () => {
		let time = 0, turn = () => {};
		const hold = createLoopHold(() => time, (callback) => { turn = callback; });
		const client = {};
		for (let i = 0; i < 20; i++) {
			for (let n = 0; n < 31; n++) {
				time += 640 / 31;
				expect(hold.holds(client, MB / 16)).toBe(false);
			}
			turn();
		}
	});

	it('start again after a pause or a short one', () => {
		expect(flood(300, 900)).toBe(null);
		expect(flood(0, 200)).toBe(null);
	});
});
