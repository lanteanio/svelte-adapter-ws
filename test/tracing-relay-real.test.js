import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';
import { buildFixtureOnce } from './helpers/fixture-build.js';
import { variantOut } from './fixture/variants.js';
import { connectRealClient, EVAL_TIME_ENV, freePort } from './helpers/real-runtime.js';

it.runIf(process.platform === 'linux').each([
	['0', 'traceproxy'], ['64', 'traceproxy'],
	['0', 'traceplain'], ['64', 'traceplain']
])('keeps individual publish contexts across workers with a %s KiB ring on %s', async (size, variant) => {
	expect(buildFixtureOnce(variant)).toBe(true);
	const port = await freePort();
	const env = { ...process.env };
	for (const key of [...EVAL_TIME_ENV, 'NOTIFY_SOCKET', 'SOCKET_PATH']) delete env[key];
	Object.assign(env, {
		HOST: '127.0.0.1', PORT: String(port), CLUSTER_WORKERS: '2', CLUSTER_MODE: 'reuseport',
		CLUSTER_RELAY_RING_KB: size, CLUSTER_RELAY_MAX_FRAME_KB: '1'
	});
	const entry = fileURLToPath(new URL('./fixture/' + variantOut(variant) + '/index.js', import.meta.url));
	const child = spawn(process.execPath, [entry], { env, stdio: ['ignore', 'pipe', 'pipe'] });
	const exited = once(child, 'close');
	let output = '';
	child.stdout.on('data', chunk => { output += chunk; });
	child.stderr.on('data', chunk => { output += chunk; });
	const clients = [];
	async function connect() {
		const client = await connectRealClient('ws://127.0.0.1:' + port + '/ws');
		clients.push(client);
		client.send({ type: 'whoami', nonce: clients.length });
		const identity = await client.waitFor(f => f?.event === 'whoami', 5000);
		client.thread = identity.parsed.data.threadId;
		return client;
	}
	try {
		await expect.poll(() => new Set(Array.from(output.matchAll(/Worker thread (\d+) listening/g), m => m[1])).size,
			{ timeout: 30000 }).toBe(2);
		const a = await connect();
		let b = await connect();
		while (b.thread === a.thread && clients.length < 64) b = await connect();
		expect(b.thread).not.toBe(a.thread);
		b.send({ type: 'subscribe', topic: 'traced', ref: 1 });
		expect(await b.waitFor(f => f?.type === 'subscribed' && f.topic === 'traced', 5000)).not.toBeNull();
		const first = { traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01', tracestate: 'app=west' };
		const second = { traceparent: '00-78166b3993464b47b8e4b730bf619f4c-9a9be04ce5c8224a-00' };
		a.send({ type: 'publish-traced', contexts: [first, second] });
		for (const event of ['single', 'latest', 'detached', 'group', 'deferred-single', 'deferred-latest', 'deferred-coalesced']) {
			const delivered = await b.waitFor(f => f?.event === event && f.topic === 'traced', 5000);
			expect(delivered, event + '\n' + output).not.toBeNull();
			expect(delivered.raw).not.toContain('traceparent');
			if (event === 'single') expect(delivered.parsed.data).toHaveLength(930);
		}
		b.send({ type: 'observed' });
		const observed = await b.waitFor(f => f?.event === 'observed', 5000);
		expect(observed.parsed.data).toHaveLength(7);
		expect(Object.fromEntries(observed.parsed.data)).toEqual({
			single: first, latest: second, detached: null, group: first,
			'deferred-single': second, 'deferred-latest': null, 'deferred-coalesced': second
		});
	} finally {
		for (const client of clients) client.close();
		child.kill('SIGKILL');
		await exited;
	}
}, 400000);
