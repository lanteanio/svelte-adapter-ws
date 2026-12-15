import { once } from 'node:events';
import { get } from 'node:http';
import { createInterface } from 'node:readline';
import { expect, it, onTestFinished } from 'vitest';
import { APP_STATUS, bootViteDev } from './helpers/vite-dev.js';

const events = '/__uws/dashboard/events';

async function boot(pluginOptions) {
	const { port, httpServer, close } = await bootViteDev({ pluginOptions });
	onTestFinished(close);
	async function request(path = events, site = 'same-origin') {
		const req = get({ host: '127.0.0.1', port, path, headers: { 'sec-fetch-site': site } });
		onTestFinished(() => { req.destroy(); });
		const [response] = await once(req, 'response');
		return response;
	}
	return { request, httpServer };
}

it('leaves an unparseable path to Vite when the socket endpoint is the root', async () => {
	const { request } = await boot({ path: '/' });
	expect((await request('//')).statusCode).toBe(APP_STATUS);
	expect((await request('/?q=1')).statusCode).toBe(APP_STATUS);
});

it('accepts direct navigation and same-origin updates when the browser sends site metadata', async () => {
	const { request } = await boot();
	expect((await request('/__uws/dashboard', 'none')).statusCode).toBe(200);
	expect((await request(events, 'same-origin')).statusCode).toBe(200);
	expect((await request(events, 'same-site')).statusCode).toBe(403);
	expect((await request('/__uws/dashboard/snapshot', 'cross-site')).statusCode).toBe(403);
});

it('counts active responses until disconnect and keeps snapshots available at capacity', async () => {
	const { request, httpServer } = await boot();
	const accepted = once(httpServer, 'request');
	const first = request();
	const [incoming, outgoing] = await accepted;
	// Finishing the request body must not free a live response slot.
	if (!incoming.closed) {
		const finished = once(incoming, 'close');
		incoming.resume();
		await finished;
	}
	const streams = await Promise.all([first, ...Array.from({ length: 31 }, () => request())]);
	for (const stream of streams) expect(stream.statusCode).toBe(200);
	expect((await request()).statusCode).toBe(503);
	expect((await request('/__uws/dashboard/snapshot')).statusCode).toBe(200);
	const closed = once(outgoing, 'close');
	streams[0].destroy();
	await closed;
	expect((await request()).statusCode).toBe(200);
	expect((await request()).statusCode).toBe(503);
});

async function* sequences(stream) {
	for await (const line of createInterface({ input: stream })) {
		if (line.startsWith('data: ')) yield JSON.parse(line.slice(6)).seq;
	}
}

it('skips snapshots under backpressure while a second stream advances and resumes after drain', async () => {
	const { request, httpServer } = await boot();
	const accepted = once(httpServer, 'request');
	const slow = sequences(await request());
	const [, response] = await accepted;
	await slow.next();
	const peer = sequences(await request());
	await peer.next();

	// Fill the socket to just below its high water mark with an SSE comment.
	// The first broadcast should cross the mark, and the next should skip it.
	const socket = response.socket;
	socket.cork();
	try {
		const padding = ' '.repeat(response.writableHighWaterMark - 64);
		expect(response.write(':' + padding + '\n\n')).toBe(true);
		const sent = (await peer.next()).value;
		expect(response.writableNeedDrain).toBe(true);
		const queued = response.writableLength;
		const skipped = (await peer.next()).value;
		expect(response.writableLength).toBe(queued);
		const drained = once(response, 'drain');
		socket.uncork();
		await drained;
		expect((await slow.next()).value).toBe(sent);
		expect((await slow.next()).value).toBeGreaterThan(skipped);
	} finally {
		if (socket.writableCorked) socket.uncork();
	}
}, 10000);
