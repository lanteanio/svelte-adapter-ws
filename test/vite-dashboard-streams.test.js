import { once } from 'node:events';
import { get } from 'node:http';
import { json, text } from 'node:stream/consumers';
import { expect, it, onTestFinished } from 'vitest';
import { bootViteDev } from './helpers/vite-dev.js';

const events = '/__uws/dashboard/events';

async function boot() {
	const { port, httpServer, close } = await bootViteDev();
	onTestFinished(close);
	async function request(path = events, site = 'same-origin') {
		const req = get({ host: '127.0.0.1', port, path, headers: { 'sec-fetch-site': site } });
		onTestFinished(() => { req.destroy(); });
		const [response] = await once(req, 'response');
		return response;
	}
	return { request, httpServer };
}

it('accepts direct navigation and same-origin updates when the browser sends site metadata', async () => {
	const { request } = await boot();
	expect((await request('/__uws/dashboard', 'none')).statusCode).toBe(200);
	expect((await request(events, 'same-origin')).statusCode).toBe(200);
	expect((await request(events, 'same-site')).statusCode).toBe(403);
	expect((await request('/__uws/dashboard/snapshot', 'cross-site')).statusCode).toBe(403);
});

it('says why it refuses an event stream past the cap', async () => {
	const { request } = await boot();
	await Promise.all(Array.from({ length: 32 }, () => request()));
	const refused = await request();
	expect(refused.statusCode).toBe(503);
	expect(await text(refused)).toBe('Too many open dashboard event streams');
});

it('takes no snapshot while every event stream is blocked', async () => {
	const { request, httpServer } = await boot();
	const accepted = once(httpServer, 'request');
	await request();
	const [, response] = await accepted;
	const { socket } = response;
	const seq = async () => (await json(await request('/__uws/dashboard/snapshot'))).seq;
	socket.cork();
	try {
		expect(response.write(':' + ' '.repeat(response.writableHighWaterMark) + '\n\n')).toBe(false);
		const before = await seq();
		// Long enough for two updates, which come once a second.
		await new Promise((resolve) => setTimeout(resolve, 2200));
		expect(await seq()).toBe(before + 1);
	} finally {
		socket.uncork();
	}
}, 10000);
