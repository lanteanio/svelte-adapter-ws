// The render a request may share is keyed by origin as well as by path, and a
// waiter whose leader went away follows the request that takes its place.

import { request } from 'node:http';
import { afterAll, beforeAll, beforeEach, expect, it } from 'vitest';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

let payload;
let runtime;
const app = {};

beforeAll(async () => {
	globalThis.__sharingHosts = app;
	payload = buildRuntime({
		native: true,
		serverSource: `
export class Server {
	async init() {}
	async respond(request) {
		const app = globalThis.__sharingHosts;
		const n = ++app.renders;
		await app.gate;
		return new Response(n + ' ' + new URL(request.url).host, { headers: { 'cache-control': 'public' } });
	}
}`
	});
	runtime = await bootRuntime(payload);
}, 60000);
afterAll(async () => {
	await runtime?.close();
	payload?.cleanup();
	delete globalThis.__sharingHosts;
});
beforeEach(() => {
	app.renders = 0;
	app.gate = undefined;
});

function get(path, host) {
	let req;
	const body = new Promise((resolve, reject) => {
		req = request(runtime.origin + path, { headers: { host }, agent: false }, (res) => {
			const chunks = [];
			res.on('data', (chunk) => chunks.push(chunk));
			res.on('end', () => resolve(Buffer.concat(chunks).toString()));
		});
		req.on('error', reject);
		req.end();
	});
	body.catch(() => {});
	return { req, body };
}

it('renders the same path separately for each host', async () => {
	await get('/hosts', 'one.example').body;
	await get('/hosts', 'two.example').body;
	const gate = Promise.withResolvers();
	app.renders = 0;
	app.gate = gate.promise;
	const one = get('/hosts', 'one.example');
	await expect.poll(() => app.renders).toBe(1);
	const two = get('/hosts', 'two.example');
	await expect.poll(() => app.renders).toBe(2);
	gate.resolve();
	expect(await Promise.all([one.body, two.body])).toEqual(['1 one.example', '2 two.example']);
});

it('lets one waiter render for the others once their leader goes away', async () => {
	await get('/departed', 'one.example').body;
	const gate = Promise.withResolvers();
	app.renders = 0;
	app.gate = gate.promise;
	const leader = get('/departed', 'one.example');
	await expect.poll(() => app.renders).toBe(1);
	const waiters = Array.from({ length: 5 }, () => get('/departed', 'one.example'));
	// The waiters hold no render of their own, so only the connection count
	// tells that they arrived.
	await expect.poll(() => new Promise((resolve) => runtime.handler.server.getConnections((_, n) => resolve(n)))).toBe(6);
	await new Promise((resolve) => setTimeout(resolve, 50));
	expect(app.renders).toBe(1);
	leader.req.destroy();
	await expect.poll(() => app.renders).toBe(2);
	gate.resolve();
	expect(await Promise.all(waiters.map((waiter) => waiter.body))).toEqual(Array(5).fill('2 one.example'));
	expect(app.renders).toBe(2);
});
