import { Agent, request } from 'node:http';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { gunzipSync } from 'node:zlib';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { hasUWS, startRealRuntime } from './helpers/real-runtime.js';

function read(url, options = {}, onFirst) {
	return new Promise((resolve, reject) => {
		const req = request(url, options, res => {
			const chunks = [];
			res.on('data', chunk => { if (!chunks.length) onFirst?.(); chunks.push(chunk); });
			res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
			res.on('error', reject);
		});
		req.setTimeout(3000, () => req.destroy(new Error('response deadline')));
		req.on('error', reject); req.end();
	});
}

(hasUWS ? describe : describe.skip)('SSR response chunk bytes', () => {
	let server;
	beforeAll(async () => { server = await startRealRuntime({ variant: 'ssrbody' }); }, 400000);
	afterAll(async () => { await server?.stop(); });
	const bytes = [17, 34, 51, 68, 85, 102, 119, 136];
	for (const lane of ['anonymous', 'credentialed', 'post']) {
		const options = lane === 'post' ? { method: 'POST' } : lane === 'credentialed' ? { headers: { cookie: 'session=test' } } : {};
		it.each([
			['bytes', bytes], ['buffer', bytes], ['views', [34, 51, 68, 85, 102, 119, 136]],
			['string', [...Buffer.from('Grüße '.repeat(400))]]
		])(`${lane} preserves %s chunks`, async (shape, expected) => {
			const response = await read(server.httpUrl + '/body-chunks?shape=' + shape, options);
			expect(response.status).toBe(200);
			expect([...response.body]).toEqual(expected);
		});
		it.each(['number', 'object'])(`${lane} rejects a %s chunk and cancels its producer`, async shape => {
			const before = await (await fetch(server.httpUrl + '/body-chunks?shape=stats')).json();
			const response = await read(server.httpUrl + '/body-chunks?shape=' + shape, options);
			expect(response.status).toBe(500);
			const after = await (await fetch(server.httpUrl + '/body-chunks?shape=stats')).json();
			expect(after.cancelled).toBe(before.cancelled + 1);
		});
	}
	it('shares exact offset-view bytes with concurrent anonymous waiters', async () => {
		const url = server.httpUrl + '/body-chunks?shape=views&defer=1';
		const warm = await read(url);
		expect(warm.headers['cache-control']).toBe('public');
		const before = await (await fetch(server.httpUrl + '/body-chunks?shape=stats')).json();
		const responses = await Promise.all([read(url), read(url)]);
		for (const response of responses) expect([...response.body]).toEqual([34, 51, 68, 85, 102, 119, 136]);
		const after = await (await fetch(server.httpUrl + '/body-chunks?shape=stats')).json();
		expect(after.renders).toBe(before.renders + 1);
	});
	it.each(['GET', 'POST'])('compresses a single string chunk on %s like its UTF-8 byte equivalent', async method => {
		const response = await read(server.httpUrl + '/body-chunks?shape=string', { method, headers: { 'accept-encoding': 'gzip' } });
		expect(response.headers['content-encoding']).toBe('gzip');
		expect(gunzipSync(response.body).toString()).toBe('Grüße '.repeat(400));
	});
	it('retains credentialed compression protection for string chunks', async () => {
		const response = await read(server.httpUrl + '/body-chunks?shape=string', { headers: { cookie: 'session=test', 'accept-encoding': 'gzip' } });
		expect(response.headers['content-encoding']).toBeUndefined();
		expect(response.body.toString()).toBe('Grüße '.repeat(400));
	});
	const readyBody = (count, size) => Buffer.concat(Array.from({ length: count }, (_, i) => Buffer.alloc(size, 97 + i % 26)));
	const COOKIE = { headers: { cookie: 'session=test' } };
	it.each([['anonymous', {}], ['post', { method: 'POST' }], ['credentialed', COOKIE]])('sends a body of ready chunks complete to a %s request', async (lane, options) => {
		for (const [count, size] of [[2, 600], [3000, 7], [40, 4096], [10, 102400], [1024, 1024]]) {
			for (const gzip of [false, true]) {
				const headers = { .../** @type {any} */ (options).headers, ...(gzip ? { 'accept-encoding': 'gzip' } : {}) };
				const response = await read(server.httpUrl + `/body-chunks?shape=ready&count=${count}&size=${size}`, { ...options, headers });
				const name = `${count} x ${size}, gzip ${gzip}`;
				expect(response.status, name).toBe(200);
				expect(response.headers['transfer-encoding'], name).toBeUndefined();
				expect(Number(response.headers['content-length']), name).toBe(response.body.length);
				const coding = response.headers['content-encoding'];
				expect(coding, name).toBe(gzip && lane !== 'credentialed' ? 'gzip' : undefined);
				expect((coding ? gunzipSync(response.body) : response.body).equals(readyBody(count, size)), name).toBe(true);
			}
		}
	});
	it('streams a ready body over the limit and keeps its bytes in order', async () => {
		for (const [count, size] of [[1025, 1024], [30, 102400], [3, 700000], [200000, 6]]) {
			const response = await read(server.httpUrl + `/body-chunks?shape=ready&count=${count}&size=${size}`, { method: 'POST', headers: { 'accept-encoding': 'gzip' } });
			expect(response.headers['transfer-encoding'], `${count} x ${size}`).toBe('chunked');
			expect(response.headers['content-encoding']).toBeUndefined();
			expect(response.body.equals(readyBody(count, size)), `${count} x ${size}`).toBe(true);
		}
	});
	it('answers 500 for a refused chunk behind ready ones', async () => {
		const agent = new Agent({ keepAlive: true, maxSockets: 1 });
		try {
			const response = await read(server.httpUrl + '/body-chunks?shape=ready&count=5&size=10&end=bad', { method: 'POST', agent });
			expect(response.status).toBe(500);
			expect(response.body.toString()).not.toContain('aaaa');
			expect((await read(server.httpUrl + '/body-chunks?shape=bytes', { agent })).status).toBe(200);
		} finally { agent.destroy(); }
	});
	it.each(['text/event-stream', 'text/plain'])('sends ready chunks of an open %s body at once and cancels it with the client', async type => {
		const stats = async () => (await read(server.httpUrl + '/body-chunks?shape=stats')).body.toString();
		const before = JSON.parse(await stats()).cancelled;
		const req = request(server.httpUrl + '/body-chunks?shape=ready&count=20&size=10&end=open&type=' + type, { method: 'POST' });
		const response = await new Promise((resolve, reject) => { req.on('response', resolve); req.on('error', reject); req.end(); });
		let got = 0;
		for await (const chunk of response) if ((got += chunk.length) === 200) break;
		expect(got).toBe(200);
		expect(response.headers['transfer-encoding']).toBe('chunked');
		req.destroy();
		await expect.poll(async () => JSON.parse(await stats()).cancelled).toBe(before + 1);
	});
	it.each([['chunked', ''], ['declared', '&length=1048576']])('lets go of the prefix of an open %s stream once it is written', async (_, length) => {
		setFlagsFromString('--expose-gc');
		const gc = runInNewContext('gc');
		const held = async () => {
			for (let i = 0; i < 3; i++) { gc(); await new Promise(resolve => setTimeout(resolve, 20)); }
			return process.memoryUsage().arrayBuffers;
		};
		const size = 16 * 65000;
		const before = await held();
		/** @type {import('node:http').ClientRequest[]} */
		const open = [];
		try {
			for (let i = 0; i < 20; i++) {
				await new Promise((resolve, reject) => {
					let got = 0;
					const req = request(server.httpUrl + '/body-chunks?shape=ready&count=16&size=65000&end=open' + length, { method: 'POST' }, res => {
						res.on('data', chunk => { if ((got += chunk.length) === size) resolve(undefined); });
						res.on('error', () => {});
					});
					req.on('error', reject);
					req.end();
					open.push(req);
				});
			}
			expect((await held() - before) / open.length).toBeLessThan(size / 2);
		} finally { for (const req of open) req.destroy(); }
	});
	it('counts UTF-8 string bytes toward the sharing cap and streams the full body', async () => {
		let observed;
		const response = await read(server.httpUrl + '/body-chunks?shape=large', {}, () => {
			observed = fetch(server.httpUrl + '/body-chunks?shape=stats').then(response => response.json());
		});
		const firstState = await observed;
		expect(response.status).toBe(200);
		expect(firstState.finished).toBe(false);
		expect(response.body.equals(Buffer.from('ü'.repeat(8192 * 40)))).toBe(true);
		const finalState = await (await fetch(server.httpUrl + '/body-chunks?shape=stats')).json();
		expect(finalState.finished).toBe(true);
	});
});
