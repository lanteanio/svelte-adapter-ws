import { once } from 'node:events';
import { connect } from 'node:http2';
import { expect, it } from 'vitest';
import WebSocket from 'ws';
import { devHostPolicy } from '../src/vite-dev-host.js';
import { setOperationalEventSink } from '../src/runtime/diagnostic.js';
import { bootViteDev } from './helpers/vite-dev.js';

it('matches development DNS names case-insensitively and respects label boundaries', () => {
	const accepts = devHostPolicy({ server: { allowedHosts: ['.PROJECT.test'] } });
	expect(accepts('LOCALHOST:5173')).toBe(true);
	expect(accepts('PREVIEW.project.test')).toBe(true);
	expect(accepts('different-project.test')).toBe(false);
});

it('honours devSkipOriginCheck on the HTTP/2 auth Host gate', async () => {
	const server = await bootViteDev({
		pluginOptions: { devSkipOriginCheck: true, allowedOrigins: 'same-origin' },
		allowedHosts: ['first.team.test'],
		h2: true,
		handler: { authenticate() { return new Response('accepted'); } }
	});
	const session = connect('http://127.0.0.1:' + server.h2Port);
	try {
		const stream = session.request({
			':method': 'POST', ':path': '/__ws/auth', ':authority': 'second.team.test',
			'x-requested-with': 'XMLHttpRequest'
		});
		const headers = once(stream, 'response');
		stream.end();
		let body = '';
		for await (const chunk of stream) body += chunk;
		expect((await headers)[0][':status']).toBe(200);
		expect(body).toBe('accepted');
	} finally {
		session.destroy();
		await server.close();
	}
});

it('reports a failed dispatch and closes only its socket', async () => {
	let current;
	const server = await bootViteDev({
		pluginOptions: { allowedOrigins: '*' },
		handler: { open(ws) { current = ws; }, message(ws) { ws.send('ok'); } }
	});
	const events = [];
	const dispose = setOperationalEventSink(event => {
		if (event.event === 'ws.message-work.failed') events.push(event);
	});
	const ws = new WebSocket('ws://127.0.0.1:' + server.port + '/ws');
	let next;
	try {
		await once(ws, 'message');
		// Fail while constructing the hook context, before the application's
		// own message error boundary. Restore the seam before close cleanup.
		const get = current.getUserData;
		current.getUserData = () => {
			current.getUserData = get;
			throw new Error('context unavailable');
		};
		const closed = once(ws, 'close');
		ws.send('first');
		const [code, reason] = await closed;
		expect(code).toBe(1011);
		expect(reason.toString()).toBe('Message handling error');
		expect(events).toHaveLength(1);
		next = new WebSocket('ws://127.0.0.1:' + server.port + '/ws');
		await once(next, 'message');
		const message = once(next, 'message');
		next.send('second');
		expect((await message)[0].toString()).toBe('ok');
	} finally {
		dispose();
		ws.terminate();
		next?.terminate();
		await server.close();
	}
});
