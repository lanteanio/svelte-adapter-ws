import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

let payload, rt;
const reply = `
	async function reply(request) {
		let body;
		try { body = await request.text(); }
		catch { return new Response('swallowed', { status: 200 }); }
		return new Response(body, {
			headers: { connection: 'x-upstream', 'x-upstream': 'internal', 'x-app': 'preserved' }
		});
	}
`;

beforeAll(async () => {
	payload = buildRuntime({
		replace: {
			WS_ENABLED: 'true',
			WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', authPathRequireOrigin: false, adminAuthAcknowledged: true }),
			BODY_LIMIT_RULES: JSON.stringify(['/upload', '/__ws/auth', '/__realtime/upload'].map(path => ({ path, bytes: 4 })))
		},
		serverSource: reply + 'export class Server { async init() {} respond(request) { return reply(request); } }',
		wsHandlerSource: reply + 'export const admin = reply; export const authenticate = ({ request }) => reply(request);'
	});
	rt = await bootRuntime(payload);
});
afterAll(async () => { await rt?.close(); payload?.cleanup(); });

describe.each(['/upload', '/__ws/auth', '/__realtime/upload'])('body and response policy on %s', (path) => {
	it('accepts a request at its route budget and forwards the end-to-end header', async () => {
		const res = await fetch(rt.origin + path, { method: 'POST', body: '1234' });
		expect(res.status).toBe(200);
		expect(res.headers.get('x-app')).toBe('preserved');
		expect(res.headers.get('x-upstream')).toBeNull();
		expect(await res.text()).toBe('1234');
	});

	it('keeps the transport 413 when the app swallows a chunked overrun', async () => {
		const body = new ReadableStream({
			start(controller) {
				controller.enqueue(new TextEncoder().encode('12345'));
				controller.close();
			}
		});
		const res = await fetch(rt.origin + path, { method: 'POST', body, duplex: 'half' });
		expect(res.status).toBe(413);
		expect(await res.text()).not.toContain('swallowed');
	});

	it('rejects a request beyond its route budget', async () => {
		const res = await fetch(rt.origin + path, { method: 'POST', body: '12345' });
		expect(res.status).toBe(413);
		await res.text();
	});
});
