import { expect, it, onTestFinished, vi } from 'vitest';
import { connectWebTransport } from 'svelte-adapter-ws/client/webtransport';

it.each([true, false])('reports a dropped send on a reliable stream only with debug: %s', debug => {
	const pending = new Promise(() => {});
	vi.stubGlobal('WebTransport', class { ready = pending; closed = pending; close() {} });
	vi.stubGlobal('WebTransportError', class extends Error {});
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	const connection = connectWebTransport({ url: 'https://localhost/ws', debug });
	onTestFinished(() => {
		connection.close();
		vi.restoreAllMocks();
		vi.unstubAllGlobals();
	});
	expect(connection.send('early')).toBe(false);
	expect(warn.mock.calls).toEqual(debug ? [['[ws] send dropped (not connected):', 'early', 'https://svti.me/send-dropped']] : []);
});
