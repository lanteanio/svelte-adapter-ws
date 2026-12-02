import assert from 'node:assert/strict';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { createServer as createNetServer } from 'node:net';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { WebSocket } from 'ws';

async function freePort() {
	const server = createNetServer();
	server.listen(0, '127.0.0.1');
	await once(server, 'listening');
	const address = server.address();
	await new Promise((resolveClose, rejectClose) =>
		server.close((error) => error ? rejectClose(error) : resolveClose())
	);
	return address.port;
}

function waitForFrame(ws, predicate, label) {
	return new Promise((resolveFrame, rejectFrame) => {
		const timer = setTimeout(() => {
			cleanup();
			rejectFrame(new Error('timed out waiting for ' + label));
		}, 10000);
		function cleanup() {
			clearTimeout(timer);
			ws.off('message', onMessage);
			ws.off('error', onError);
			ws.off('close', onClose);
		}
		function onMessage(data) {
			let frame;
			try {
				frame = JSON.parse(data.toString());
			} catch {
				return;
			}
			if (!predicate(frame)) return;
			cleanup();
			resolveFrame(frame);
		}
		function onError(error) {
			cleanup();
			rejectFrame(error);
		}
		function onClose(code) {
			cleanup();
			rejectFrame(new Error('socket closed with code ' + code + ' while waiting for ' + label));
		}
		ws.on('message', onMessage);
		ws.on('error', onError);
		ws.on('close', onClose);
	});
}

// Keep the caller's fetch; Kit's dev runtime instruments global fetch for SSR.
const fetchHTTP = globalThis.fetch;
const dev = process.argv.includes('--dev');

function childExited(child) {
	return child != null && (child.exitCode !== null || child.signalCode !== null);
}

async function waitForHttp(url, child, diagnostics) {
	const deadline = Date.now() + 20000;
	while (Date.now() < deadline) {
		if (childExited(child)) {
			throw new Error('fixture server exited before HTTP was ready\n' + diagnostics());
		}
		try {
			const response = await fetchHTTP(url, { signal: AbortSignal.timeout(1000) });
			if (response.ok) return response;
		} catch {
			// Startup is expected to refuse connections briefly.
		}
		await new Promise((resolveWait) => setTimeout(resolveWait, 100));
	}
	throw new Error('timed out waiting for fixture HTTP\n' + diagnostics());
}

const port = await freePort();
const origin = 'http://127.0.0.1:' + port;
let output = '';
let server;
let child;
let socket;
let checkedAssetRead = false;

try {
	if (dev) {
		const { createServer } = await import('vite');
		server = await createServer({ server: { host: '127.0.0.1', port, strictPort: true } });
		await server.listen();
	} else {
		const { createReadableStream } = await import(pathToFileURL(resolve('build/server/kit-node.js')).href);
		const stream = createReadableStream(resolve('src/read-probe.txt'));
		assert.ok(stream instanceof ReadableStream, 'generated createReadableStream did not return a Web ReadableStream');
		const streamed = (await new Response(stream).text()).replace(/\r\n/g, '\n');
		assert.equal(streamed, 'kit2-read-probe-ok\n', 'generated createReadableStream did not return expected bytes');
		checkedAssetRead = true;

		child = spawn(process.execPath, ['build/index.js'], {
			env: {
				...process.env,
				HOST: '127.0.0.1',
				PORT: String(port),
				ORIGIN: origin
			},
			stdio: ['ignore', 'pipe', 'pipe'],
			windowsHide: true
		});
		child.stdout.on('data', (chunk) => { output += chunk; });
		child.stderr.on('data', (chunk) => { output += chunk; });
	}

	const response = await waitForHttp(origin + '/', child, () => output);
	const html = await response.text();
	if (!html.includes('Svelte 4 fixture') || !html.includes('id="store">none')) {
		throw new Error('SSR did not render the Svelte 4 data/store contract');
	}

	if (existsSync(resolve('src/routes/read-asset/+server.js'))) {
		const assetRes = await fetchHTTP(origin + '/read-asset', { signal: AbortSignal.timeout(5000) });
		assert.equal(assetRes.status, 200, 'read(asset) route status: ' + assetRes.status);
		const assetText = (await assetRes.text()).replace(/\r\n/g, '\n');
		assert.equal(assetText, 'kit2-read-probe-ok\n', 'read(asset) route did not return expected asset bytes');
		checkedAssetRead = true;
	}

	socket = new WebSocket('ws://127.0.0.1:' + port + '/ws', {
		headers: { Origin: origin }
	});
	await once(socket, 'open', { signal: AbortSignal.timeout(10000) });
	const subscribed = waitForFrame(
		socket,
		(frame) => frame?.type === 'subscribed' && frame.topic === 'svelte4-floor',
		'Svelte 4 subscribe acknowledgement'
	);
	socket.send(JSON.stringify({ type: 'hello', caps: ['batch'] }));
	socket.send(JSON.stringify({ type: 'subscribe', topic: 'svelte4-floor', ref: 'floor' }));
	await subscribed;

	const delivered = waitForFrame(
		socket,
		(frame) => frame?.topic === 'svelte4-floor' && frame.event === 'roundtrip' &&
			frame.data?.profile === 'svelte4',
		'Svelte 4 WebSocket roundtrip'
	);
	socket.send(JSON.stringify({ type: 'fixture-publish', payload: { profile: 'svelte4' } }));
	await delivered;
	const checks = checkedAssetRead ? 'SSR/store + asset read + WebSocket roundtrip' : 'SSR/store + WebSocket roundtrip';
	console.log('kit2 ' + (dev ? 'dev' : 'production') + ' smoke OK: ' + checks);
} finally {
	if (socket) {
		socket.on('error', () => {});
		socket.terminate();
	}
	await server?.close();
	if (child && !childExited(child)) {
		const exited = once(child, 'exit');
		child.kill('SIGTERM');
		const timer = setTimeout(() => child.kill('SIGKILL'), 5000);
		timer.unref();
		try { await exited; } finally { clearTimeout(timer); }
	}
}
