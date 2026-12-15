import { once } from 'node:events';
import { createServer } from 'node:http';
import { pathToFileURL } from 'node:url';
import { afterEach, expect, it, onTestFinished, vi } from 'vitest';
import { parseDiagnostic, setOperationalEventSink } from '../src/runtime/diagnostic.js';
import { createTestServer } from '../src/testing.js';
import vite from '../src/vite.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';
import { connectRealClient } from './helpers/real-runtime.js';

afterEach(() => {
	vi.restoreAllMocks();
	vi.unstubAllEnvs();
});

async function development(load, adapter) {
	const httpServer = createServer();
	onTestFinished(() => new Promise(resolve => httpServer.close(resolve)));
	const plugin = vite({ allowedOrigins: '*', handler: '/virtual-handler' });
	const server = {
		httpServer, ssrLoadModule: load, environments: { ssr: { runner: { import: load } } },
		middlewares: { stack: [], use() {} },
		config: { root: process.cwd(), server: {}, plugins: [{ api: { options: { adapter } } }] }
	};
	await plugin.configureServer(server);
	httpServer.listen(0, '127.0.0.1');
	await once(httpServer, 'listening');
	return { wsUrl: 'ws://127.0.0.1:' + httpServer.address().port + '/ws', reload: () => plugin.handleHotUpdate({ server }) };
}

it('keeps module failure details in the configured sink without repeating them on the development console', async () => {
	const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
	const events = [];
	onTestFinished(setOperationalEventSink(record => { events.push(record); }));
	let fail = true;
	const dev = await development(async id => {
		if (id.endsWith('metrics.js')) throw Object.assign(new Error('private metrics path'), { code: 'ERR_MODULE_NOT_FOUND' });
		if (fail) throw new Error('private handler details');
		return { message() {} };
	}, { name: 'adapter-ws', websocketMetrics: 'metrics.js' });
	await vi.waitFor(() => expect(events.map(e => e.event)).toContain('vite.handler.load-failed'));
	fail = false;
	dev.reload();
	await vi.waitFor(() => expect(events.map(e => e.event)).toContain('vite.handler.recovered'));
	fail = true;
	dev.reload();
	await vi.waitFor(() => expect(events.map(e => e.event)).toContain('vite.handler.reload-failed'));
	expect(events.filter(e => e.event.endsWith('-failed')).map(e => e.attributes.error.message))
		.toEqual(['private handler details', 'private handler details']);
	expect(errors.mock.calls).toEqual([[expect.stringContaining('metrics'), 'ERR_MODULE_NOT_FOUND']]);
});

it.each(['readable', 'throwing getters'])('does not disclose module failures with %s on the development console', async shape => {
	const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
	const err = new Error('private compiler details');
	if (shape === 'throwing getters') {
		Object.defineProperty(err, 'message', { get() { throw new Error('private accessor'); } });
	}
	await development(async () => { throw err; });
	await vi.waitFor(() => expect(errors).toHaveBeenCalled());
	expect(errors.mock.calls).toEqual([[expect.stringContaining('vite.handler.load-failed')]]);
	expect(errors.mock.calls[0][0]).toContain('action:');
	expect(parseDiagnostic(errors.mock.calls[0][0]).record.attributes).toMatchObject({
		willRetry: true, host: null, port: null, errorId: 'ADAPTER-ERR-VITE-LOAD', error: null,
		problem: expect.stringContaining('Initial loading'), action: expect.stringContaining('fix the import'),
		recovery: expect.stringContaining('Vite retries'), effect: expect.stringContaining('until a handler loads.')
	});
	expect(errors.mock.calls[0][0]).not.toContain('private');
});

it.each(['import', 'init'])('keeps guidance after a failed %s even when the sink mutates and rejects', async phase => {
	const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
	let loaded = false;
	const dev = await development(async () => {
		if (loaded) {
			if (phase === 'import') throw new Error('private compiler details');
			return { message() {}, async init() { throw new Error('private init details'); } };
		}
		loaded = true;
		return { message() {} };
	});
	await vi.waitFor(() => expect(loaded).toBe(true));
	const client = await connectRealClient(dev.wsUrl);
	onTestFinished(() => client.close());
	let received;
	onTestFinished(setOperationalEventSink(async record => {
		if (record.event !== 'vite.handler.reload-failed') return;
		received = record.attributes.error.message;
		record.attributes.willRetry = false;
		record.attributes.effect = 'private mutation';
		throw new Error('private rejection');
	}));
	const closed = phase === 'init' ? once(client.ws, 'close') : null;
	dev.reload();
	await vi.waitFor(() => expect(errors.mock.calls.some(([line]) => line.includes('vite.handler.reload-failed'))).toBe(true));
	if (closed) expect((await closed)[0]).toBe(1012);
	else expect(client.ws.readyState).toBe(client.ws.OPEN);
	expect(received).toBe(phase === 'import' ? 'private compiler details' : 'private init details');
	expect(JSON.stringify(errors.mock.calls)).not.toContain('private');
	const reload = errors.mock.calls.map(([line]) => parseDiagnostic(line)?.record).find(r => r?.event === 'vite.handler.reload-failed');
	expect(reload.attributes).toMatchObject({
		willRetry: true, errorId: 'ADAPTER-ERR-VITE-RELOAD', error: null,
		effect: expect.stringMatching(/HTTP 500 until recovery\..*1012\.$/)
	});
});

async function checkTransportError(client, errors) {
	const closed = once(client.ws, 'close');
	client.ws.send(Buffer.from([0xff]), { binary: false });
	expect((await closed)[0]).toBe(1007);
	expect(errors.mock.calls).toEqual([[expect.stringContaining('connection error'), 'WS_ERR_INVALID_UTF8']]);
}

it('keeps only the transport code in the built runtime', async () => {
	const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
	const payload = buildRuntime({
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
		wsHandlerSource: 'export function message() {}'
	});
	onTestFinished(() => payload.cleanup());
	const server = await bootRuntime(payload);
	onTestFinished(() => server.close());
	const client = await connectRealClient('ws://127.0.0.1:' + server.port + '/ws');
	onTestFinished(() => client.close());
	await checkTransportError(client, errors);
});

it.each(['testing', 'development'])('preserves JSON delivery and the transport error code on %s', async mode => {
	const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
	let attached = 0;
	const wire = {
		capability: 'cursor.protocol:4', schemaVersion: 4,
		state: { onAttach() { attached++; throw new Error('private codec failure'); } },
		encode() { return null; }
	};
	const handler = { message(ws, { platform }) { platform.sendWire(ws, 'room', 'sent', 42, wire); } };
	const server = mode === 'testing' ? await createTestServer({ handler }) : await development(async () => handler);
	if (mode === 'testing') onTestFinished(() => server.close());
	const client = await connectRealClient(server.wsUrl);
	onTestFinished(() => client.close());
	client.send({ type: 'hello', caps: [wire.capability] });
	client.send({ type: 'send' });
	expect((await client.waitFor(f => f?.event === 'sent', 2000))?.parsed.data).toBe(42);
	// Development sends JSON directly. The test server attempts the negotiated codec.
	expect(attached).toBe(mode === 'testing' ? 1 : 0);
	await checkTransportError(client, errors);
});

it('keeps debug codec failures and backpressure identifiable without exposing the capability or thrown values', async () => {
	vi.stubEnv('WS_DEBUG', '1');
	const payload = buildRuntime({ replace: { WS_ENABLED: 'true' } });
	onTestFinished(() => payload.cleanup());
	const wire = await import(pathToFileURL(payload.dir + '/handler/wire-state.js').href);
	const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
	const log = vi.spyOn(console, 'log').mockImplementation(() => {});
	const ws = {}, ud = {}, capability = 'private-capability';
	const bad = Object.defineProperty(new Error('private attach'), 'code', { get() { throw new Error('private accessor'); } });
	const state = {
		onAttach() { throw bad; },
		onDetach() { throw Object.assign(new Error('private detach'), { code: 'PII_123' }); }
	};
	expect(wire.ensureWireState(ws, ud, { capability, state })).toBeNull();
	wire.poisonWireState(ws, ud, capability);
	wire.ensureWireState(ws, ud, { capability: 'second', state: { onAttach: () => ({}), onDetach: state.onDetach } });
	wire.detachWireStates(ws, ud);
	expect(wire.hasPoisonedWireCap(capability)).toBe(false);
	expect(errors.mock.calls.flat().every(value => typeof value === 'string')).toBe(true);
	const ref = expect.stringMatching(/^capability:[A-Za-z0-9_-]{16}$/);
	expect(errors.mock.calls).toEqual([
		[expect.stringContaining('onAttach'), ref, 'UNKNOWN'],
		[expect.stringContaining('onDetach'), ref, 'UNKNOWN'],
		[expect.stringContaining('onDetach'), ref, 'UNKNOWN']
	]);
	expect(log.mock.calls).toEqual([[expect.stringContaining('degraded to JSON'), errors.mock.calls[0][1]]]);
});
