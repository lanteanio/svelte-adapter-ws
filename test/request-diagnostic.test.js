import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { emitOperationalEvent, parseDiagnostic, setOperationalEventSink } from '../src/runtime/diagnostic.js';
import { emitOperationalDiagnostic } from '../src/runtime/utils/operational-diagnostic.js';
import { bootRuntime, buildRuntime } from './helpers/build-runtime.js';

const fail = `throw Object.assign(new Error('private-detail'), { name: 'private-name', code: 'private-code' });`;
let payload, runtime;

beforeAll(async () => {
	payload = buildRuntime({
		native: true,
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', upgradeRateLimit: 0 }), WARMUP_PATHS: '[]' },
		serverSource: `export class Server { async init() {} async respond() { ${fail} } }`,
		wsHandlerSource: `export function message() {} export async function admin() { ${fail} }`
	});
	runtime = await bootRuntime(payload);
});

afterAll(async () => {
	await runtime?.close();
	payload?.cleanup();
});

async function capture(sink, run, method = 'error') {
	const lines = [];
	const write = console[method];
	const dispose = setOperationalEventSink(sink);
	console[method] = (...args) => lines.push(args.join(' '));
	try {
		await run();
	} finally {
		console[method] = write;
		dispose();
	}
	expect(lines.join('\n')).not.toContain('private-');
	return lines.map(line => parseDiagnostic(line)?.record);
}

it('reports malformed records without disclosing their fields or getter failures', () => {
	const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
	try {
		const bad = { event: 'private-customer', get level() { throw new Error('private-detail'); } };
		expect(emitOperationalEvent(bad)).toBeNull();
		expect(emitOperationalDiagnostic(bad)).toBeNull();
		const expected = [expect.stringContaining('ADAPTER-ERR-DIAGNOSTIC-RECORD-SHAPE')];
		expect(errors.mock.calls).toEqual([expected, expected]);
		expect(errors.mock.calls.flat().join(' ')).not.toContain('private-');
	} finally { errors.mockRestore(); }
});

it('keeps the failed SSR warmup path on the warning', async () => {
	const records = await capture(null, () => runtime.handler.warmSSR(['/render'], {}), 'warn');
	expect(records).toMatchObject([{
		event: 'runtime.warmup.render-failed', severity: 'warn', dataClass: 'application',
		attributes: { errorId: 'ADAPTER-ERR-WARMUP-RENDER', path: '/render' }
	}]);
});

it.each(['default', 'configured', 'throw', 'reject'])('reports SSR and admin failures to the %s sink', async mode => {
	const received = [];
	const sink = mode === 'default' ? null : record => {
		received.push(structuredClone(record));
		if (mode === 'configured') return;
		record.attributes.requestId = 'private-mutation';
		record.attributes.toJSON = () => ({ errorId: 'private-sink' });
		if (mode === 'throw') throw new Error('private-throw');
		return Promise.reject(new Error('private-rejection'));
	};
	const records = await capture(sink, async () => {
		const ssr = await fetch(runtime.origin + '/ssr', { headers: { 'x-request-id': 'render-1' } });
		expect(ssr.status).toBe(500);
		expect(ssr.headers.get('x-request-id')).toBe('render-1');
		expect(await ssr.text()).toBe('Internal Server Error');
		const admin = await fetch(runtime.origin + '/__realtime/boom');
		expect(admin.status).toBe(500);
		expect(await admin.json()).toEqual({ error: 'internal error' });
	});
	if (mode !== 'default') {
		expect(received.map(r => r.event)).toEqual(['runtime.ssr.failed', 'admin.handler-failed']);
		expect(received[0].attributes.requestId).toBe('render-1');
		for (const record of received) {
			expect(record.dataClass).toBe('application');
			expect(record.attributes.error).toEqual({ name: 'private-name', code: 'private-code', message: 'private-detail' });
		}
	}
	if (mode === 'configured') {
		expect(records).toEqual([]);
		return;
	}
	const notices = records.filter(r => r.event === 'operational.sink.failed');
	expect(notices.map(r => r.attributes.originalEvent)).toEqual(mode === 'default' ? [] : ['runtime.ssr.failed', 'admin.handler-failed']);
	const failures = records.filter(r => r.event !== 'operational.sink.failed');
	expect(failures.map(r => [r.component, r.event, r.dataClass, r.attributes])).toEqual([
		['runtime.ssr', 'runtime.ssr.failed', 'pseudonymous', { errorId: 'ADAPTER-ERR-SSR', requestId: 'render-1' }],
		['runtime.admin', 'admin.handler-failed', 'operational', { errorId: 'ADAPTER-ERR-ADMIN-HANDLER' }]
	]);
});

it.each([
	['runtime.cluster', 'cluster.worker-error', 'ADAPTER-ERR-CLUSTER-WORKER-ERROR'],
	['runtime.authenticate', 'runtime.authenticate.failed', 'ADAPTER-ERR-AUTHENTICATE'],
	['runtime.websocket-upgrade', 'runtime.websocket-upgrade.failed', 'ADAPTER-ERR-UPGRADE-HOOK'],
	['runtime.websocket-open', 'runtime.websocket-open.failed', 'ADAPTER-ERR-CONNECTION-SETUP']
])('keeps %s error details out of the console', async (component, event, errorId) => {
	const correlation = component === 'runtime.cluster' ? {} : { requestId: 'connection-1' };
	const records = await capture(null, () => {
		emitOperationalEvent({
			source: 'svelte-adapter-ws', component, event, severity: 'error', dataClass: 'application',
			message: 'A runtime operation failed.', attributes: { ...correlation, error: { message: 'private-error' } }
		});
	});
	const dataClass = component === 'runtime.cluster' ? 'operational' : 'pseudonymous';
	expect(records).toMatchObject([{ component, event, dataClass, attributes: { errorId, ...correlation } }]);
});
