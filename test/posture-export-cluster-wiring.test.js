import { afterEach, expect, it } from 'vitest';
import { reportingRuntime } from './helpers/reporting-runtime.js';

let runtime;
afterEach(() => {
	runtime?.cleanup();
	runtime = undefined;
});

it('reports at boot and on every sample instead of binding a shared socket in the worker', async () => {
	runtime = await reportingRuntime({ options: { postureExport: { path: '/test' } } });
	const { parent, sockets, load } = runtime;
	expect(sockets).toHaveLength(0);
	const reports = () => parent.reports('posture');
	expect(reports()).toMatchObject([{ path: '/test', threadId: 7, line: { v: 1, posture: 'normal' } }]);
	const { counters } = await load('handler/state');
	counters.postureExportHook();
	expect(reports()).toHaveLength(2);
}, 60000);

it('owns the listener locally when the worker is alone', async () => {
	runtime = await reportingRuntime({ total: 1, options: { postureExport: '/test' } });
	const { sockets, parent, load } = runtime;
	expect(parent.reports('posture')).toEqual([]);
	expect(sockets).toHaveLength(1);
	const { counters } = await load('handler/state');
	counters.postureExportHook();
	expect(sockets[0].broadcast).toHaveBeenCalledOnce();
}, 60000);

it('binds once at the primary, updates on transitions and retires a departing worker', async () => {
	runtime = await reportingRuntime({ primary: true });
	const { workers, host, timers, sockets } = runtime;
	expect(sockets).toHaveLength(0);
	const boot = new Set(timers);
	const report = (worker, posture) => worker.send({
		type: 'posture', threadId: 99, path: '/test',
		line: { v: 1, posture, reason: 'CAPACITY', value: 1, psi: null, cpuThrottle: null }
	});
	report(workers[0], 'elevated');
	report(workers[0], 'elevated');
	expect(sockets).toHaveLength(1);
	const [socket] = sockets;
	expect(socket.path).toBe('/test');
	expect(socket.broadcast).toHaveBeenCalledOnce();
	report(workers[1], 'siege');
	expect(socket.broadcast).toHaveBeenCalledTimes(2);
	expect(socket.line()).toMatchObject({ posture: 'siege', workers: 2 });
	const heartbeat = [...timers].find(timer => !boot.has(timer) && timer.repeat && timer.delay === 1000);
	expect(heartbeat).toMatchObject({ referenced: false });
	heartbeat.fire();
	expect(socket.broadcast).toHaveBeenCalledTimes(3);
	workers[1].emit('exit', 1);
	expect(socket.line()).toMatchObject({ posture: 'elevated', workers: 1 });
	host.emit('SIGTERM');
	expect(timers.has(heartbeat)).toBe(false);
	expect(socket.close).toHaveBeenCalledOnce();
	report(workers[0], 'normal');
	expect(sockets).toHaveLength(1);
}, 60000);

it('drops a stale exporter and sample hook when export is disabled', async () => {
	runtime = await reportingRuntime({
		total: 0,
		configure: async load => {
			const { counters } = await load('handler/state');
			counters.postureExporter = { close() {} };
			counters.postureExportHook = () => {};
		}
	});
	const { counters } = await runtime.load('handler/state');
	expect(counters.postureExporter).toBeNull();
	expect(counters.postureExportHook).toBeNull();
}, 60000);
