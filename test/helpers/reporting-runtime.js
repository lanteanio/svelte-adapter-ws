// Load the emitted worker or primary on every platform. Replace only the
// process boundary, IPC, socket listener and clock. The real report handlers,
// registry, detector and posture collector run against those handles.
import { EventEmitter } from 'node:events';
import { pathToFileURL } from 'node:url';
import { vi } from 'vitest';
import { buildRuntime } from './build-runtime.js';

class Port extends EventEmitter {
	messages = [];
	postMessage(message) { this.messages.push(message); }
	send(message) { this.emit('message', message); }
	reports(type) { return this.messages.filter(message => message.type === type); }
}

export async function reportingRuntime({ primary = false, total = 3, options = {}, env = {}, configure } = {}) {
	const fixture = buildRuntime({ replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: ['https://example.test'], ...options }) } });
	const load = name => import(pathToFileURL(fixture.dir + '/' + name + '.js').href);
	const workers = [];
	const parent = primary || total === 0 ? null : new Port();
	class Worker extends Port {
		constructor() {
			super();
			this.threadId = workers.push(this);
		}
	}
	const host = Object.assign(new EventEmitter(), {
		platform: 'linux', versions: process.versions, pid: process.pid,
		env: { CLUSTER_WORKERS: String(total), CLUSTER_RELAY_RING_KB: '0', ...env },
		exit(code) { throw new Error('Unexpected primary exit ' + code); }
	});
	const timers = new Set();
	function schedule(repeat, callback, delay, ...args) {
		const timer = {
			repeat, delay, referenced: true,
			unref() { this.referenced = false; },
			fire() {
				if (!timers.has(timer)) throw new Error('Inactive timer');
				if (!repeat) timers.delete(timer);
				callback(...args);
			}
		};
		timers.add(timer);
		return timer;
	}
	const cancel = timer => timers.delete(timer);
	const clock = { now: 1 };
	const sockets = [];
	const events = [];
	const cleanup = () => {
		vi.doUnmock('node:worker_threads');
		vi.doUnmock('node:process');
		vi.restoreAllMocks();
		fixture.cleanup();
	};
	try {
		vi.doMock('node:worker_threads', async original => ({
			...await original(), Worker, isMainThread: !parent, parentPort: parent,
			threadId: parent ? 7 : 0,
			workerData: parent ? { totalWorkers: total, divergenceDiagnosticKey: Buffer.alloc(32, 1) } : null
		}));
		if (primary) vi.doMock('node:process', () => ({ default: host }));
		const runtime = await load('runtime');
		runtime.setRuntimeEnv({
			clock: { monotonic: () => clock.now },
			rng: { float: () => 0.25 },
			timers: {
				set: schedule.bind(null, false), setInterval: schedule.bind(null, true),
				clear: cancel, clearInterval: cancel
			}
		});
		vi.spyOn(await load('utils/posture-export'), 'startPostureExport').mockImplementation((path, line) => {
			const socket = { path, line, broadcast: vi.fn(), close: vi.fn() };
			sockets.push(socket);
			return socket;
		});
		vi.spyOn(await load('diagnostic'), 'emitOperationalEvent').mockImplementation(event => events.push(event));
		if (configure) await configure(load);
		if (primary) await load('index');
		else await load('handler/realtime');
		return { host, workers, parent, timers, clock, sockets, events, load, cleanup };
	} catch (error) {
		cleanup();
		throw error;
	}
}
