import { on } from 'node:events';
import path from 'node:path';
import { text } from 'node:stream/consumers';
import { Worker } from 'node:worker_threads';
import { expect, it } from 'vitest';
import { parseDiagnostic } from '../src/runtime/diagnostic.js';
import { buildRuntime } from './helpers/build-runtime.js';

it('reports a confirmed relay gap without revealing the topic and keeps the worker running', async () => {
	const built = buildRuntime({
		native: true,
		replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ stateHashIntervalMs: 50 }) }
	});
	const worker = new Worker(path.join(built.dir, 'index.js'), {
		workerData: { role: 'compute' }, env: { ORIGIN: 'https://example.test' },
		execArgv: [], stdout: true, stderr: true
	});
	const output = Promise.all([text(worker.stdout), text(worker.stderr)]);
	const topic = 'private:relay-room';
	const gaps = [];
	try {
		for await (const [msg] of on(worker, 'message', { signal: AbortSignal.timeout(10000) })) {
			if (msg.type === 'relay-attached') {
				// Bind the built-in metrics before delivery. Only ordinal 4 stays missing.
				worker.postMessage({ type: 'metrics-collect', id: 1 });
				for (const ord of [1, 3, 2, 5]) {
					worker.postMessage({ type: 'publish', topic, seq: ord, origin: 7, ord, birth: 1, generation: 1,
						envelope: JSON.stringify({ topic, event: 'tick', data: ord, seq: ord }) });
				}
			} else if (msg.type === 'relay-gap') {
				gaps.push(msg);
			} else if (gaps.length && msg.type === 'state-hash') {
				worker.postMessage({ type: 'metrics-collect', id: 2 });
			} else if (msg.type === 'metrics-report' && msg.id === 2) {
				expect(gaps).toEqual([{ type: 'relay-gap', threadId: worker.threadId, count: 1 }]);
				expect(msg.samples.find(s => s.name === 'relay_gap_frames_total')?.value).toBe(1);
				break;
			}
		}
	} finally {
		await worker.terminate();
		built.cleanup();
	}
	const logs = (await output).join('\n');
	expect(logs).not.toContain(topic);
	const records = logs.split(/\r?\n/).map(line => parseDiagnostic(line)?.record);
	expect(records.filter(r => r?.event === 'runtime.relay-gap.detected')).toMatchObject([{
		dataClass: 'pseudonymous',
		attributes: { count: 1, originWorker: 7, fromOrdinal: 4, toOrdinal: 4, topic: { ref: expect.stringMatching(/^topic:/) } }
	}]);
}, 15000);
