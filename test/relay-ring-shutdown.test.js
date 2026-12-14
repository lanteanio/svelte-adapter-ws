import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { buildRuntime } from './helpers/build-runtime.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

describe('cluster relay ring writer shutdown and immediate flush scheduling', () => {
	/** @type {ReturnType<typeof buildRuntime> | null} */
	let built = null;
	afterEach(() => {
		built?.cleanup();
		built = null;
	});

	it('closes an attached RingWriter once, blocks further relay writes without re-arming timers, and allows clean re-attachment', async () => {
		built = buildRuntime({});
		const runtimeMod = await import(pathToFileURL(path.join(built.dir, 'runtime.js')).href);
		let immediatesScheduled = 0;
		runtimeMod.setRuntimeEnv({
			timers: {
				setImmediate(cb, ...args) {
					immediatesScheduled++;
					return setImmediate(cb, ...args);
				}
			}
		});
		try {
			const relayUrl = pathToFileURL(path.join(built.dir, 'handler/relay.js')).href;
			const mod = await import(relayUrl);
			let closed = 0;
			let writes = 0;
			let notifies = 0;
			const writer = {
				write() { writes++; return true; },
				notify() { notifies++; },
				close() { closed++; }
			};
			mod.setRelayRingWriter(writer);
			expect(mod.relayBatched([{ topic: 't', env: '{"topic":"t","event":"e","data":1}' }], false)).toBe(true);
			expect(writes).toBe(1);
			expect(notifies).toBe(1);

			mod.closeRelayRingWriter();
			mod.closeRelayRingWriter();
			expect(closed).toBe(1);

			const immediatesBefore = immediatesScheduled;
			// Post-close relay calls across all lanes must short-circuit without scheduling timers or touching the closed writer.
			expect(mod.relayBatched([{ topic: 't', env: '{"topic":"t","event":"e","data":2}' }], false)).toBe(false);
			expect(mod.batchRelay('t', '{"topic":"t","event":"e","data":2}', false, 1, undefined, undefined, undefined, false)).toBe(false);
			expect(mod.batchRelay('t', '{"topic":"t","event":"e","data":2}', false, 1, undefined, undefined, undefined, true)).toBe(false);
			expect(mod.batchRelayCoalesced('t', 'e', 'k1', '{"topic":"t","event":"e","data":2}', false)).toBe(false);
			expect(mod.batchRelayCoalesced('t', 'e', 'k1', '{"topic":"t","event":"e","data":2}', true)).toBe(false);
			expect(immediatesScheduled).toBe(immediatesBefore);
			expect(writes).toBe(1);

			// Re-attaching a new writer resets the closed flag cleanly.
			let freshWrites = 0;
			const freshWriter = {
				write() { freshWrites++; return true; },
				notify() {},
				close() {}
			};
			mod.setRelayRingWriter(freshWriter);
			expect(mod.relayBatched([{ topic: 't', env: '{"topic":"t","event":"e","data":3}' }], false)).toBe(true);
			expect(freshWrites).toBe(1);
			mod.closeRelayRingWriter();
		} finally {
			runtimeMod.resetRuntimeEnv();
		}
	});

	it('schedules relay batch flushes with setImmediateTimer and wires closeWorkerRelay into performShutdown', () => {
		const relaySource = readFileSync(path.join(root, 'src/runtime/handler/relay.js'), 'utf8');
		expect(relaySource).toContain('setImmediateTimer(flushRelayBatch)');
		expect(relaySource).not.toContain('setTimer(flushRelayBatch, 0)');

		const indexSource = readFileSync(path.join(root, 'src/runtime/index.js'), 'utf8');
		const dispatchIdx = indexSource.indexOf("if (msg.type === 'shutdown')");
		expect(dispatchIdx).toBeGreaterThan(-1);
		const dispatchSnippet = indexSource.slice(dispatchIdx, dispatchIdx + 120);
		expect(dispatchSnippet).not.toContain('closeWorkerRelay()');
		const finallyIdx = indexSource.indexOf('abortInFlightRequests();');
		expect(finallyIdx).toBeGreaterThan(-1);
		const finallySnippet = indexSource.slice(finallyIdx, finallyIdx + 240);
		expect(finallySnippet).toContain('closeWorkerRelay');
		expect(finallySnippet).toContain('exitAfterFlush(0)');
	});
});
