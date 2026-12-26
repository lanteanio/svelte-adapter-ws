// Cluster worker relay spill overflow and teardown invariants.
//
// A cluster worker holds uWS's untracked libuv socket handles, so calling bare
// process.exit(1) inside RingWriter's onOverflow callback aborts the entire
// Node.js process (`uv_loop_close() while having open handles`). Routing through
// exitWorkerClean(1) closes the App first and exits on the next turn.
//
// Likewise, closing both the worker's inbound RingReader and outbound RingWriter
// during graceful shutdown and exitWorkerClean wakes any Atomics.waitAsync
// promises parked on either SharedArrayBuffer so nothing outlives the thread.

import { readFileSync } from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { Worker } from 'node:worker_threads';
import * as acorn from 'acorn';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createRelayRingBuffer, RingReader, RingWriter } from '../src/runtime/relay-ring.js';
import {
	batchRelay,
	closeRelayRingWriter,
	relayBatched,
	setRelayRingWriter
} from '../src/runtime/handler/relay.js';

const INDEX_PATH = fileURLToPath(new URL('../src/runtime/index.js', import.meta.url));
const INDEX_SOURCE = readFileSync(INDEX_PATH, 'utf8');
const RELAY_RING_URL = pathToFileURL(fileURLToPath(new URL('../src/runtime/relay-ring.js', import.meta.url))).href;
const RELAY_HANDLER_URL = pathToFileURL(fileURLToPath(new URL('../src/runtime/handler/relay.js', import.meta.url))).href;

/**
 * Walk an Acorn AST and invoke `visit(node, ancestors)` for every node.
 * @param {any} root
 * @param {(node: any, ancestors: any[]) => void} visit
 */
function walkAst(root, visit) {
	/** @param {any} node @param {any[]} ancestors */
	const step = (node, ancestors) => {
		if (!node || typeof node !== 'object' || typeof node.type !== 'string') return;
		visit(node, ancestors);
		ancestors.push(node);
		for (const key of Object.keys(node)) {
			if (key === 'start' || key === 'end' || key === 'type') continue;
			const child = node[key];
			if (Array.isArray(child)) {
				for (const item of child) step(item, ancestors);
			} else {
				step(child, ancestors);
			}
		}
		ancestors.pop();
	};
	step(root, []);
}

/** @param {any} node */
function isProcessExitCall(node) {
	return (
		node.type === 'CallExpression' &&
		node.callee.type === 'MemberExpression' &&
		!node.callee.computed &&
		node.callee.object.type === 'Identifier' &&
		node.callee.object.name === 'process' &&
		node.callee.property.type === 'Identifier' &&
		node.callee.property.name === 'exit'
	);
}

/** @param {any} node @param {string} name */
function isNamedCall(node, name) {
	return (
		node.type === 'CallExpression' &&
		node.callee.type === 'Identifier' &&
		node.callee.name === name
	);
}

describe('cluster worker relay overflow exit and ring teardown', () => {
	afterEach(() => {
		closeRelayRingWriter();
		setRelayRingWriter(null);
	});

	it('closeRelayRingWriter is safe before init, idempotent on double-close, and swallows close errors', () => {
		// Before init (ringWriter === null) -> no throw.
		setRelayRingWriter(null);
		expect(() => closeRelayRingWriter()).not.toThrow();

		// Stub without .close method -> no throw.
		setRelayRingWriter({ write: () => true, notify: () => {} });
		expect(() => closeRelayRingWriter()).not.toThrow();

		// Spy with .close method -> invoked exactly once across repeated calls.
		const spy = { write: vi.fn(() => true), notify: vi.fn(), close: vi.fn() };
		setRelayRingWriter(spy);
		closeRelayRingWriter();
		closeRelayRingWriter();
		expect(spy.close).toHaveBeenCalledTimes(1);

		// Throwing .close() is contained and never aborts teardown.
		const throwingWriter = {
			write: () => true,
			notify: () => {},
			close: vi.fn(() => { throw new Error('boom'); })
		};
		setRelayRingWriter(throwingWriter);
		expect(() => closeRelayRingWriter()).not.toThrow();
		expect(() => closeRelayRingWriter()).not.toThrow();
		expect(throwingWriter.close).toHaveBeenCalledTimes(1);
	});

	it('closeRelayRingWriter drops queued per-tick batches and stops subsequent writes without postMessage fallback', async () => {
		const spy = { write: vi.fn(() => true), notify: vi.fn(), close: vi.fn() };
		setRelayRingWriter(spy);

		// Queue an async per-tick batch, then close before the tick timer fires.
		batchRelay('room:1', '{"topic":"room:1","event":"ping","data":1}', false, 1);
		closeRelayRingWriter();
		await new Promise((resolve) => setTimeout(resolve, 15));

		expect(spy.close).toHaveBeenCalledTimes(1);
		expect(spy.write).not.toHaveBeenCalled();
		expect(spy.notify).not.toHaveBeenCalled();

		// Subsequent synchronous commit and batched relays refuse cleanly.
		expect(batchRelay('room:1', '{"topic":"room:1","event":"ping","data":2}', false, 2, undefined, undefined, undefined, true)).toBe(false);
		expect(relayBatched([{ topic: 'room:1', env: '{"topic":"room:1","event":"e","data":1}', seq: 3 }], false)).toBe(false);
		expect(spy.write).not.toHaveBeenCalled();
	});

	it('unblocks parked Atomics.waitAsync promises on both RingReader and RingWriter on teardown', async () => {
		const upSab = createRelayRingBuffer(1024);
		const downSab = createRelayRingBuffer(1024);

		const writer = new RingWriter(upSab, {
			maxPendingBytes: 8192,
			maxPendingAgeMs: 60000
		});
		const reader = new RingReader(downSab, () => {});
		reader.start();
		setRelayRingWriter(writer);

		// Fill the up ring past capacity so RingWriter arms its Atomics.waitAsync
		// flush wait and age timer.
		const payload = new Uint8Array(1500);
		expect(writer.write(payload)).toBe(true);
		expect(writer.flushArmed).toBe(true);
		expect(writer.ageTimer).not.toBeNull();
		expect(reader.waiting).toBe(true);

		// Teardown closes both halves; calling twice must stay idempotent.
		reader.close();
		reader.close();
		closeRelayRingWriter();
		closeRelayRingWriter();

		// Let microtasks / macrotasks settle so both waitAsync continuations run.
		await new Promise((resolve) => setTimeout(resolve, 20));

		expect(reader.closed).toBe(true);
		expect(reader.waiting).toBe(false);
		expect(writer.closed).toBe(true);
		expect(writer.flushArmed).toBe(false);
		expect(writer.ageTimer).toBeNull();
		expect(writer.pendingBytes).toBe(0);
	});
});
