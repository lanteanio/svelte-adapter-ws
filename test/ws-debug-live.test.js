import { expect, it, vi } from 'vitest';
import WebSocket from 'ws';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import path from 'node:path';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';

const handler = `
export function subscribe() { return true; }
export function resume(ws, { sessionId, platform }) {
 platform.send(ws, 'probe', 'resume-seen', sessionId);
}
export function message(ws, { data, platform }) {
 const message = JSON.parse(typeof data === 'string' ? data : new TextDecoder().decode(data));
 if (message.type === 'actions') {
  platform.publish('debug-topic', 'ordinary', { value: 1 });
  platform.publishWire('debug-topic', 'binary', {}, { capability: 'debug:wire', schemaVersion: 1, encode() { return new Uint8Array([1,2,3]); } });
  for (const declined of [null, undefined]) platform.publishWire('debug-topic', 'declined', {}, { capability: 'debug:wire', schemaVersion: 1, encode() { return declined; } }, { excludeWs: ws });
  platform.publishBatched([{ topic: 'debug-topic', event: 'a', data: 1 }, { topic: 'debug-topic', event: 'b', data: 2 }]);
 }
 platform.send(ws, 'probe', 'done', {});
}
`;

function frames(ws) {
 const queue = [];
 const pending = [];
 ws.on('message', (data, binary) => {
  if (binary) return;
  const frame = JSON.parse(data.toString());
  const index = pending.findIndex(waiter => waiter.match(frame));
  if (index >= 0) { const waiter = pending.splice(index, 1)[0]; clearTimeout(waiter.timer); waiter.resolve(frame); }
  else queue.push(frame);
 });
 return match => {
  const index = queue.findIndex(match);
  if (index >= 0) return Promise.resolve(queue.splice(index, 1)[0]);
  return new Promise((resolve, reject) => {
   const waiter = { match, resolve, timer: setTimeout(() => reject(new Error('frame not received')), 3000) };
   pending.push(waiter);
  });
 };
}

for (const enabled of [false, true]) it(`carries all lifecycle and publish debug sites with WS_DEBUG=${Number(enabled)}`, async () => {
 const previous = process.env.WS_DEBUG;
 process.env.WS_DEBUG = enabled ? '1' : '0';
 const log = vi.spyOn(console, 'log').mockImplementation(() => {});
 const payload = buildRuntime({ replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*', idleTimeout: 120, compression: false }) }, wsHandlerSource: handler });
 let runtime, ws;
 try {
  runtime = await bootRuntime(payload);
  ws = new WebSocket(`ws://127.0.0.1:${runtime.port}/ws`);
  const receive = frames(ws);
  await once(ws, 'open');
  const welcome = await receive(frame => frame.type === 'welcome');
  ws.send(JSON.stringify({ type: 'hello', caps: ['debug:wire', 'batch', 'wire.ingress:1'] }));
  ws.send(JSON.stringify({ type: 'subscribe', topic: 'debug-topic', ref: 1 }));
  await receive(frame => frame.type === 'subscribed');
  expect(welcome.sessionId).toBeTruthy();
  const supplied = 'private-resume-id';
  for (const sessionId of [welcome.sessionId, supplied]) {
   ws.send(JSON.stringify({ type: 'resume', sessionId, lastSeenSeqs: { 'debug-topic': 1 } }));
   expect((await receive(frame => frame.event === 'resume-seen')).data).toBe(sessionId);
   await receive(frame => frame.type === 'resumed');
  }
  ws.send(JSON.stringify({ type: 'ingress-bind', id: 1, kind: 'unknown-debug', target: 'debug-topic' }));
  ws.send(JSON.stringify({ type: 'actions' }));
  await receive(frame => frame.event === 'done');
  const closed = once(ws, 'close'); ws.close(1000); await closed;
  await vi.waitFor(() => expect(log.mock.calls.some(call => call[0] === '[svelte-adapter-ws/runtime.websocket] close code=%d connections=%d')).toBe(enabled));
  const calls = log.mock.calls.filter(call => typeof call[0] === 'string' && call[0].startsWith('[svelte-adapter-ws/runtime.websocket]'));
  const allLogs = JSON.stringify(log.mock.calls);
  for (const raw of [welcome.sessionId, supplied, 'debug:wire', 'unknown-debug', 'debug-topic']) {
   expect(allLogs).not.toContain(raw);
  }
  if (!enabled) { expect(calls).toEqual([]); return; }
  const named = prefix => calls.find(call => call[0].startsWith(prefix));
  const opened = named('[svelte-adapter-ws/runtime.websocket] open');
  expect(opened).toEqual(['[svelte-adapter-ws/runtime.websocket] open connections=%d sessionRef=%s', 1, expect.stringMatching(/^session:/)]);
  expect(named('[svelte-adapter-ws/runtime.websocket] hello')).toEqual(['[svelte-adapter-ws/runtime.websocket] hello capabilities=%d', 3]);
  const resumed = calls.filter(call => call[0].startsWith('[svelte-adapter-ws/runtime.websocket] resume'));
  expect(resumed.map(call => call[1])).toEqual([opened[2], expect.stringMatching(/^session:/)]);
  expect(resumed[1][1]).not.toBe(opened[2]);
  expect(named('[svelte-adapter-ws/runtime.websocket] ingress-bind')).toEqual(['[svelte-adapter-ws/runtime.websocket] ingress-bind for unregistered kindRef=%s (kept on JSON fallback)', expect.stringMatching(/^kind:/)]);
  expect(named('[svelte-adapter-ws/runtime.websocket] close')).toEqual(['[svelte-adapter-ws/runtime.websocket] close code=%d connections=%d', 1000, 0]);
  const publish = named('[svelte-adapter-ws/runtime.websocket] publish ');
  expect(publish).toEqual(['[svelte-adapter-ws/runtime.websocket] publish topicRef=%s eventRef=%s bytes=%d delivered=%s', expect.stringMatching(/^topic:/), expect.stringMatching(/^event:/), expect.any(Number), true]);
  expect(publish[3]).toBeGreaterThan(0);
  expect(named('[svelte-adapter-ws/runtime.websocket] publishWire')).toEqual(['[svelte-adapter-ws/runtime.websocket] publishWire topicRef=%s eventRef=%s payloadBytes=%d', publish[1], expect.stringMatching(/^event:/), 3]);
  expect(named('[svelte-adapter-ws/runtime.websocket] publishBatched')).toEqual(['[svelte-adapter-ws/runtime.websocket] publishBatched events=%d single-topic=%s fanoutTopicRef=%s delivered=%s', 2, true, publish[1], true]);
  const subscribed = log.mock.calls.find(([line]) => String(line).includes('runtime.subscription.accepted'))[0];
  expect(JSON.parse(subscribed.slice(subscribed.indexOf('{'))).attributes.topicRef).toBe(publish[1]);
 } finally {
  ws?.terminate(); await runtime?.close(); payload.cleanup(); log.mockRestore();
  if (previous === undefined) delete process.env.WS_DEBUG; else process.env.WS_DEBUG = previous;
 }
}, 60000);

it('reports a throwing commit hook before any publish debug line', async () => {
 const previous = process.env.WS_DEBUG;
 process.env.WS_DEBUG = '1';
 const log = vi.spyOn(console, 'log').mockImplementation(() => {});
 const payload = buildRuntime({
  replace: { WS_ENABLED: 'true', WS_OPTIONS: JSON.stringify({ allowedOrigins: '*' }) },
  files: { 'debug-state.js': 'export const state = { threw: false };' },
  wsHandlerSource: `
   import { state } from '../debug-state.js';
   export function init({ platform }) {
    try {
     platform.publish('debug-topic', 'commit-throw', null, { onCommit() { throw new Error('commit failed'); } });
    } catch {
     state.threw = true;
    }
   }
  `
 });
 let runtime;
 try {
  runtime = await bootRuntime(payload);
  const { state } = await import(pathToFileURL(path.join(payload.dir, 'debug-state.js')).href);
  expect(state.threw).toBe(true);
  expect(log.mock.calls.filter(call => typeof call[0] === 'string' && call[0].startsWith('[svelte-adapter-ws/runtime.websocket] publish topicRef='))).toEqual([]);
 } finally {
  await runtime?.close(); payload.cleanup(); log.mockRestore();
  if (previous === undefined) delete process.env.WS_DEBUG; else process.env.WS_DEBUG = previous;
 }
}, 60000);

it('disables the debug gate when the build has no WebSocket runtime', async () => {
 const previous = process.env.WS_DEBUG; process.env.WS_DEBUG = '1';
 const payload = buildRuntime({ replace: { WS_ENABLED: 'false' } });
 let runtime;
 try {
  runtime = await bootRuntime(payload);
  const config = await import(pathToFileURL(path.join(payload.dir, 'handler/config.js')).href);
  expect(config.wsDebug).toBe(false);
 } finally {
  await runtime?.close(); payload.cleanup();
  if (previous === undefined) delete process.env.WS_DEBUG; else process.env.WS_DEBUG = previous;
 }
}, 60000);
