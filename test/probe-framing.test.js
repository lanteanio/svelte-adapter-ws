import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildRuntime, bootRuntime } from './helpers/build-runtime.js';
import { rawConversation } from './helpers/raw-http.js';

describe.each(['ready', 'draining'])('fixed probe framing while %s', lifecycle => {
 let payload, runtime;
 beforeAll(async () => {
  payload = buildRuntime({ native: true }); runtime = await bootRuntime(payload);
  if (lifecycle === 'draining') runtime.handler.beginDrain();
 });
 afterAll(async () => { await runtime?.close(); payload?.cleanup(); });
 const routes = ['/healthz', '/readyz', '/healthz?check=1', '/readyz?check=1'];
 it.each(routes.flatMap(route => [['GET', route], ['HEAD', route]]))('%s %s keeps its length and prevents caching', async (method, route) => {
  const live = route.startsWith('/healthz');
  const body = live ? 'OK' : lifecycle;
  const status = live || lifecycle === 'ready' ? 200 : 503;
  const { raw, closed, error } = await rawConversation(runtime.port, [[0,
   `${method} ${route} HTTP/1.1\r\nHost: localhost\r\n\r\n` +
   'GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
  ]]);
  expect(error).toBeUndefined();
  expect(closed).toBe(true);
  const boundary = raw.indexOf('\r\n\r\n');
  const head = raw.slice(0, boundary);
  expect(head).toMatch(new RegExp('^HTTP/1.1 ' + status + ' '));
  expect(head).toMatch(new RegExp('\\r\\ncontent-length: ' + body.length + '(?:\\r\\n|$)', 'i'));
  expect(head).not.toMatch(/\r\n(?:transfer-encoding|content-type):/i);
  expect(head.match(/^cache-control: .+$/gim)?.map(h => h.toLowerCase())).toEqual(['cache-control: no-store']);
  const payload = method === 'GET' ? body : '';
  const rest = raw.slice(boundary + 4);
  if (lifecycle === 'draining') {
   expect(head).toMatch(/\r\nconnection: close(?:\r\n|$)/i);
   expect(rest).toBe(payload);
  } else {
   expect(head).not.toMatch(/\r\nconnection: close/i);
   expect(rest).toMatch(new RegExp('^' + payload + 'HTTP/1\\.1 200 '));
   expect(rest.endsWith('\r\n\r\nOK')).toBe(true);
  }
 });
});
