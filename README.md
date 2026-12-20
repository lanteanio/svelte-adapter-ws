<p align="center">
  <a href="https://svelte-realtime.dev">
    <img src="https://svelte-realtime.dev/svelte_orange.png" alt="svelte-realtime" width="240" />
  </a>
</p>

<h1 align="center">svelte-adapter-ws</h1>

Early version. We recommend [svelte-adapter-uws](https://www.npmjs.com/package/svelte-adapter-uws) for production until svelte-adapter-ws reaches 0.6.0.

<p align="center">Serve SvelteKit pages and WebSockets on one Node.js port with ws and no required native addon.</p>

<p align="center"><a href="https://svelte-realtime.dev/docs/ecosystem/adapter/ws">Docs</a> | <a href="https://svelte-realtime.dev/tutorial">Tutorial</a> | <a href="https://svelte-realtime-demo.lantean.io/">Live demo</a></p>

## Quick start

Moving from `@sveltejs/adapter-node`? [Replace adapter-node](./MIGRATION.md#replace-adapter-node)
to serve HTTP only, then add WebSockets when you need them.

**SvelteKit 2** can use the published release. Run this in your app.

```sh
npm install svelte-adapter-ws@0.0.1
```

**SvelteKit 3** needs [a compatible build](#requirements).
The published 0.0.1 package supports SvelteKit 2 only.

### Configure Vite

On **SvelteKit 3**, edit `vite.config.js` or `vite.config.ts`. Use the same
layout on **SvelteKit 2** if you already pass options to `sveltekit(...)`.
Keep your other project options.

```js
// vite.config.js
import { sveltekit } from '@sveltejs/kit/vite';
import adapter from 'svelte-adapter-ws';
import uws from 'svelte-adapter-ws/vite';

export default {
  plugins: [
    sveltekit({
      adapter: adapter({
        websocket: { allowedOrigins: ['http://localhost:3000', 'http://localhost:5173'] }
      })
    }),
    uws()
  ]
};
```

`uws()` serves WebSockets in development and bundles the handler with
server routes so they share state. For HTTP only, use `adapter()` and
omit `uws()` and the WebSocket handler.

**SvelteKit 2 with separate files.** If your Vite config calls `sveltekit()`
without arguments, keep the adapter in `svelte.config.js`. SvelteKit 2.62
and later in the 2.x line ignore that file when you pass options in Vite.
SvelteKit 3 rejects the separate file.

```js
// svelte.config.js
import adapter from 'svelte-adapter-ws';

export default {
  kit: {
    adapter: adapter({
      websocket: { allowedOrigins: ['http://localhost:3000', 'http://localhost:5173'] }
    })
  }
};
```

```js
// vite.config.js
import { sveltekit } from '@sveltejs/kit/vite';
import uws from 'svelte-adapter-ws/vite';

export default { plugins: [sveltekit(), uws()] };
```

### Add the handler

```js
// src/hooks.ws.js
export function upgrade({ headers }) {
  return headers.origin ? {} : false;
}

export function open(ws, { platform }) {
  platform.send(ws, 'demo', 'greeting', 'Ready');
}

export function message(ws, { msg, platform }) {
  if (msg?.type === 'ping-demo') platform.send(ws, 'demo', 'reply', 'Pong');
}
```

The Vite dev server looks for `src/hooks.ws.js`, `src/hooks.ws.ts`, then
`src/hooks.ws.mjs`, in that order. You can create, rename, delete and
recreate these files while it runs. When a different handler takes over,
existing connections close with code 1012 so clients can reconnect.
Removing the last file leaves the dev server running without hooks.

Each replacement gets a fresh `platform`. Vite runs `shutdown` on the old
platform before calling `init` on the new one. Install method wrappers in
every `init`. Properties set by `init` stay with that instance. Custom
properties added outside `init` carry over to the next instance.

If you set `websocket.handler` on the adapter or `handler` on the Vite
plugin, Vite keeps that choice. Removing the named file closes existing
connections and refuses new upgrades and authentication requests until
you restore it.

### Connect the page

```svelte
<!-- src/routes/+page.svelte -->
<script>
  import { connect, on, status } from 'svelte-adapter-ws/client';

  const demo = on('demo');
  function ping() {
    connect().send({ type: 'ping-demo' });
  }
</script>

<p>Connection: {$status}</p>
<button onclick={ping} disabled={$status !== 'open'}>Ping</button>
{#if $demo}
  <p>{$demo.data}</p>
{/if}
```

On Svelte 4 use `on:click={ping}` instead. Run `npm run dev` and open
http://localhost:5173. When you see **Ready**, click **Ping** to see
**Pong**. If your dev server uses another port, update `allowedOrigins`.

### Build and run

```sh
npm run build
ORIGIN=http://localhost:3000 node build/index.js
```

In PowerShell set `$env:ORIGIN = 'http://localhost:3000'` first.
Repeat the check at http://localhost:3000. Use the built server for
WebSockets because Vite preview does not run it.

Before deploying, set `ORIGIN` to your public URL behind a proxy and
replace the demo origins. Verify credentials in `upgrade` and
[authorize subscriptions](./docs/plugins.md#authorization-model) for private data.

## Documentation

- [Configuration](./docs/configuration.md) covers adapter options, environment variables and the admin route.
- [Client stores](./docs/client.md) subscribe to live data and track connection state.
- [Plugins](./docs/plugins.md) add presence, replay, CRDT documents and Smooth prediction.
- [Deployment](./docs/deployment.md) covers proxies, TLS and clustering.
- [Metrics](./docs/metrics.md) and [diagnostics](./docs/errors.md) help you operate the server.
- [Testing](./docs/testing.md) runs handlers and simulates delivery.
- [Public entry points](./docs/entry-points.md) link to types and shared guides.
- [Architecture](./docs/architecture.md) explains the server and [wire protocol](./PROTOCOL.md).

## Requirements

Use Node 22 or later. SvelteKit 3 requires Node 22.17 or newer. Check the
[tested versions](./docs/compatibility.md) for your app. Keep the adapter in
production dependencies. The built server loads [ws](https://github.com/websockets/ws)
at runtime. The browser client works in current Chromium, Firefox and WebKit browsers.

For SvelteKit 3, check that the package's `@sveltejs/kit` peer range includes
3.x. To install this checkout, run `npm pack` at its root. In your app,
run `npm install` followed by the path to the resulting `.tgz` file.

## Upgrading

See the [migration guide](./MIGRATION.md) and [release history](./CHANGELOG.md).
Native TLS takes one certificate and key. Update browser bundles and workers
together for [Smooth and CellSnap](./docs/plugins.md#binary-state-and-spatial-cells).

## How it differs from svelte-adapter-uws

| Adapter | Transport | Best fit |
| --- | --- | --- |
| [svelte-adapter-uws](https://github.com/lanteanio/svelte-adapter-uws) | uWebSockets.js on Node | Peak throughput and connection density |
| svelte-adapter-ws | Node HTTP and ws | Portability without a required native addon |
| [svelte-adapter-bunserve](https://github.com/lanteanio/svelte-adapter-bunserve) | Bun.serve | Bun deployments |

Use HTTP/1.1 from your proxy to this server. In-process clustering requires
Linux. The [WebTransport client](./docs/client-webtransport.md) needs a separate endpoint.

To switch, change the adapter and Vite plugin imports as shown [above](#configure-vite).
Replace the prefix on [matching imports](./docs/entry-points.md) in your app and tests.
There is no `svelte-adapter-ws/internal/native`.

## Contributing and security

[Run the tests](./CONTRIBUTING.md) or [report a security issue privately](./SECURITY.md).

## Related packages

[svelte-realtime](https://github.com/lanteanio/svelte-realtime) provides reactive
subscriptions and RPC. [Extensions](https://github.com/lanteanio/svelte-adapter-uws-extensions)
connect instances and add integrations. `svti.me` hosts ecosystem help links.
This independent project is unaffiliated with the Svelte team.

## License

[MIT](./LICENSE)
