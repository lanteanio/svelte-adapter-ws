<p align="center">
  <a href="https://svelte-realtime.dev"><img src="./docs/assets/svelte-realtime.png" alt="svelte-realtime" width="220" /></a>
</p>

# svelte-adapter-ws

Serve SvelteKit pages and WebSockets on one Node.js port with ws and no required native addon.

[Install](#install) | [Quick start](#quick-start) | [Switch adapters](#how-it-differs-from-svelte-adapter-uws) | [Documentation](#documentation) | [Ecosystem](#ecosystem) | [License](#license)

[Compatibility](./docs/compatibility.md) | [Upgrade from 0.0.1](./MIGRATION.md) | [Release history](./CHANGELOG.md)

## Install

Use Node 22 or later. Keep the adapter in production dependencies because
the built server loads [ws](https://github.com/websockets/ws) at runtime.

**SvelteKit 3** requires a build of this checkout. Run `npm pack` in the
adapter directory, then install the resulting tarball from your app.

```sh
npm install /path/to/svelte-adapter-ws-0.0.2-next.0.tgz
```

**SvelteKit 2** also supports the published 0.0.1 release. For the features
described here, use the checkout above. For the registry release run

```sh
npm install svelte-adapter-ws
```

## Quick start

Build a local ping button with the bundled client and a server handler.
For HTTP only, use `adapter()` and omit the WebSocket plugin and handler.

### Configure Vite

On **SvelteKit 3**, put both plugins in `vite.config.js` or `vite.config.ts`.
Keep your other project options. Do not create a separate `svelte.config.js`.

```js
// vite.config.js
import { defineConfig } from 'vite';
import { sveltekit } from '@sveltejs/kit/vite';
import adapter from 'svelte-adapter-ws';
import uws from 'svelte-adapter-ws/vite';

export default defineConfig({
  plugins: [
    sveltekit({
      adapter: adapter({
        websocket: {
          allowedOrigins: ['http://localhost:3000', 'http://localhost:5173']
        }
      })
    }),
    uws()
  ]
});
```

The required `uws()` plugin serves WebSockets in development and bundles
`hooks.ws` with the server routes so they share module state. The import
comes from this adapter, even though the plugin shares its name with the
one in `svelte-adapter-uws`.

On **SvelteKit 2**, keep the adapter in `svelte.config.js` and register
the plugin in Vite alongside `sveltekit()`.

```js
// svelte.config.js
import adapter from 'svelte-adapter-ws';

export default {
  kit: {
    adapter: adapter({
      websocket: {
        allowedOrigins: ['http://localhost:3000', 'http://localhost:5173']
      }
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

The adapter discovers `src/hooks.ws.js`. This public demo accepts a browser
connection, sends a greeting, and replies to a ping on the same socket.

```js
// src/hooks.ws.js
export function upgrade({ headers }) {
  return headers.origin ? {} : false;
}

export function open(ws, { platform }) {
  platform.send(ws, 'demo', 'greeting', 'Ready');
}

export function message(ws, { msg, platform }) {
  if (msg?.type === 'ping-demo') {
    platform.send(ws, 'demo', 'reply', 'Pong');
  }
}
```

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

This page uses Svelte 5. On Svelte 4 use `on:click={ping}` instead.
Run `npm run dev`, open http://localhost:5173, and click **Ping** to see
**Pong**. If your dev server uses another port, update the allowlist.

### Build and run

```sh
npm run build
ORIGIN=http://localhost:3000 node build/index.js
```

In PowerShell use `$env:ORIGIN = 'http://localhost:3000'` before
`node build/index.js`. Repeat the check at http://localhost:3000.
Use the built server for WebSocket testing. Vite preview does not run it.

Set `ORIGIN` to the public URL behind a reverse proxy and replace the local
origins with your own. For native TLS, configure [one certificate and key](./MIGRATION.md).
An origin check does not authenticate users. Verify credentials in `upgrade`
and [authorize subscriptions](./docs/plugins.md#authorization-model) before
serving private data.

## How it differs from svelte-adapter-uws

Choose a transport for your deployment.

| Adapter | Transport | Best fit |
| --- | --- | --- |
| [svelte-adapter-uws](https://github.com/lanteanio/svelte-adapter-uws) | uWebSockets.js on Node | Peak throughput and connection density |
| svelte-adapter-ws | Node HTTP and ws | Portability without a required native addon |
| [svelte-adapter-bunserve](https://github.com/lanteanio/svelte-adapter-bunserve) | Bun.serve | Bun deployments |

Use HTTP/1.1 between your proxy and this server. In-process clustering
requires Linux. The optional [WebTransport client](./docs/client-webtransport.md)
requires a compatible endpoint. This adapter serves WebSockets only.

To switch from `svelte-adapter-uws`, change the adapter import in Vite
on SvelteKit 3 or in `svelte.config.js` on SvelteKit 2. Change the Vite
plugin import on both. Replace the package prefix in client, plugin,
testing and type imports too. Compare the [entry points](./docs/entry-points.md)
before removing your old dependency. Follow the [Vite example](#configure-vite)
and check the built app.

Socket `isSubscribed(topic)` and `unsubscribe(topic)` accept a string or its
UTF-8 bytes. For a typed array or DataView, only the visible range is used.

For [Smooth and CellSnap binary updates](./docs/plugins.md#binary-state-and-spatial-cells),
update browser bundles and server workers together. Older prereleases can
decode a position incorrectly even when the capability name matches.
The [plugin guide](./docs/plugins.md#binary-presence-and-document-updates)
also covers binary presence diffs and CRDT document updates.

Static and prerendered files use content-based ETags. Set
[`staticLastModified: true`](./docs/configuration.md#static-file-revalidation)
to enable date-based revalidation too.

## Documentation

- [Configuration and environment](./docs/configuration.md) and [admin route](./docs/configuration.md#admin-route)
- [Client stores](./docs/client.md) and [connection URL providers](./docs/connection-url-provider.md)
- [Plugins and authorization](./docs/plugins.md), [platform contract](./docs/platform-contract.md) and [public entry points](./docs/entry-points.md)
- [Metrics](./docs/metrics.md), [diagnostics](./docs/errors.md) and [deployment](./docs/deployment.md)
- [Testing and simulation](./docs/testing.md) and [delivery queue conformance](./docs/protocol-conformance.md)
- [Architecture](./docs/architecture.md) and [wire protocol](./PROTOCOL.md)
- [Contributing](./CONTRIBUTING.md) and [security reporting](./SECURITY.md)

## Ecosystem

[svelte-realtime](https://github.com/lanteanio/svelte-realtime) provides
reactive subscriptions and RPC. [Extensions](https://github.com/lanteanio/svelte-adapter-uws-extensions)
provide cross-instance relays, presence and other integrations.
In shared guides, use the matching `svelte-adapter-ws` import paths.

[Documentation](https://svelte-realtime.dev/docs/ecosystem) | [Tutorial](https://svelte-realtime.dev/tutorial) | [Live demo](https://svelte-realtime-demo.lantean.io/) | [GitHub](https://github.com/lanteanio)

`svti.me` is the ecosystem's runtime help domain. This independent project
is unaffiliated with the Svelte team.

## License

[MIT](./LICENSE)
