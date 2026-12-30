# Development lifecycle

## Handler files

The Vite dev server looks for `src/hooks.ws.js`, `src/hooks.ws.ts`, then
`src/hooks.ws.mjs`, in that order. You can create, rename, delete and
recreate these files while it runs. When a different handler takes over,
existing connections close with code 1012 so clients can reconnect.
Removing the last file leaves the dev server running without hooks.

If you set `websocket.handler` on the adapter or `handler` on the Vite
plugin, Vite keeps that choice. Removing the named file closes existing
connections and refuses new upgrades and authentication requests until
you restore it.

## Platform per handler

Each replacement gets a fresh `platform`. Vite runs `shutdown` on the old
platform before calling `init` on the new one. Install method wrappers in
every `init`. Properties set by `init` stay with that instance. Custom
properties added outside `init` carry over to the next instance.

A property created by `init` stays on the retiring platform even if another
writer makes it nonconfigurable. If a `shutdown` hook needs to remove it,
`Reflect.deleteProperty(platform, key)` returns `false` when deletion is
forbidden. If the hook throws, the default development logger prints the
shutdown diagnostic and the original error separately. A custom event sink
receives the diagnostic instead. The replacement can still start.

The `close` hook can still inspect its `subscriptions` snapshot. Trying to
remove one of those topics with `platform.unsubscribe` after the socket has
closed returns `false`, increments `platform.closedWsAborts` and skips the
`unsubscribe` hook. On a live socket, a successful removal calls the hook of
the instance that accepted the socket once, even through a platform retained
across a reload.

## Module graph on Vite 5

An earlier plugin can call `Object.preventExtensions(server.moduleGraph)`.
The adapter still tracks invalidations and live saves, including with
`server.hmr: false` and `server.watch.cwd`. For a graph that cannot accept new
properties, the adapter temporarily installs accessors on Vite's module graph
prototype that select the reload hooks for that graph alone. Leave those
methods configurable. The last server using each accessor restores the method
on close. A configurable read-only method or getter on the graph itself also
keeps its original descriptor when the adapter removes its hook. If the
adapter's `configureServer` hook fails, it releases the graph hooks it
installed even when Vite never returns a server to close.

The adapter handles a circular import that fails during invalidation by
retrying the failed evaluation up to twice.

For a plain URL that Vite 5 already knows, the adapter reuses the server
graph entry. Vite still checks the module after resolving the URL, so an
edit can invalidate it while the import is waiting. Query strings, client
requests and per-instance overrides go through Vite's normal resolver.
The adapter also keeps Vite's resolver if a plugin wraps the graph in
a proxy or binds its invalidation method and prevents extensions.
A plugin can redirect an already loaded URL through a module graph
subclass or by replacing a method on the existing graph prototype,
during server setup and in a plugin's post hook. It can save the previous
resolver and call it from its replacement, including after an `await`.
The adapter restores Vite's resolver on close, even if a plugin seals the
graph.
