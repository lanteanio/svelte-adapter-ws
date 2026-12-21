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
