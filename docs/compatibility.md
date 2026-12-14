# Tested versions

[Overview](../README.md) | [Reference](../README.md#documentation)

Linux CI runs the full runtime suite and the pinned lead parity oracle on Node
22.23.4 and the latest patches of Node 22, 24 and 26. The locked SvelteKit 3
application also runs on Windows and Linux with the latest Node 22 patch.

On each rolling Node line, CI installs the adapter in clean applications,
builds them, and checks server-rendered HTML and a WebSocket round trip in
both production and development mode, plus production asset-stream reads
(including `$app/server` `read()` on SvelteKit 2.4+). An `x` selects the
latest release in the indicated major.

| Profile | SvelteKit | Svelte | Vite | Vite plugin for Svelte | ws |
|---|---|---|---|---|---|
| kit2-floor | 2.0.0 | 4.0.0 | 5.0.3 | 3.0.0 | 8.18.0 |
| svelte4 | 2.x | 4.x | 5.x | 3.x | 8.x |
| svelte5-floor | 2.x | 5.0.0 | 6.0.0 | 5.x | 8.x |
| vite6 | 2.x | 5.x | 6.x | 5.x | 8.x |
| vite7-floor | 2.x | 5.x | 7.0.0 | 6.0.0 | 8.x |
| vite7 | 2.x | 5.x | 7.x | 6.x | 8.x |
| vite8-floor | 2.x | 5.x | 8.0.0 | 7.x | 8.x |
| kit3-floor | 3.0.0 | 5.57.1 | 8.0.12 | 7.0.0 | 8.18.0 |
| kit3 | 3.x | 5.x | 8.x | 7.x | 8.x |

Run one profile locally with `npm run test:peers -- kit2-floor`. SvelteKit
2.0.0 declares Vite 5, and the 3.x Svelte Vite plugin used by Svelte 4 also
requires Vite 5. [SvelteKit 2.0.0 peers](https://github.com/sveltejs/kit/blob/@sveltejs/kit@2.0.0/packages/kit/package.json) and
[Svelte Vite plugin 3.x peers](https://github.com/sveltejs/vite-plugin-svelte/blob/@sveltejs/vite-plugin-svelte@3.1.2/packages/vite-plugin-svelte/package.json).

Vite 5 left the upstream support window when Vite 8 shipped on March 12,
2026. The rolling Vite 6, 7 and 8 profiles follow the security, important-fix
and current release lines. Exact floors exercise compatibility with the
earliest declared versions.
[Vite release policy](https://vite.dev/releases) and [Vite 8 release](https://vite.dev/blog/announcing-vite8).

See the [CI support table](https://github.com/lanteanio/svelte-adapter-ws/blob/main/.github/ci-support.json).

## Deprecated names

A deprecated name keeps working until the next major version. This does not cover
prereleases (`-next`): names can change between them.
