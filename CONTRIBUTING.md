# Running the tests

Use Node 22, 24 or 26 and npm 11.8.0. The npm 10 resolver bundled with
some Node 22 builds can fail on the repository's local self-dependency.
To update it, run `npm install -g npm@11.8.0`.

Clone the lead adapter alongside this repository with full history.
Parity tests read commits named in `test/vendored-lead.json` through Git.
They do not require a separate install in the lead checkout. If you
already have it elsewhere, set `UWS_SRC` to its absolute path.

From the root of this checkout, install both the project and the SvelteKit
fixture, then run the checks and suite.

```sh
git clone https://github.com/lanteanio/svelte-adapter-uws.git ../svelte-adapter-uws
npm install
npm install --prefix test/fixture
npm run check:source-bytes
npm run check:source-encoding
npm run check:errors
npm run check:source-reachability
npm run check:declarations
npm test
```

To check the lead checkout first, run
`npm test -- test/platform-parity.test.js test/export-parity.test.js`.
If Git cannot find a pinned revision, fetch the branch containing it into
the lead checkout. Some pins refer to development commits and require
a checkout that has those objects.

Use `npm run test:peers -- kit3` for a clean consumer build and WebSocket
round trip. Run `npm run probe` after changing Node or ws to measure transport
behavior. See [architecture](./docs/architecture.md) for the probe results
and [tested versions](./docs/compatibility.md) for other profiles.
