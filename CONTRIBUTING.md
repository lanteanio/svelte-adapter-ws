# Running the tests

Use npm 11.8.0 with a current patch of Node 22, 24 or 26. The oldest Node
version tested in CI is 22.23.4. Some Node 22 builds bundle npm 10, which
can fail when resolving the adapter's local self-dependency without a
lockfile. To match CI, run `npm install -g npm@11.8.0`.

Clone the lead adapter alongside this repository with full history.
Parity tests read commits named in `test/vendored-lead.json` through Git.
They do not require a separate install in the lead checkout. If you
already have it elsewhere, set `UWS_SRC` to its absolute path.

The metrics examples use the Prometheus module from the extensions repository.
Clone it beside the lead checkout or set `UWS_EXTENSIONS_SRC` to its absolute
path. The tests need only its `package.json` and `src/` directory. No separate
install is needed for either checkout.

From the root of this checkout, install the project and SvelteKit fixture
from their committed lockfiles, just as CI does. Then run the checks and suite.

```sh
git clone https://github.com/lanteanio/svelte-adapter-uws.git ../svelte-adapter-uws
git clone https://github.com/lanteanio/svelte-adapter-uws-extensions.git ../svelte-adapter-uws-extensions
git -C ../svelte-adapter-uws-extensions checkout 96ba5b9c4ac340c5d25d433d0d3b7591683c9443
npm ci
npm ci --prefix test/fixture
npm run check
npm test
```

When changing dependencies, run `npm install` in the affected package and
commit the updated lockfile with its manifest. The fixture links the local
adapter, so refresh its lockfile when the adapter dependencies change.

The `check` script runs the source byte, encoding, diagnostic, reachability
and declaration checks used in CI. To check the lead checkout first, run
`npm test -- test/platform-parity.test.js test/export-parity.test.js`.
If Git cannot find a pinned revision, fetch the branch containing it into
the lead checkout. Some pins refer to development commits and require
a checkout that has those objects.

Use `npm run test:peers -- kit3` for a clean consumer build and WebSocket
round trip. Run `npm run probe` after changing Node or ws to measure transport
behavior. See [architecture](./docs/architecture.md) for the probe results
and [tested versions](./docs/compatibility.md) for other profiles.
