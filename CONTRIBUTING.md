# Running the tests

Use npm 11.8.0 with a current patch of Node 22, 24 or 26. The oldest Node
version tested in CI is 22.23.4. Some Node 22 builds bundle npm 10; to
match CI, run `npm install -g npm@11.8.0`.

Clone the `dev` branch of svelte-adapter-uws alongside this repository with
full history. Parity tests read commits named in `test/vendored-lead.json`
through Git. They do not require a separate install in the svelte-adapter-uws checkout.
If you already have it elsewhere, set `UWS_SRC` to its absolute path.

The metrics examples use the Prometheus module from the extensions repository.
Clone it beside the svelte-adapter-uws checkout or set `UWS_EXTENSIONS_SRC` to its absolute
path. The tests need only its `package.json` and `src/` directory. No separate
install is needed for either checkout. To match CI exactly, check out the
extensions commit listed under `extensions-oracle` in the
[CI workflow](.github/workflows/ci.yml).

From the root of this checkout, install the project and SvelteKit fixture
from their committed lockfiles, just as CI does. Then run the checks and suite.

```sh
git clone --branch dev https://github.com/lanteanio/svelte-adapter-uws.git ../svelte-adapter-uws
git clone https://github.com/lanteanio/svelte-adapter-uws-extensions.git ../svelte-adapter-uws-extensions
npm ci
npm ci --prefix test/fixture
npm run check
npm test
```

The first `npm test` builds about 80 small SvelteKit applications, up to three at
a time, and prints nothing until they are done. That takes several minutes
on a fast machine. When Node reports a memory limit, each GiB allows one build
at a time, with a minimum of one. Later runs reuse every build whose sources
are unchanged.
`npm test -- test/<file>` builds only what that file needs.

On Windows, `npm test` defaults to three test workers. With three available
logical processors it uses two workers, and with one or two it uses one.
Each worker can build and start several servers. Running too many at once
can exhaust the time allowed for setup and requests.
Use `npm test -- --maxWorkers=2` to choose a different count. This controls
the test workers only. Fixture builds run before the tests.

When changing dependencies, run `npm install` in the affected package and
commit the updated lockfile with its manifest. The fixture links the local
adapter, so refresh its lockfile when the adapter dependencies change.

The `check` script runs the source byte, encoding, diagnostic, reachability
and declaration checks used in CI. To check the svelte-adapter-uws checkout first, run
`npm test -- test/platform-parity.test.js test/export-parity.test.js`.
When a pinned commit is missing from the svelte-adapter-uws checkout, the failing test
names the file and its commit. Run `git fetch origin dev` in that checkout.

When changing server diagnostics, run
`npm test -- test/log-prefix-ownership.test.js` to check that log prefixes
identify this adapter.

Run `npm run test:proxies` after changing `docs/proxies.md` or how requests are
read. It needs Docker, puts nginx, Caddy, Apache, HAProxy and Traefik in front
of the built fixture and checks each one from the outside. Add `-- nginx` to
run only the proxies whose name starts so.

Use `npm run test:peers -- kit3` for a clean consumer build and WebSocket
round trip. Run `npm run probe` after changing Node or ws to measure transport
behavior. See [architecture](./docs/architecture.md) for the probe results
and [tested versions](./docs/compatibility.md) for other profiles.
