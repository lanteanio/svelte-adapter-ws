# Outbound requests

Use `checkUrl` when you need the reason a URL was rejected and `isSafeUrl` for a boolean result. Both check the literal URL. Use `checkUrlResolved` with a resolver to check the destination addresses too.

## Use the checked addresses

This example prepares the options for a single Node request. Keep the original URL so the request uses the expected hostname for HTTP and TLS. The lookup callback uses only the addresses from this check. A separate connection for each request prevents socket reuse across checks.

```js
import { lookup } from 'node:dns/promises';
import {
  checkUrlResolved,
  createPinnedLookup,
  validateRedirectHop
} from 'svelte-adapter-ws/safe-url';

/** @type {import('svelte-adapter-ws/safe-url').SafeUrlOptions} */
const policy = {
  resolve: (hostname) => lookup(hostname, { all: true })
};

/** @param {string} url */
export async function requestOptions(url) {
  const target = await checkUrlResolved(url, policy);
  if (!target.safe || !target.addresses || !target.hostname) {
    throw new Error('Destination rejected');
  }
  return {
    agent: false,
    lookup: createPinnedLookup(target.addresses, { hostname: target.hostname })
  };
}

/** @param {string} url @param {string} location */
export async function redirectTarget(url, location) {
  const target = await validateRedirectHop(url, location, policy);
  if (!target.safe || !target.url) throw new Error('Redirect rejected');
  return target.url;
}
```

Pass the options to `https.request(url, options)` or `http.request(url, options)` as appropriate. For a redirect, pass the previous URL and the response's Location header to `redirectTarget`, then call `requestOptions` for the resulting URL. Limit the number of redirects in your application.

The default policy rejects embedded credentials, local and platform destinations, and HTTPS redirects to HTTP. Existing applications should check their outbound URLs when upgrading. See [the declarations](../src/safe-url.d.ts) for the options and result types.
