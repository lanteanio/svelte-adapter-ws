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

The default policy rejects embedded credentials, local and platform destinations, and HTTPS redirects to HTTP. See [the declarations](../src/safe-url.d.ts) for the options and result types.

## Networks with NAT64

Pass `nat64Prefix` to `isSafeUrl`, `checkUrl`, `checkUrlResolved`,
`validateRedirectHop`, `classifyAddress` and `isAddressSafe` when your
network uses NAT64. In the example above, add it to `policy` and to the
options of `createPinnedLookup`, which checks the addresses again.
Use the exact IPv6 prefix and length configured on your translator.
Keep this setting in trusted deployment configuration.

A network-specific prefix outside `64:ff9b::/32` looks like ordinary
IPv6 to these checks. They need the prefix to find the embedded IPv4
destination. Inside that range, the default checks try all six supported
lengths and may reject public destinations. An exact prefix selects the
correct reading. Guessing a shorter or longer length can let a private
destination through.

A value that cannot be read, such as one without its length or with quotes
around it, refuses every URL and address with `invalid-nat64-prefix` until
you correct it, except in mode `off`. White space around the value is ignored,
and a blank value means that the option is not set.

For example, on a network that uses `2a01:4f8:1::/96`, the address below
embeds `10.0.0.1`.

```js
import { isSafeUrl } from 'svelte-adapter-ws/safe-url';

const network = { nat64Prefix: '2a01:4f8:1::/96' };
isSafeUrl('https://[2a01:4f8:1::a00:1]/', network); // false
```
