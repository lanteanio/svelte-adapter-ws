# Upgrading svelte-adapter-ws

## From 0.0.1 to the next release

### Configure one TLS certificate and key

Before restarting the server, replace comma-separated `SSL_CERT` and
`SSL_KEY` lists. Each variable now names **one file**. A value such as
`a.pem,b.pem` makes the server try to open a file literally named
`a.pem,b.pem`. If you serve several names, use a certificate whose subject
alternative names cover all of them, or terminate TLS at a reverse proxy.

For example, with a single certificate for two names, use these environment
variables and remove any semicolon-separated groups from `SSL_SNI_HOSTS`.

```sh
SSL_CERT=/etc/tls/fullchain.pem
SSL_KEY=/etc/tls/privkey.pem
SSL_SNI_HOSTS=example.com,www.example.com
```

Omit `SSL_SNI_HOSTS` to derive renewal names from the certificate. If you set
it, list names separated by commas. Only the certificate directory triggers
reloads. When the key lives elsewhere, install the matching key before
replacing the certificate. Restart to replace the default certificate used
by clients without matching SNI.

TLS 1.2 now requires ECDHE and AEAD by default. Check client compatibility
and the [TLS policy](./docs/native-security.md) before deployment.

### Check the production origin

Set `ORIGIN` to your public origin, including the scheme and any non-default
port, when terminating TLS at a proxy. Restrict trusted proxy addresses
before using forwarded headers. Test startup, a page load and a WebSocket
connection with your production hostname. See the [quick start](./README.md#quick-start)
and [release history](./CHANGELOG.md) for other changes.
