# Native TLS cipher policy

`SSL_CIPHER_POLICY=aead` is the default for in-process HTTPS and WSS. TLS
1.2 accepts ECDHE suites with AES-GCM or ChaCha20-Poly1305 for RSA and ECDSA
certificates. TLS 1.3 keeps Node's cipher selection. The same policy applies
at boot and after SNI certificate renewal, including all reuseport workers.
For TLS 1.2, both policies use the first compatible suite in the client offer
and refuse client-initiated renegotiation.
A client without an SNI match keeps the boot certificate until restart.

Clients that only offer CBC or static-RSA TLS 1.2 suites need an updated
cipher configuration or `SSL_CIPHER_POLICY=compatibility`. Compatibility
uses Node's default cipher selection and may negotiate those legacy suites.
A terminating proxy chooses its own external TLS policy.

Unset the variable for `aead`. An empty or unknown value stops startup with
[`ADAPTER-ERR-TLS-CIPHER-POLICY`](errors.md#adapter-err-tls-cipher-policy),
including when TLS is disabled. A cluster primary validates before running
its initialization hook and again after the hook updates the environment
that the workers inherit. A configured `envPrefix` also applies to this
variable.

## Message hooks at connection open

The `open` context includes a read-only `message` property. It holds the exact function that receives ordinary messages and decoded cursor moves on this connection, or `undefined` when no function is mounted. A later change to the handler affects subsequent connections. A throwing getter closes the connection before the welcome frame.

A composition layer can look up `context.message` in a registry of known functions. Register a wrapper separately from its delegate when using function identity to select a policy. The `drain` context exposes only `platform`.
