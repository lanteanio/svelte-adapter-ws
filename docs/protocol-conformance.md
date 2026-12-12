# Recipient delivery queue conformance

[Testing and simulation](./testing.md) | [Wire protocol](../PROTOCOL.md)

The in-memory transport used by `runSim` and `replaySim` has no socket
backpressure. To test what happens while a recipient waits for permission
or a drain, use `createDeliveryQueueModel` from `svelte-adapter-ws/sim`.
The [portable traces](../test-vectors/delivery-authorization-traces.json)
use `DELIVERY_CONFORMANCE_SCHEMA_VERSION` 1.

## Linearization points and revocation

1. **Inline admission (L1).** With an empty queue and an empty transport
   buffer, an application frame reaches the policy immediately. Approval
   transmits it. A pending promise holds the frame and starts a deadline.
   Denial closes with code 1013. A thrown error, invalid result or missing
   attribution closes with code 1011.
2. **Queued admission (L2).** Once a queue exists, later frames wait in
   order, including control frames. Control frames skip the policy. A
   buffered transport also queues application frames. Admission compares
   buffered bytes plus bytes already held against `maxPendingBytes`. A
   strict excess returns status 2. A first asynchronous decision can hold
   one frame on an empty socket. Each queued entry costs 128 bytes plus
   twice the text size for application messages, or one payload size for
   binary and control frames. A compact game frame with a retained JSON
   fallback also accounts for that fallback.
3. **Dequeue (L3).** The policy decides held application frames just before
   transport handover. If the buffer fills while an asynchronous decision
   is pending, the adapter discards that approval and checks the current
   policy again on drain. Revocation can therefore stop a held frame.
4. **Deadline (L4).** At the deadline the pending decision or graceful end
   times out, closes with code 1011 and releases the queue. The virtual
   clock checks the instant immediately before expiry and exact equality.
5. **Reentrancy and replacement (L5).** Operations issued by a synchronous
   decision wait for the enclosing operation and then run in issue order.
   A synchronous close stops the pending send. Late callbacks after close,
   timeout or replacement cannot revive an old queue or affect its successor.

## Run the checks

```sh
npx vitest run test/delivery-authorization-conformance.test.js test/delivery-authorization-runtime-trace.test.js
npx vitest run test/delivery-authorization.test.js test/ws-idle-backpressure-real.test.js
```

The first command compares the model with the shared gate and the built
worker. The worker suite replays the traces and explores 120 histories
starting at seed 2587. It controls buffered bytes and drain callbacks.
The second command checks the gate and real WebSocket sends, including
four frames released together after an asynchronous decision.

Use `runDeliveryConformanceTrace(trace, { sutFactory })` to test another
transport. The first mismatch includes the action and state.
`exploreDeliveryConformance({ sutFactory, count, startSeed, maxSteps })`
retains both the original and the minimized history on failure.
