# Platform methods

[Overview](../README.md) | [Reference](../README.md#documentation)

The [capability contracts](./platform-contract.md) say what a library can rely
on. This page shows the methods that need more than their type comment.

## Readiness of your own

`platform.ready` answers what the readiness route answers: `false` during `init`
and the boot warmup, `true` while the worker takes traffic, `false` again once
shutdown has begun.

```js fragment
// src/routes/readyz/+server.js, with readinessCheckPath: false
export function GET({ platform }) {
	return new Response(null, { status: platform.ready ? 200 : 503 });
}
```

## Send one message to connections you pick

`platform.prepareSend(topic, event, data, wire?, options?)` returns a function
that sends the message to one connection, with the bytes, checks and return codes
of `platform.send` (or of `platform.sendWire` when you pass a codec). The data is
serialized for the first connection that needs it and not again:

```js fragment
const sendAll = platform.prepareSend('board:7', 'bulk', positions);
platform.forEachSubscriber('board:7', (ws) => {
	if (platform.bufferedAmount(ws) <= maxQueued) sendAll(ws);
});
```

Use the function within the same synchronous step, leave `data` unchanged until
the last send, and prepare again for the next flush. A codec with per-connection
`state` still encodes for each connection.

## Meter what a worker sends

`platform.observeDelivery(observer)` asks once per published event, before the
event goes to the topic's subscribers on this worker. The observer can refuse it.

There is no built-in ceiling, because only the application knows which requests
share a scarce resource such as a database pool. Refuse them in `handle`:

```js fragment
// src/hooks.server.js
export async function handle({ event, resolve }) {
  if (event.platform?.pressure.inflightRequests > 200 && event.url.pathname.startsWith('/api/reports')) {
    return new Response('Busy, try again', { status: 503, headers: { 'retry-after': '5' } });
  }
  return resolve(event);
}
```

```js fragment
// src/hooks.ws.js
import { reserve } from '#lib/server/budget.js';

export function init({ platform }) {
	platform.observeDelivery(({ topic, data, recipients }) => {
		const booking = reserve(topic, Buffer.byteLength(JSON.stringify(data ?? null)) * recipients);
		if (!booking) return false; // over budget: not sent to the subscribers on this worker
		return (accepted) => (accepted ? booking.commit() : booking.release());
	});
}
```

- Return `false` to refuse the event, nothing or `true` to let it go out, or a
  function to be told the outcome. That function is called exactly once, before
  the publishing call returns: with `true` once the event has been handed to the
  transport for at least one connection, else with `false`. It may be async; a
  failure is reported and changes nothing for the event.
- For accounting, `true` is an upper bound. A plain `publish` counts as handed
  over as soon as the topic has a subscriber, even when the event is skipped for
  every one of them because they read too slowly. An event that waits for
  `authorizeDelivery` counts as well.
- It is asked about everything published to a topic, also by plugins and in a
  batch (once per event), and about events from other workers and from
  `deliverReceived`. It is not asked about messages to a single connection
  (`send`, `sendTo`, `sendCoalesced`, `request`, `requestTopic`), about what a
  client catches up on through replay or resume, or when `recipients` would be 0.
- A refused event behaves like one without a subscriber here. `publish` still
  stamps and relays it, and each worker asks its own observer. A game input is
  not stamped. A replay buffer keeps a refused event too, and a client that
  resumes later gets it.
- An observer that throws, or answers with anything else such as a promise,
  refuses the event and is [reported](./errors.md#adapter-err-delivery-observer-failed).
- One observer can be installed at a time. `observeDelivery` returns a function
  that removes it. What the observer publishes is asked about as well.

This counts application data, not bytes on the wire. The `websocket.egress`
ceilings in the [configuration](./configuration.md) count those.

## Relay the text that was published

The commit that `onCommit` of `publish` and `publishWire` receives has `json`, the
JSON text of the data as it was published. A bus puts this text into its envelope
instead of serializing the data again. No `onCommit` runs when an egress ceiling
refuses the publish. An async `onCommit` is not waited for; when it rejects, the
error is [logged](./errors.md#adapter-err-callback-rejected).

## Rank topics

`platform.pressure.topPublishRates(limit)` lists the `limit` busiest topics of the
last completed sample window as `{ topics, omittedMax }`. `topPublishers` stops at
five. `omittedMax` holds the highest `messagesPerSec`, `bytesPerSec` and
`deliveriesPerSec` among the topics left out, and zeros when none was. Each worker
lists only its own publishes. Add both up over all workers to rank topics across a
cluster: a topic a worker does not list published at most `omittedMax` there. It
returns `null` before the first sample.

## Decide in the subscribe hook itself

`platform.subscribe` and `platform.checkSubscribe` ask the `subscribe` hook. Calling
one for the topic the hook is deciding runs the hook again, thousands of times for
one request. Once 4096 of these calls wait on one connection, its further ones
answer `RATE_LIMITED` until all have answered, and the server
[says so once](./errors.md#adapter-err-subscribe-hook-loop).

## The socket of a hook

- `ws.getUserData()` returns what `upgrade` returned. The adapter keeps its own
  records on this object, so leave it writable: freezing it in `open` or `message`
  closes the connection with 1011 and names the cause in the log.
- `ws.subscribe(topic)` receives everything published on the topic. Unlike
  `platform.subscribe(ws, topic)` it runs no `subscribe` hook, counts toward no
  subscription cap, grants the client nothing and is missing from `subscriptions`
  in the `close` hook. A client that subscribes to the topic as well ends only its
  own subscription when it unsubscribes.
- `ws.unsubscribe(topic)` leaves the topic, however the connection joined it,
  together with the client's permission to publish or observe there.
  `platform.unsubscribe(ws, topic)` also cancels a subscribe that still waits for
  its hook, and runs the `unsubscribe` hook.
- Send from a timer or after an `await` with `platform.send(ws, topic, event, data)`,
  which answers `2` on a closed connection.

A reply to `platform.request()` takes at most 8191 bytes with its frame. For a
larger one the server's promise rejects with its size and the limit.
