# Platform capability contracts

`svelte-adapter-ws/platform-contract` is a dependency-free entry point for
wrappers and consumers that activate against an adapter platform. Pass the
adapter's contract explicitly; a platform object's method presence does not
identify its adapter.

- `PLATFORM_MEMBERS` is the frozen inventory of all public ws `Platform`
  names, including inherited and contextual members. `PlatformMember` is its
  TypeScript name union. Symbol-keyed internals and plugin additions are outside
  that inventory.
- `PLATFORM_CONTRACT` declares the production ws requirements.
- `TEST_PLATFORM_CONTRACT` declares the capabilities of `createTestServer`.
  Its pressure snapshot has no sampler, so it declares no `onPressure` or
  `onPublishRate` subscriptions.
- `definePlatformContract({ schemaVersion: 1, adapter, members })` validates and
  freezes a positive declaration. Each named member has a `kind` and `context`.
  Accepted kinds are `function`, `object`, `string`, `number`, `boolean`, or any
  of those followed by `|null`. `object` means any non-null object, so a
  callable value such as a function-based metrics registry satisfies it;
  `function` requires a callable. Contract fields must be data fields, not
  getters.
- `assertPlatformContract(platform, contract, { context })` validates the
  declaration before inspecting the platform. It throws one `TypeError` listing
  every missing, unreadable or wrong-kind member in deterministic name order.
  Error messages contain names and expected kinds, never platform values or
  getter exception text.
- Both failures carry a stable `code`, exported as constants: a refused
  declaration or options object throws `code: 'INVALID_PLATFORM_CONTRACT'`
  before the platform is read; an incomplete platform throws
  `code: 'PLATFORM_ACTIVATION_FAILED'` with `adapter`, `context` and a frozen
  `failures` list of `{ member, problem: 'missing' | 'unreadable' |
  'wrong-kind', expected }`. Branch on `code`, not on the message.
- A member counts when the platform or an object it inherits from defines it;
  `Object.prototype` and `Function.prototype` members never satisfy a
  requirement. A forwarding Proxy that answers only `has` and `get` counts
  through its `has` trap, except for a member whose name a built-in prototype
  also carries, which must be a real own or inherited property. A declaration `definePlatformContract` returned is not
  validated again, so activation checks cost a walk over the members only.

`context: 'worker'` requires worker members. `context: 'connection'` also
requires connection members. `requestId` is connection-scoped; it is absent on
an unbound worker platform. `traceContext` is a worker member whose live getter
can return `null`, including outside an active trace. Validation reads getters
with their original receiver and never calls methods. It checks top-level
runtime kinds, not nested object shape, method signatures or behavior.
A `metrics` getter only has to be there: the first read of `platform.metrics`
turns the built-in metrics on, so the check does not read it.

## Activating and forwarding

For a ws platform - the built runtime or the Vite dev plugin, which serves
the same members - pass `PLATFORM_CONTRACT`. For `createTestServer`, pass
`TEST_PLATFORM_CONTRACT`. An alternate adapter supplies its own positive
contract; consumers use that declaration without guessing from absent methods.
A plugin or library that activates against whatever platform it is handed takes
the contract from its caller and defaults to `PLATFORM_CONTRACT`; a test that
runs it under `createTestServer` passes `TEST_PLATFORM_CONTRACT`, because the
production contract requires the sampler subscriptions the test server lacks.
A legacy caller can pass the authoritative contract explicitly even when its
platform object carries no contract association.

The whole `svelte-adapter-ws` namespace of adapter names is reserved. Only its
canonical contracts may use it, and they must carry exactly the member
declarations this copy of the package generated; a reduced or changed
declaration needs its own adapter name, so a caller cannot weaken the ws
requirements while claiming that contract. The check is per copy: when an
application loads two copies of the adapter at different versions, a contract
from one is refused by the other if their members differ. Activate a platform
against the contract exported by the copy that serves it.

```js
import { assertPlatformContract } from 'svelte-adapter-ws/platform-contract';

/**
 * @param {object} source
 * @param {import('svelte-adapter-ws/platform-contract').PlatformContract} contract
 * @param {'worker' | 'connection'} context
 */
export function forwardPlatform(source, contract, context) {
	assertPlatformContract(source, contract, { context });
	const forwarded = {};
	for (const [name, requirement] of Object.entries(contract.members)) {
		if (!requirement || (context === 'worker' && requirement.context === 'connection')) continue;
		Object.defineProperty(forwarded, name, {
			enumerable: true,
			get() {
				const value = Reflect.get(source, name, source);
				return typeof value === 'function' ? value.bind(source) : value;
			}
		});
	}
	return { platform: forwarded, contract };
}
```

Carry the explicit contract through each wrapper. Read through the source so
getters stay live and methods retain their original `this`. Do not copy getter
values into a snapshot or fill unsupported methods with no-op stubs. A wrapper
that replaces a method preserves its documented locality, return and failure
semantics. A consumer that needs an optional member can check the declaration
and report that requirement before activating that feature. Indexed members on
the shared `PlatformContract` type may be absent; declarations returned by
`definePlatformContract` retain the exact known keys.

A wrapper that relays publish-family calls to other instances calls the source
method with its own receiver and passes `onCommit` in the options across every
publish/relay lane (`publish`, `batch`, `publishBatched`, `publishWire`,
`publishWireBatch`, and `relayCoalesced`). The source keeps its validation,
egress admission, return value, and exceptions, and invokes `onCommit`
synchronously only when an entry actually committed (including when local
subscriber count is zero, and never on an egress refusal or validation error).
Calls made while an `authorizeDelivery` policy is deciding defer `onCommit`
until the deferred operation commits, preserving exact issue order across
mixed lanes. Each commit payload includes `relayed: boolean`, reporting whether
the sending worker's relay accepted the frame. Single-process delivery,
`relay: false`, a refused write or an exceeded frame or name limit reports
`false`. Relay admission does not guarantee delivery to peer workers. If
`publishWireBatch` encounters both an exception during delivery and an
exception from `onCommit`, it reports both in an `AggregateError`.

When delivering a frame received from an external bus to local subscribers,
wrappers call `platform.deliverReceived(topic, event, data, options?)` instead
of `platform.publish(..., { relay: false })`. `deliverReceived` is exempt from
local egress admission and egress charge, never re-relays, and never draws the
local sequence counter. It preserves explicit external `seq`, optional binary `wire`
codecs, resume-buffer capture, and `authorizeDelivery`. Use `jitterMs` for plain received publishes without a wire codec.

For JSON messages received together, use
`platform.deliverReceivedBatch(messages, { compress: true })`. The same
local-only rules apply. Each entry supplies `topic`, `event`, optional
`data` and optional `options` with `seq`, `epoch`, `jitterMs` and
`compress`. Entries sharing a `coalesceKey` keep only the last instance.
The adapter validates and serializes the retained entries before delivery.
Each client with the `batch` capability gets its own topics in order in one
frame, split at 1 MiB. A client without it gets single events and does not
change what the others get. A frame is compressed only if every entry in it opts
in, directly or through the optional batch default.

## Sending messages

For `seq: false` or `null`, an external bus may suppress same-process echoes
with `platform.processId` when `onCommit` reports `relayed: true`. If the relay
refuses a write, skip only the publishing worker. The two transports can
deliver events in different orders. For ordered streams, assign sequence
numbers externally, disable the worker relay with `relay: false`, and deliver
the bus messages locally on each receiving worker.

The built server, Vite dev server and `createTestServer` check the same
arguments before sending.

- Pass an array to `platform.batch(messages)`, even for one message.
  Array-like input works and warns once, and a missing argument raises a
  `TypeError`. Each entry needs a string `topic` and a string `event`. A missing entry
  or either field having the wrong type raises a `TypeError` with the
  entry index before any message is published. An empty array returns
  `[]`. Topic character checks and serialization still run per message.
- Pass a synchronous function to `platform.sendTo(filter, topic, event, data)`.
  The function receives each connection's `userData`. Return `true` for
  each recipient. A non-function raises a `TypeError`. With no open
  connections it returns `0` and warns once instead.
- For `platform.send(ws, topic, event, data)`, use the socket from the
  `open` or `message` hook. A closed socket returns `2` (DROPPED). So does
  a missing socket or an object without a send method, with one warning per
  worker.

## Message text

A runtime that receives text messages as strings has to encode each one for
`data`, which is always an `ArrayBuffer`. A library that wants the text asks first:

```ts fragment
import { messageText } from "svelte-adapter-ws/connection";

// ignoreBOM: a string of the runtime keeps a leading byte order mark too.
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
export function message(ws, ctx) {
  const text = messageText(ctx) ?? decoder.decode(ctx.data);
}
```

`text.length` is not the size in bytes: check a limit in bytes with
`Buffer.byteLength(text)`.

An adapter for such a runtime sets `Symbol.for("adapter-uws.ws.message-text")` on
the context it passes to the hook, to `{ owner: context, text }`, and encodes
`data` only when it is read. It sets `text` to `undefined` as soon as `context.data`
has been read or assigned: whoever has the bytes can change them in place, for
example to blank out a number before the library sees the message.
svelte-adapter-ws receives bytes and never sets it.

## Socket methods on every adapter

The `ws` object of a hook is typed as the whole `WebSocket<UserData>`. All three
adapters require the type argument. Use `WebSocket<unknown>` if you do not
read the user data. `PortableWebSocket<UserData>` has only the methods that
every adapter provides.
`platform` and the plugins take a socket of either type:

`cork`, `getUserData`, `send`, `publish`, `subscribe`, `unsubscribe`,
`isSubscribed`, `getBufferedAmount`, `end` and `close`.

```ts
import type { PortableWebSocket } from "svelte-adapter-ws";

export function greet(ws: PortableWebSocket<{ name: string }>) {
  ws.send(JSON.stringify({ hello: ws.getUserData().name }));
}
```

Everything else, such as `ping`, `getTopics`, the `getRemote*` methods and the
fragment calls, may be missing or behave differently elsewhere.

## Declaring an alternate adapter

This small example declares only the two members its transport provides. Real
adapter declarations list all supported public members and their contexts.
Omitting a member means it is unsupported; it does not make an incomplete ws
platform valid under `PLATFORM_CONTRACT`.

```js
import { definePlatformContract } from 'svelte-adapter-ws/platform-contract';

export const contract = definePlatformContract({
	schemaVersion: 1,
	adapter: 'example-adapter',
	members: {
		publish: { kind: 'function', context: 'worker' },
		traceContext: { kind: 'object|null', context: 'worker' }
	}
});
```

Extensions and realtime consumers import the same `PlatformContract` type and
validation function. Adapter-specific absences such as batch or request/reply
methods remain absent when its positive declaration omits them. Plugin-added
fields need the plugin's own contract.

The ws inventory and member kinds are generated from the complete public
`Platform` declaration. Connection scope comes from the members the worker
`TestPlatform` type omits, and the test contract from `TestConnectionPlatform`.
Run `node scripts/generate-platform-contract.js` after changing those types.
Its `--check` mode rejects drift. Native connection tests validate the generated
contract against the running handler, and test-server checks cover both worker
and connection contexts.
