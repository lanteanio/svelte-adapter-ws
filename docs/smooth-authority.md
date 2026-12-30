# Smooth authority delivery

Use the authority drain result to deliver committed updates,
acknowledgements and one-shot events. Each tick belongs to the application;
[command pacing](./plugins.md#smooth-command-pacing) describes the per-entity
command budget.

## Remove a disconnected owner

`authority.removeWs(ws)` looks up the keys owned by that socket and returns
them in binding order. Rebinding an entity with `ensure()` moves its key to
the end of the new owner's list, even if the entity was created earlier.

## Deliver one completed result

Treat each state returned from `apply` as immutable. Updates to other
viewers compare fields by reference with the previous state. When changing
nested data, return a new object for each changed level. For example, use
`{ ...state, items: [...state.items, item] }` to append an item. Mutating
the existing array can hide the change from other viewers. The owner's
acknowledgement always carries the current values.

Prefer plain data for state. Smooth and CellSnap read the top-level fields
before visiting nested values. For each occurrence of a value, the encoder
keeps the keys or array length it first sees. If a later field needs JSON,
it reuses the values already read, including the result of a custom
`toJSON`. A shared object under two names has two occurrences. Avoid
getters that depend on the order in which other getters run.

An update can resend a field backed by a getter. The encoder reads the
current field without calling the getter on the previous state.

**Required action:** Deliver the committed result once, including a partial
result returned with a callback failure, before applying the application's
failure policy. Owner acknowledgements use `sendWire`; updates and events use
`publishWire` with their owner-exclusion and `toAuthor` rules.

By default `authority.drain()` returns fresh arrays and entries you can keep
across ticks. For a synchronous publisher, `authority.drain({ reuse: true })`
returns a read-only `SmoothDrainView` backed by the authority's work arrays.
The next drain, including a default drain, invalidates the view. Copy the
entries you need before queuing work or awaiting another operation. Re-entrant
drains and `SmoothDrainError.partial` always have independent storage.

```js
// Server: the authoritative command processor + the binary codec.
import {
  createSmoothAuthority,
  createSmoothWireCodec,
  SmoothDrainError,
  SMOOTH_TOPIC_PREFIX,
} from "svelte-adapter-ws/plugins/smooth";

const authority = createSmoothAuthority({ apply }); // apply: (state, command, ctx) => state
const codec = createSmoothWireCodec();

// Per tick (the caller owns the cadence). The wire topic is the room name
// behind the reserved smooth prefix - the same topic the client's tap binds.
const wireTopic = SMOOTH_TOPIC_PREFIX + room;
function runTick() {
  if (!codec) throw new Error("This tick requires a binary codec");
  let result;
  let failure;
  try {
    result = authority.drain();
  } catch (error) {
    if (!(error instanceof SmoothDrainError)) {
      console.error("Smooth tick failed", error);
      return;
    }
    result = error.partial;
    failure = error;
  }
  const { updates, acks, events, idle } = result;
  for (const u of updates)
    platform.publishWire(
      wireTopic,
      "update",
      { key: u.key, data: u.state },
      codec,
      u.commanded ? { excludeWs: u.ws } : undefined,
    );
  for (const a of acks)
    platform.sendWire(
      a.ws,
      wireTopic,
      "ack",
      { id: a.id, state: a.state, t: Date.now() },
      codec,
    );
  // Discrete one-shot events (ctx.emitEvent): author-excluded by default - the
  // owner drew its own copy optimistically - unless the event opted into toAuthor.
  // The codec declines 'event', so this rides the JSON fallback, which honors excludeWs.
  for (const e of events)
    platform.publishWire(
      wireTopic,
      "event",
      { type: e.type, key: e.key, data: e.data, id: e.id },
      codec,
      !e.commanded || e.opts?.toAuthor ? undefined : { excludeWs: e.ws },
    );
  // Evict each failed entity and its queued work after delivering this tick.
  if (failure) {
    for (const { key } of failure.failures) authority.remove(key);
  }
}
runTick();
```

## Tell viewers that an entity has stopped

`drain()` reports an entity only while it changes. Publish its last state
once more, unchanged and with the same exclusions, when it has come to rest:
viewers then hold it there and stop treating the silence as missing frames.
Wait for at least two publications without a change, and for longer than the
pause between its last two changes. An entity whose commands arrive less
often than the ticks also has unchanged ticks while it moves. Without the
repeat, viewers go past the stop by up to `extrapolateMs` before they return
to it, and report the room as stalled after `stallMs`.

The limit is a duration. For example, an entity moving at 600 pixels per
second can appear 48 pixels past its stop when the render time is 80 ms
ahead of the last received sample. After a pause, the first frame can
still show that motion if it runs before the viewer reads the repeat.
Once the repeat arrives, the viewer eases back to the stop over 150 ms.

## Handle callback failures

**Mechanics:** After an `apply` or `onMissing` failure, `drain()` finishes the other
entities, then throws `SmoothDrainError` (`SMOOTH_DRAIN_FAILED`). Its `failures`
list records each entity's first failure in processing order, with its `key`,
`commandId` and original `cause`. Client command IDs are nonnegative, injected
IDs are negative, and `onMissing` uses null. The error also exposes the first
failure's fields. Those fields, `failures` and `partial` are non-enumerable.

**Required action:** Deliver `partial` exactly once through the ordinary update, acknowledgement and
event paths. It includes successful entities on either side of a failure and
any owner or `onMissing` state committed before a failed injection. Its `idle`
is false. The failed batch's state and events are discarded. Its commands remain
queued in order, subject to `queueCap`. Keep `apply` pure and return immutable state.

**Example:** The example calls `authority.remove(key)` after delivery. This drops the failed
entity's state and queued commands, including the retained command that would
fail again. Publish a departure or rejoin the entity with `ensure` and trusted
state if your application needs either. To retry a transient failure, retain
that entity and call `drain()` on a later tick.

**Limits:** An optional synchronous `validateCommand(command)` runs during `enqueue` before
a client command can evict queued work. Return `true` to accept the payload.
Other results and thrown validation errors skip that command. The newest
`queueCap` entries of a batch are considered, and trusted `inject` commands
continue to go directly to the authority.

**Eviction accounting:** Every command dropped at `queueCap` (oversized client
batches, client queue overflow, drain rollback overflow, and server-injected
overflow) is counted per entity separately for `'client'` and `'server'` queues.
Read counts with `authority.stats(key)` or `authority.stats()` (and `get(key)`'s
`clientEvicted` / `serverEvicted` fields), subscribe to drops with the optional
contained `onEvict(key, count, reason)` callback, or pass `metrics` to emit the
bounded-label `smooth_commands_evicted_total{queue}` counter (`queue` is
`'client'` or `'server'`). Per-entity counts are dropped when an entity is
removed via `remove` or `removeWs`.
