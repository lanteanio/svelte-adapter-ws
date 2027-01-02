# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `getSendConnection()` and `withManagedTopics()` in
  `svelte-adapter-ws/client/core` let a framework load only the parts of the
  connection that a page uses. A page whose topics the server subscribes loads
  no code for subscribe frames and for binary topic frames.

### Changed

- A bundle that subscribes no topic and registers no wire codec no longer asks
  the server for binary topic frames, which it could not read. It gets the same
  events as JSON.

### Security

- The adapter needs `ws` 8.23.4 or newer. The versions before it have known
  vulnerabilities (GHSA-8862-65x6-997w, GHSA-25qv-j4h4-x525, GHSA-rx28-c24h-x234 and
  GHSA-w7p6-25gg-jppr), and an existing lockfile could keep one of them.

### Changed

- Under load, V8 no longer puts the objects of whole requests where they stay until a full
  garbage collection. The server switches that off for its process once it is ready. Start it
  with `node --allocation-site-pretenuring build` to keep V8's own behavior.
- An open connection keeps about 850 bytes less. Its two ids were kept in many pieces.
### Added

- The log says why WebSocket connections are refused with 503, with
  [`ADAPTER-ERR-UPGRADE-CAPACITY`](./docs/errors.md#adapter-err-upgrade-capacity): the first
  refusal of each reason at once, the others of that minute as a number. Until now only a metric,
  a trace or `WS_DEBUG=1` showed them.
- A page that uses the connection as it starts opens the WebSocket while the
  browser reads the HTML, several round trips earlier than before. This needs
  no code; `websocket.earlyConnection: false` switches it off. The `upgrade`
  and `open` hooks of such a page run before it is interactive, so a cookie
  that code of the page sets before it connects comes too late for `upgrade`.
  See [the client guide](./docs/client.md#the-connection-opens-while-the-page-loads).
- Opening and closing a WebSocket connection takes the server about a tenth less
  processor time.
- A connection, a compressed message and a request body no longer stay in memory until
  the next full garbage collection, and neither does an answer with metrics or tracing on.
- The consistency check of the open connections no longer compares the topics of a
  connection with themselves, which was most of its work every 5 seconds.

### Fixed

- `assertPlatformContract()` no longer turns the built-in metrics on. Every bus of
  svelte-adapter-uws-extensions calls it when it starts, so an app with a bus got
  metrics it never asked for.
- A streamed answer no longer breaks off after 60 seconds while the visitor is still
  receiving one large piece of it, for example 8 MB on a line with 1 Mbit/s. This
  happened on Node 22 and on Node 24 before 24.22. A visitor who receives nothing for
  60 seconds still loses the connection.
- `checkSimGoldens` from the `/sim` entry is not `ok` if a seed that is missing from the
  corpus fails, and lists it in `newFailures`. It used to count such a seed as added and
  pass. A new seed without a failure still passes.
- The helpers of the `/sim` entry no longer report success in these cases:
  - `replaySim` compares what each client received and the uncaught errors. It used to call
    a run reproduced when only the payload of a message differed.
  - `checkSimGoldens` counts a seed whose replay gave another outcome as drift or as a new
    failure, looks at every run of a seed, and fails on an empty corpus.
  - `runSimSwarm` and `exploreDeliveryConformance` are not `ok` if they ran no seed.

### Changed

- A server starts with less work. The HTML parser that checks the page of a waiting room
  loads only when a limit for upgrades brings one.
- The webhook plugin loads Node's HTTP client with the first delivery, not with its import.
- The lists of open requests and of pages that are being rendered no longer keep finished
  requests in memory until the next full garbage collection.
- The cursor, CRDT, groups, presence, smooth and throttle plugins load with less than
  half the work. They no longer load the code that admits upgrades.
- Node no longer parses the `exports` of the package again for every file it loads.

## [0.6.0] - 2026-12-31

The version number is now the one of svelte-adapter-uws, so 0.6.0 follows 0.0.1.
The changes under 0.0.2-next.0 further down are part of this release. That version
was never on npm by itself. If you come from 0.0.1, start with its
[upgrade highlights](#upgrade-highlights) and the
[migration guide](./MIGRATION.md#from-001).

### Security

- Compact game events and commands no longer contain fields that `toJSON()` leaves out, or `{}` for a `Date`.
- The default presence field-name filter refuses names longer than 64 UTF-16 code units
  before looking them up in its cache, so a long client-provided name is not hashed
  for that lookup.
- A key or certificate pasted into `SSL_KEY` or `SSL_CERT` as text instead of a
  file path is no longer printed when startup refuses it. If this happened to
  you, treat the key in the deploy log as leaked and replace it.
- **BREAKING** A binary game frame (`game:1`) of 8,192 bytes or more that a client sends is
  refused with `game-denied` and `INVALID`. The JSON form always ended at that size. Raw
  bytes in a larger frame could keep the server busy for about 100 ms. Split larger data,
  or send it to your `message` hook and [publish it from there](./MIGRATION.md#binary-game-messages).
  What the server publishes has no such limit. A frame whose shapes repeat more than
  262,144 letters of property names is refused too.
- **BREAKING** `deliverWebhook` sends nothing when `maxRedirects` or a value of `retry` is
  no usable number, and the error names the option. It used the default instead, so
  `maxRedirects: '0'` followed redirects and `attempts: '1'` sent three requests. Empty
  text and a `retry` that is no object, such as `false`, are refused too; only the
  outcome shows it (`ok: false`, `attempts: 0`). Text that is a number now counts as one,
  see [the options](./docs/plugins.md#webhook-limits).
- **BREAKING** `createPinnedLookup` allows private addresses only with `allowPrivate: true`,
  and `validateRedirectHop` a downgrade to `http:` only with `allowDowngrade: true`. Any
  other value that is not empty did the same, also the text `'false'`.
- The server keeps some file descriptors free. Connections could take all of them, and
  then no file, database or new worker could be opened. Now it closes the connections
  that are too many, and when three quarters of the room are taken, a public address that
  holds more than a quarter by itself gets no more. See
  [near the limit](./docs/deployment.md#connections-and-file-descriptors).
- A refused WebSocket upgrade closes its connection. It stayed open and kept its
  descriptor, also past `maxConnections`.
- A flood of cursor connections can no longer make the server refuse ordinary
  WebSocket connections. With `protection: 'auto'` and a `cursorLane`, the refusals of
  the full cursor lane used to raise the protection level. They are still reported as
  `cursor_lane`.
- A WebSocket that sends faster than its frames are handled, so that nobody else gets
  an answer, is closed with `4429` once that has lasted 250 ms and more than 8 MiB went
  by. If your app sends imports of that size at once to a slow `message` hook, send them in
  parts of less than 1 MB and wait for an answer to each. The log names such a connection with
  [`ADAPTER-ERR-LOOP-HELD`](./docs/errors.md#adapter-err-loop-held). Many connections that
  send like this at once can still hold a worker for seconds, so limit the connections of an
  address too. See [what the guard does](./docs/configuration.md#connections-that-hold-the-event-loop).
- An HTTP connection that sends requests without waiting for the answers, or a body in
  thousands of tiny chunks, so that nobody else gets an answer, is closed after 25 ms.
  Browsers and proxies wait for each answer and never get there. A script or load test
  with HTTP pipelining can: let it wait for its answers. The log says so with
  [`ADAPTER-ERR-HTTP-LOOP-HELD`](./docs/errors.md#adapter-err-http-loop-held).
- `websocket.authPathRequireOrigin: false` lets in clients that send no `Origin`, as
  documented, and no longer pages of any other site. A request to the auth path that names
  an `Origin` has to pass `allowedOrigins`. If a webview or a page on another site uses the
  endpoint, list its origin there.
- A client that stops reading its answer for a minute loses the connection, whatever the
  answer is. Static files had no such limit, so each of these clients kept a file open
  for as long as it liked.
- Behind an `upgrade` hook, a presence or cursor snapshot request now needs the same
  grant as a subscribe when the application exports no `subscribe` hook. A client could
  ask for the snapshot of a topic it was not allowed to join.
- A subscribe is refused when the application no longer exports the hook that was
  deciding it, unless the server grants the topic. It was admitted without a decision
  when a reload removed the hook in the meantime.
- The `subscribe` hooks printed in the type comments refuse the topics they do not
  know. Returning nothing admits, and the older examples did that for every topic.
  If you copied one, return `false` at the end. The
  [plugin guide](./docs/plugins.md#presence-and-cursor-snapshots) says the same.
- A client that may write to a CRDT document could make the authority copy or build it
  again for a small update, which took up to seconds each time, and could store one that
  took minutes to open. The authority now applies every update to the document in memory
  and never copies or builds that again. Before it opens a stored document it counts
  what Yjs would compare, and it builds a slow one in an order that takes a fraction of
  the time, as a page does that opens it. A document that takes too long in every order
  is refused with `UPDATE_TOO_COMPLEX`.
  See [documents that take long to build](./docs/plugins.md#documents-that-take-long-to-build).
- A client can no longer keep another's edits from ever being applied by placing many
  deletes for clocks that client has not created yet. Those deletes used to pile up without
  a limit and make the client's own next edit too complex to apply on every sync; at most
  about a thousand deletes may wait now, as at most 1,024 structs already may. See
  [out-of-order updates](./docs/plugins.md).
- One delete that covers a long list no longer stops the CRDT authority, nor the pages
  that have the document open. A list built of many small pieces was merged piece by piece
  when it was deleted, which costs the square of its length - seconds for a list of a
  hundred thousand items. Such a delete is now merged in one pass over the list, also when
  it deletes a container with the list in it, when the user of the page made it, or when a
  sync brings it. Reading `doc.gc` during format cleanup leaves the deleted text available
  to other observers. A `Y.Doc` of your own, filled with `applySyncAnswer`, still merges
  the way Yjs does.
  See [deletes over a long list](./docs/plugins.md#byte-budgets-and-atomic-admission).
- A client that may write to a CRDT document could keep a worker busy for seconds with
  edits to one map key, and again whenever the document was opened. That work now counts
  against the budget of the update. The value of the key does not change.
- A client can no longer keep the server busy by leaving and joining a large
  presence room in turn. `snapshotRateLimit` now also paces the joins of
  `presence.hooks.subscribe`: a second join of a topic within 250 ms waits for
  that time, and the fields that are set for it meanwhile wait with it.
- The groups plugin does the same for a client that keeps subscribing to a
  group: it gets the member list, and the members hear of its joins, at most
  every 250 ms. A `subscribe` hook that calls `group.hooks.subscribe` has to
  return its result, which can now be a promise.
- Every way to publish now reaches exactly the connections that are on the
  topic, however they joined or left it.
- Topics, events and plugin keys that an application cuts out of a text message
  with `slice` or `split` no longer keep the whole message in memory. A client
  that sent large messages with new names could fill the heap.
- Concurrent visitors no longer share a render when a directive next to `public`
  is hidden by a character it may not contain, such as a no-break space in front of
  `private`, `no-store` or `s-maxage=0`, or by a missing comma.
- **BREAKING** Refusing `__cursor:{topic}` in a `subscribe` hook no longer keeps a
  connection out of a topic's cursors, as the type comment of the cursor plugin
  advised. The server asks the hook about the topic itself before it installs the
  cursor channel, so every connection that holds the topic can read its cursors
  and place one. Refuse the topic itself. See the
  [migration guide](./MIGRATION.md).
- Presence and cursor now pace client snapshot requests per socket. A
  remounted store receives one fresh snapshot after the topic cooldown.
  Configure `snapshotRateLimit` on either plugin to tune or disable it. A
  refused request does not hold back the next one. Frames handed to
  `hooks.message` and wire subscribes to a tap are paced, so replace a message
  handler that answers such a frame with `presence.sync()` or `cursors.snapshot()`.
- `platform.authorizeWireSubscribe('strict')` after the legacy mode now
  ends subscriptions that only
  the application hook had allowed. They used to stay and to count as granted.
- Small crafted CRDT updates could keep a worker busy for seconds. The cost of
  placing the items of an update now grows with the update, not with the
  document. An update that takes more than 16,384 comparisons gets the
  neighbours at each item's place as anchors. `maxSamePositionInserts` (256)
  times 64 sets that number. What somebody adds offline, one entry after the
  other at one place, still gets the same order for everybody.
- CRDT updates that make Yjs copy long runs of array values over and over could
  block a worker for minutes or take its process out of memory, also in two
  halves sent to two instances. The authority now cuts such a run in halves
  first. It also no longer moves all later items of a client for each of
  thousands of changes. Browsers still do both, so a client update that
  makes them copy more than `maxUpdateCopies` (268,435,456) values is refused
  with `UPDATE_TOO_COMPLEX`. The
  [CRDT docs](./docs/plugins.md#crdt-documents-replicas-sync-persistence) say
  which edits get there.
- CRDT items of many made-up clients that wait for each other in a row could
  block a server for seconds with every keystroke of the editor at its end,
  also after a restart. The authority keeps what waits away from Yjs now, and
  at most 1,024 items may wait in a document. A client update with more is
  refused with `UPDATE_TOO_COMPLEX`, or applied without them if it has content that
  fits. One that could only delete is refused as well.
  Array values that waited are no longer dropped once they fit, which could
  leave two instances with different documents.
- A 158 KB CRDT update with thousands of formats and embedded types in a nested
  text could block a server for 5 seconds. The authority no longer cleans up
  formatting itself, which could also leave nested text bold on one instance
  and plain on another. Editors clean it up and send that, as for root texts.
- A CRDT document holds at most 1,024 root types by default. Encoding one took
  a step for every root and item, 0.6 s for 1,023 small texts and a map of
  60,000 keys. Now it is one step for each item, and that document takes
  13 ms. Larger updates and stored documents are refused with
  `ROOT_TYPES_LIMIT_EXCEEDED`. Set `maxRootTypes` on `createCrdtAuthority` if
  your app keeps one root type per record.
- A CRDT document takes at most 1,024 subdocuments from clients by default. Yjs
  holds about 3 KB for each and more while it applies an update, so a document
  of 0.9 MB could take a process to 1 GB. Updates that add more are refused
  with `UPDATE_TOO_COMPLEX`; stored documents with more still open. Set
  `maxSubdocuments` on `createCrdtAuthority` if your app keeps one subdocument
  per record.
- A CRDT document that refers to an edit the server never got made every open
  tab sync four times a second for good. A tab now asks once, then at
  `reconcileIntervalMs`, and writes one `client.crdt.gap` warning.
- A CRDT channel could upload edits that the server had rejected when write
  access came back during the correction, and sent edits of nested types while
  read-only. It discards both now.
- A read-only CRDT channel stopped showing remote edits for up to 30 seconds
  after Yjs had cleaned up formatting in its replica.
- CRDT containers nested thousands of levels deep could be added but not
  deleted again. A client's update with more than 512 levels is refused with
  `UPDATE_TOO_COMPLEX`, and so is one that deletes more than 512 at once. One that
  waited for a missing update is left out if it would lie deeper. Delete
  containers that are stored deeper from the inside.
- **BREAKING** WebSocket handlers that export `upgrade` without an application
  `subscribe` or `subscribeBatch` hook now refuse ungranted client subscriptions
  with `FORBIDDEN`. Grant topics with `platform.subscribe`, check them in a hook,
  or set `authorizeWireSubscribe: false` for public topics. The server names
  these choices once, at the first refusal. See the
  [migration guide](./MIGRATION.md).
- **BREAKING** A `subscribe` hook that answers with anything but `true`, `null`,
  `undefined`, `false` or a string, such as `403` or `{ allowed: false }`, now
  refuses the topic with `INTERNAL_ERROR`. So does a `subscribeBatch` answer that
  is not a plain object, for the whole batch. Both used to let the client in. See
  the migration guide.
- A `subscribeBatch` hook that removed topics from the array it was given and then
  threw no longer grants the topics it had removed.
- A subscription hook that is no longer exported when its answer arrives does not
  admit a topic that needs a server grant. A batch used to admit it, a single
  request did not, and neither always asked the hook it had counted on.
- A crafted Yjs update could leave the CRDT authority, its live viewers and a
  document loaded again with different content. Yjs places an item whose
  anchors are out of order differently live and from stored state, and
  `Y.UndoManager` emits such items too. The authority gives them anchors that
  are in order, the same ones on every instance, and applies, stores and fans
  out that update. Stored snapshots load the same way. Broadcast the `bytes`
  of an applied result, not the input.
- A CRDT struct that can never integrate no longer gets another client's
  update refused, whether it is parked in the document or came back in the
  upload of an editor that reconnects. The authority drops it and applies the
  rest. A client update with nothing else in it is still refused. A stored
  document holding such a struct opens without it.
- A crafted CRDT update could give a viewer that was behind other content than
  the document has, for good. The `bytes` of an applied result no longer
  contain what the document held already. Two instances also agree now on an
  item placed between a list and another one that somebody deletes meanwhile.
- A 32 KB CRDT update for thousands of nested containers could take a server
  process out of memory. The authority builds no change events for its own
  copy of a document any more and recognizes typing without a second scan of
  writer clocks.
- A small crafted CRDT update could leave a document that nobody could join or
  store any more. JSON in it, such as an embed or a format, may be nested 512
  levels deep, as array and map values may. What is deeper goes in as deleted,
  and the rest of the update or stored document stays.
- Updates and parked updates past `maxDocumentBytes` are refused without
  rebuilding the document each time.
- With `protection: 'auto'`, a worker takes new WebSockets again about ten
  seconds after a rush of refused ones has ended. While a pressure signal stayed
  on, such as one connection with many topics, or while a single client kept
  trying again, it went on answering `503` to everybody with places free. See
  [protection](./docs/configuration.md).
- A page of another site can no longer use up the `upgradeRateLimit` of its
  visitor's address. A WebSocket upgrade that is refused for its `Origin` gets
  `403` and does not count. It used to, so your own page then got `429` for the
  visitor and for everybody else behind that address.
- **BREAKING** An `upgrade` hook that answers `null`, `undefined`, `0`, `NaN` or
  `''`, or returns nothing, now refuses the connection with `401`, also when the
  value is the user data of `upgradeResponse()`. These are the answers of a
  session lookup that found nobody, and they used to open the connection. Return
  `{}` to accept a visitor without user data. The server logs the type of such
  an answer, at most once a minute. See the
  [migration guide](./MIGRATION.md#check-what-your-upgrade-hook-returns).
- **BREAKING** `createSession` from `svelte-adapter-ws/plugins/session` now throws
  when `CLUSTER_WORKERS` has several workers serve requests. Each of
  them kept its own sessions, so a sign-out removed the session on one worker and
  the old token went on working on the others. Use `createDistributedSession` from
  svelte-adapter-uws-extensions, or pass `perWorker: true` for a cache in front of
  a store that all workers share. See the
  [migration guide](./MIGRATION.md#keep-sessions-in-one-place).
- A request made with `createPinnedLookup`, and with it a webhook delivery, to
  an address the host has no route to fails like any other connection error.
  On Node 22 and 24 it ended the server process. The lookup now calls back after
  it has returned, as `dns.lookup` does, so code that calls it directly has to
  wait for the callback.
- A `nat64Prefix` that cannot be read, such as one without its length or with
  quotes around it, now refuses every URL and address with `invalid-nat64-prefix`
  in `svelte-adapter-ws/safe-url` and in webhook delivery. It was ignored, so a
  typing error in a prefix of your own network let the metadata address and
  private addresses behind that prefix through. White space around the value is
  ignored, and a blank value still means that the option is not set.
- A user removed from a room with `platform.unsubscribe` no longer returns to its
  presence list and channel when an async `subscribe` hook was still checking a
  subscribe of theirs and joined them afterwards, and gets none of the cursors that
  the hook attaches afterwards. The same goes for a user who
  leaves meanwhile and for a room refused with `RATE_LIMITED`. It holds as well when
  the hook refuses or throws after the join, and while more subscribes of theirs are
  waiting for an answer. The `unsubscribe` hook runs once more for such a topic.
  Cursors that other server code attaches after the removal stay.
- A presence member keeps receiving joins and leaves when its own subscribe to
  `__presence:{topic}` is refused, and gets them back with its next subscribe after
  `platform.unsubscribe` took a waiting one away. It stayed listed without them. A page
  that is let into that channel just after it left presence is no longer refused.
- To keep strangers out of a private topic's cursors, refuse the topic itself in
  your `subscribe` hook. The type comment of the cursor plugin advised refusing
  `__cursor:{topic}`, which keeps nobody out: the server asks the hook about the
  topic only and then installs the cursor channel.
- With `SSL_CERT` and `SSL_KEY` set, one client could stop the whole server
  process, every cluster worker included. Version 0.0.1 is not affected.
- The rate limit plugin with `keyBy: 'ip'` counts a visitor with IPv6 by the /64
  network (a 6to4 address by its /48), as the built-in limits do. It counted
  every address, and one line or server has 2^64 of them. An office behind one
  /64 now shares a budget. See
  [IPv6 visitors](./docs/plugins.md#ipv6-visitors) for limits that need another
  key.
- A client can no longer keep the server busy by leaving and joining a large
  presence room in turn. `snapshotRateLimit` now also paces the joins of
  `presence.hooks.subscribe`: a second join of a topic within 250 ms
  [waits for that time](./docs/plugins.md#presence-and-cursor-snapshots), and the
  fields that are set for it meanwhile wait with it.
- `snapshotRateLimit` also covers wire subscribes to `__presence:*` and
  `__cursor:*`, which used to get a snapshot each time. Unsubscribing a topic
  drops its waiting request at once, and a refused request does not hold back
  the next one.
- A `subscribe` hook that calls `platform.checkSubscribe` for the topic it is
  deciding no longer runs itself until the server is out of memory or, without
  `await`, forever. The call answers `RATE_LIMITED` once 4096 are waiting on one
  connection or 16384 started without a pause, until none waits. A hook that
  starts the check in a function of its own and does not await that function is
  not covered. The server
  [names the cause once](./docs/errors.md#adapter-err-subscribe-hook-loop), also
  for a hook that calls `platform.subscribe`. The same holds for a `subscribeBatch`
  hook, which could end the process.
- A client can no longer keep a group busy by joining and leaving it in turn. A
  page that subscribes to a group again within 250 ms of its last join gets the
  answer when that time is over. A `subscribe` hook that calls
  `group.hooks.subscribe` has to return its result, which can now be a promise.
- `parse5` 8.1.1 or newer is now required
  ([GHSA-wp8c-jm64-5g84](https://github.com/advisories/GHSA-wp8c-jm64-5g84)).
  Older versions throw on two low surrogates in a row, and a custom
  waiting-room page with such text was replaced by the default page.
- The startup same-origin refusal and the no-`ORIGIN` startup warning now
  recommend `ORIGIN` with `ADDRESS_HEADER` and `TRUSTED_PROXIES` behind a TLS
  proxy, and note that `HOST_HEADER` is only for apps serving several host
  names behind a proxy that refuses every other host name. The warning also
  applies `envPrefix` to the settings it names.
- On Node before 22.23.2, 24.18.1 and 26.5.1, a request with a very large number
  of header fields could be misread together with the next one on its connection,
  which behind a proxy can be another client's. It now gets 400 and its connection
  closes. Update Node as well: those releases drop header fields past the 1,000th.
- `adapter({ out })` refuses an empty path, the project and working
  directories and their parents before it clears any output. That holds for
  another path to the same directory too, such as `\\localhost\C$\app` or a
  mapped drive. A build with `out: '.'` or `out: '../app'` could delete the
  project. See [output directory](docs/configuration.md).
- WebSocket compression keeps at most ten adapter-owned async zlib operations
  even when another `ws` client in the process chose a larger concurrency limit.
- A `trailer` in `staticHeaders` no longer ends the server at the first request
  for a static file. Static answers carry no trailers, so the header is left out.
  Version 0.0.1 has the same fault.
- Publish delivery ceilings now charge the actual number of live recipients.
- The runtime and test server check the audience of grouped events at delivery.
- Presence and cursor now pace client snapshot requests per socket. Quick
  remounts share one fresh snapshot after the topic cooldown. Configure
  [`snapshotRateLimit`](docs/plugins.md#presence-and-cursor-snapshots) on
  either plugin to adjust or disable the limits.
- Presence now ignores snapshot requests for topics over 256 UTF-16 code
  units before they can use a burst token or stay in memory.
- An app without a `subscribe` hook or wire-subscribe authorization now
  says once at start that any client can subscribe to any topic. The rules
  for admission stay the same. Set `authorizeWireSubscribe: false` to
  [declare that every topic is public](docs/configuration.md) and silence the notice.
- When a request repeats a cookie name, the first value wins. The parser
  trims only ASCII spaces and tabs around names and values.
- A `Response` returned from the `upgrade` hook now refuses the handshake and
  is sent as the answer with its status, headers and body. It used to open the
  connection without any user data. A returned `Error` answers 500 as a thrown
  one does. Production, `vite dev` and `createTestServer` agree.
- Enabling client subscription authorization or switching it to strict mode
  now rechecks existing client subscriptions, including those accepted
  during startup. The adapter sends a denial for a refused request with a
  reference. Server grants stay in place.
- Forwarded ports with leading zeros are read as decimal. List allowed
  origins in browser form, with a lowercase scheme and host, no default
  port and no trailing slash. The Vite authentication endpoint checks
  origins even with `devSkipOriginCheck`. For an HTTPS development tunnel,
  add the public origin to `allowedOrigins`.
- The authentication POST rejects `Sec-Fetch-Site: cross-site` by default.
  `X-Requested-With` cannot override an `Origin` mismatch. Send the POST
  from the [application origin](./MIGRATION.md#check-the-production-origin).

- The default outbound URL policy rejects more local and platform addresses
  and URLs with embedded credentials. Use `createPinnedLookup` for checked DNS
  results and `validateRedirectHop` before following redirects. See
  [outbound requests](docs/safe-url.md).
- `deliverWebhook` closes the response as soon as its status line arrives.
  It used to drain the unused body in the background after the delivery had
  settled, so a receiver that trickled its body kept sockets open beyond any
  concurrency limit of the caller.
- `deliverWebhook` accepts `nat64Prefix` and applies it to the URL, every
  resolved address and every redirect hop. Raw empty or backslash userinfo in
  the URL or in a redirect `Location` is refused before URL parsing drops it.
- The CRDT authority checks the order of an item's anchors by walking only the
  list between them. A longer document no longer makes the check slower.
- Certain small crafted CRDT updates could keep a worker busy for seconds or
  use up its memory. The authority now handles them in milliseconds.
- SSR no longer hands one visitor's render to another when the response sets
  `s-maxage=0`. [Render sharing](docs/configuration.md#sharing-one-render)
  requires a positive unquoted whole number in every `s-maxage` and treats a
  zero, missing, quoted or invalid value as private, even next to `public`.
  Builds export `SSR_SHARING_CONTRACT` from `handler/ssr-dedup.js`.

### Added

- `persist.store` of `createCrdtAuthority` can reject with `retryAfterMs` when it
  only has to wait, for example for a lease. The last edit of a visitor who left is
  then written after that time instead of 10 seconds, and `persistNow()` waits for it,
  so a server that stops does not lose it. See
  [the CRDT docs](./docs/plugins.md#crdt-documents-replicas-sync-persistence).
- An installed diagnostics sink also receives the start, ready, worker, certificate
  and shutdown messages, for example `runtime.ready` and `runtime.shutdown.started`.
  Without a sink they are printed as before.
- The server warns once about a name in the user data of an `upgrade` hook that
  suggests a credential, such as `sessionToken`, and once about a `Set-Cookie` on
  the handshake answer. The build warns about the cookie as well.

- `svelte-adapter-ws/plugins/smooth/commands` exports `createCommandBundler` alone, to be
  loaded with `import()` by apps that decide at run time whether they send binary commands.
- A CRDT channel sends edits that are too large for one update together in parts when
  the sync reply names `maxUpdateBytes`. Before, a server refused all of them at once, so
  a user could lose everything typed during an outage. One large paste goes up in parts
  too, so `maxUpdateBytes` limits a message and no longer an edit. The parts go on when
  something in the document waits for an edit that got lost. See
  [CRDT documents](./docs/plugins.md#crdt-documents-replicas-sync-persistence).
- `authority.answerSync(topic, stateVector, connectionAcceptsCrdtV2(ws))` answers a first
  CRDT sync in the Yjs v2 format when that is shorter, for apps with their own transport.
  A rich text with 5,000 edits went from 659 to 405 KB. For a document that Yjs takes long
  to build from one update it adds `pieces`, and `createCrdtChannel` then builds it faster.
  See [CRDT documents](./docs/plugins.md#crdt-documents-replicas-sync-persistence).
- `applySyncAnswer(doc, answer, origin)` from `svelte-adapter-ws/plugins/crdt/sync` brings
  such an answer into a `Y.Doc` of your own, in the browser or on the server. See
  [sync answers](./docs/plugins.md#sync-answers-for-a-document-of-your-own).
- Cursors in 3D scenes: positions with `z`, `yaw` and `pitch` glide and travel in binary
  form, and `cursor(topic, { canvas, project })` draws them where the camera of each page
  sees them. See [pointers in 3D scenes](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#pointers-in-3d-scenes-project).
- A smooth channel says why the server refused its `sync()`, in `channel.refused` and
  `channel.onRefused(cb)`. A refusal with the code `OUTDATED` is
  [final until the next connection](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#smooth-prediction-and-reconciliation).
- `createSmoothChannel({ glide: { z: 'linear', yaw: 'radians' } })` lets named fields
  glide between two updates like `x` and `y`. An angle takes the short way round. See
  [height and direction](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#height-direction-and-other-gliding-fields).
- `platform.pressure.topPublishRates(limit)` lists more than the five topics of
  `topPublishers` and gives the highest rate among the topics it leaves out, so the
  lists of several instances can be added up.
- The server says once per process why a page with `presence()` or `cursor()` alone stays
  empty: its connection asked for the snapshot of a topic it does not hold. The
  upgrade guide
  names the ways out for apps that come from 0.5.
- `messageText(context)` in `svelte-adapter-ws/connection` gives a library the text
  of a message on adapters whose runtime receives strings, without the way through
  bytes. See [message text](./docs/platform-contract.md#message-text).
- The commit that `onCommit` of `publish` and `publishWire` receives has `json`, the
  JSON text of the published data. A bus can relay it without serializing the
  data a second time.
- `platform.prepareSend(topic, event, data, wire?, options?)` sends one message to
  the connections you pick and serializes it once for all of them. See
  [walking the subscribers](./docs/platform.md#send-one-message-to-connections-you-pick).
- The `PortableWebSocket` type has only the connection methods that every adapter
  of the family has. `WebSocket` stays the whole type. See
  [socket methods on every adapter](./docs/platform-contract.md#socket-methods-on-every-adapter).
- `platform.observeDelivery(observer)` asks once per published event and worker,
  with the topic, the event, the data and the number of local connections. The
  observer can refuse the event there, and learns whether it went out.
  See [metering application data](./docs/platform.md#meter-what-a-worker-sends).
- `hooks.ws` can export `dispose`. It runs once every `close` hook has finished,
  asynchronous ones included, and the last requests are done, so a bus or registry
  they use can be stopped there. See
  graceful shutdown.
- `platform.ready` is `true` while the worker takes traffic, as `/readyz`
  answers it. A readiness route of your own can wait for the boot warmup with
  it, which runs after `init` has returned.
  Update `svelte-adapter-uws-extensions` in the same step. Handing a platform
  from an older `bus.wrap()` to `bridge.activate()` fails at startup, because
  it does not carry the new member. The error names this update.
- `afterServerGrant(ws, topic, serve, tap?)` from `svelte-adapter-ws/subscriptions`
  answers a client request once a `platform.subscribe` that is still running for the topic
  has its outcome. It drops the request when the socket closes or unsubscribes from `tap`.
  For plugins that keep their own store.
- `websocket.upgradeAdmission` accepts `maxConnectionsPerIp` and
  `firstMessageTimeoutMs`. Both default to disabled. The built server
  warns once at startup if `maxConnections` leaves worker capacity unlimited,
  and the option and error docs note the `maxConnections * maxBackpressure`
  queued-write memory budget per worker.
- `platform.pressure.inflightRequests` reports live worker-local HTTP
  requests, including streams, until the response ends or aborts.
- `platform.deliverReceivedBatch(messages, options?)` delivers a received batch
  from an external bus to local subscribers in one batch frame per capable
  subscriber without charging local egress limits, re-relaying, or drawing
  from local sequence counters, while honoring per-entry `seq`, `epoch`,
  `jitterMs`, `compress`, and `coalesceKey`. Each subscriber gets only its
  topics. Legacy clients receive individual events without changing the
  framing for other clients. Payload getters run once before delivery.
- `platform.pressure` exposes `baseReason` before capacity protection and
  the live `protection` level. The effective `reason` and its transition
  callbacks keep their existing behavior.
- `pendingSubscribe(ws, topic, land, { inHook, runsHook })` has two options for plugins
  with a function that an application may call in its `subscribe` hook, like
  `cursors.attach`. See [plugins](./docs/plugins.md).
- `trustTraceparent` controls which incoming trace headers the built server
  accepts. The default `'always'` keeps browser traces connected. See
  [tracing](./docs/configuration.md#tracing) for `'proxy'` and `'never'`.
- WebSocket admission can limit pending and open connections per address and
  set a deadline for the first data message. Both default to disabled. A
  server without a per-worker connection ceiling warns once at startup.
- Use `wakeJitterMs` to spread browser wake reconnects over up to 500 ms.
  The default is immediate.
- The outbound request guide shows how to configure the translator prefix
  for NAT64 address and URL checks.
- The [compact value codec](PROTOCOL.md#631-generic-compact-value-codec-wire-value-normative)
  can reuse repeated lists of object keys within one value. Shape interning
  is opt-in. The default encoding stays compatible with existing readers.
- `platform.metrics` and `platform.metricsSnapshot()` now create a
  [built-in registry](docs/metrics.md) on first use. Register custom metrics
  without configuration or attach your own registry before registering
  application instruments. The built-in registry reserves adapter signal
  names. A snapshot always returns Prometheus text.
- [Admission metrics](docs/metrics.md) report live upgrades, limits and
  saturation. `upgrade_admission_recoveries_total` counts one recovery
  when a handshake slot opens after one or more refusals.
- `platform.deliverReceivedBatch(messages, options?)` delivers external JSON
  events to local subscribers with their original sequence numbers. It skips
  local egress accounting and never relays the messages again.
- Browser clients mark complete `__realtime.gap` notices with
  `sourceGap: true`, also on `channel().on(event)`. Reload the affected view
  on that mark. See [source gaps](docs/source-gaps.md).
- [Smooth command bundling](docs/plugins.md#smooth-command-bundling) sends multiple inputs on a single binary binding. The server checks socket ownership, ignores repeated command IDs and routes center changes and actions separately.

- `platform.pressure` and `platform.introspect().pressure` expose the underlying sampled reason, the live protection level and the number of HTTP requests still in flight, including streamed responses.
- The read-only `message` property of the `open` context identifies the function mounted for that connection, including decoded cursor moves.
- `attemptTrackedSubscribe` from `svelte-adapter-ws/subscriptions` reports why a tracked topic join was refused.
- `onShutdown` from `svelte-adapter-ws/shutdown` registers post-drain cleanup and returns a disposer for that registration.
- The root declarations export `PublishCommit`, `BatchPublishCommit`, `RelayCoalescedCommit` and `DrainContext` for `onCommit` callbacks and the `drain` hook.
- Smooth channels support `mode: 'pull'` with `sample()` and `forEachRemote()`
  for renderers that drive their own frame loop. `sample()` and an attached
  `onFrame` callback each track their own changes. With `onFrame` attached,
  `sample()` reads the last paint and sends no commands.
- Smooth acknowledgements always send the current state even when `apply`
  mutates it in place. `createCellWireCodec` sends keys and full timestamps
  by default; pass `numericIds: true` or `fullTimestamp: false` for the
  shorter forms.
- Smooth authorities offer a reusable tick view with `drain({ reuse: true })`.
  Default results and partial results from failures remain safe to keep.

### Changed

- Loading a module that is already in the Vite 5 development server costs
  less. Imports interrupted by an edit still recover from circular dependencies.
- For repeated server imports of the same URL on Vite 5, the adapter can
  reuse the module graph entry without an extra asynchronous lookup.
  Plugins can still redirect an already loaded URL through a [module
  graph subclass or prototype override](./docs/development-lifecycle.md#module-graph-on-vite-5)
  and call the previous resolver from a replacement. A plugin that binds
  the graph's invalidation method and prevents extensions keeps Vite's
  normal URL resolution.
- Closing the Vite 5 server restores the loader and resolver even if a
  later plugin sealed the module graph.
- The server type `WebSocket` now requires its user data type argument, as it
  does on the other adapters. Use `WebSocket<unknown>` in place of a bare
  `WebSocket`, or supply the type your upgrade hook returns.
- The server logs once per process that a connection has reached `maxTopicsPerConnection`
  (100) of the presence plugin. It gets the messages of further topics, but nobody sees it
  in their rosters.
- An application loads only the parts of the browser client that it uses, and a page that
  shows only `status` no longer loads the topic code of another page. Names, behavior and the
  wire stay the same. See [what a page loads](./docs/client.md#what-a-page-loads).
- The plugins and `platform` take a `PortableWebSocket`, the type with the methods that every
  adapter of the family has.
- A shutdown answers nearly all requests that arrive while the server stops
  listening. Those connections were reset, and a proxy without a health check
  turned a form into a 502. A stop takes 20 ms longer, on an overloaded server up
  to 2 seconds, but at most a quarter of `SHUTDOWN_TIMEOUT`.
- `WS_DEBUG=1` writes one line for each WebSocket upgrade: admitted, refused with
  the status and the reason, or aborted by the client. It has the request id and
  the class of the address. All lines name a session by a keyed reference,
  `sessionRef`. They used to print the session id, also the one a client sent in
  its `resume` frame.
- Saving a CRDT document or answering a sync after typing takes less time. The
  server no longer visits every item to merge deletions before writing the bytes.
- On a first sync after an edit, the CRDT authority no longer encodes the whole
  document twice in the same format to answer a client with an empty state vector.
- When a tab is missing a small CRDT edit, the authority can send just that
  edit without encoding the whole document to compare sizes.
- Replacing one ordinary map value in a CRDT document is faster. The authority
  checks the update directly instead of decoding it twice.
- A client update that would take a CRDT document within a few hundred bytes of
  `maxDocumentBytes` can be refused with `DOCUMENT_TOO_LARGE`. These bytes are left to
  what another instance accepted at the same moment. `documentBytes` in a result of
  `admitUpdate` is what the document holds at most, `documentBytes()` the exact size.
- `maxClusterUpdateBytes` of `createCrdtAuthority` defaults to `maxDocumentBytes +
  maxUpdateBytes`, not `maxDocumentBytes`. An update that brings much content and
  deletes it again could be accepted by one instance and refused by the others.
- Binary WebSocket frames with ill-formed UTF-8 are dropped by the server and the
  client, which used to replace the bad bytes with U+FFFD. The connection stays open.
  Only a peer with its own encoder can send such bytes. See [the protocol](PROTOCOL.md#63-primitive-encodings-for-codec-authors).
- The protocol text allows the `gap` marker for every event a server lost on its own way
  to a topic's subscribers, not only for frames relayed between workers. The frame is
  the same.
- A connection that keeps sending messages over a `messageAdmission` limit gets
  at most one `message-overloaded` notice a second for each reason and scope,
  no longer one for every refused message. The rejection metric still counts
  each of them.
- `platform.sendCoalesced` keeps up to 131,072 keys for a connection that does not
  take them, no longer 1,000,000. Past that the value queued first is dropped, and
  the client gets a [`__realtime.gap` notice](./docs/source-gaps.md#events-skipped-for-a-slow-client).
- `platform.requestTopic` arms one timer for a call, no longer one more for each
  subscriber.
- Transient presence fields such as `typing` stay set over a heartbeat, which used
  to clear them on every screen, and end with the tab that sent them last. An app
  that only ever sends `typing: true` has to [send `false` as well](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#field-level-updates-and-transient-fields).
- Throttle, debounce, presence grace, cursor settling and the deadlines of closing
  sockets use one timer for all entries, no longer one for each entry. On the fake
  timers of a test each entry still has its own.
- Rendered pages, endpoints and admin requests take less CPU time and memory:
  `event.request.signal` is the signal of the Request itself and no longer
  follows a second one. It now aborts too when the app kept only the signal.
- Smooth encodes updates and groups faster again: the fields of a state are
  listed by the engine instead of being collected one by one.
- All Smooth channels of a page run in one `requestAnimationFrame` callback, so
  Svelte renders the page once per frame and not once per channel. `requestFrame`
  on `createSmoothChannel` puts them into a frame callback of your own.
- The Smooth client takes the entries of a batch without building an event for
  each. A cell batch of 32 entities takes 30% less time and a third less memory.
- The Smooth client releases an entity's cached field list on removal
  or dictionary eviction, even if the old streams are still in use. It
  also discards temporary streams and keeps the previous field order
  when it rejects an incomplete group.
- The Smooth client can use the fast group decoder even when an entity
  enters, leaves, returns, sends a plain position or introduces a field.
  Later entries can use the new field name in the same pass. When the
  same entities update the same fields, it reuses their field lists,
  even on the first repeat after an existing field resumes changing.
  Reading numeric changes skips two empty lists. The additional
  decoder changes add 373 Brotli bytes to the Smooth client.
- Several new entities in a Smooth group can reuse IDs from a full
  dictionary without making the client read the earlier entries again.
  This also works for IDs left by removals when the new states fit.
- A smooth channel sends commands only after the first sync of an open
  connection. Until then it keeps the newest 256, and `resync()` does nothing.
- Presence shares field updates across subscribers using opcode 4 in
  schema 1. Use `PRESENCE_CAPABILITY` and `PRESENCE_SCHEMA_VERSION` in
  place of the earlier prerelease's version 2 constants.
  `createPresenceWireCodec()` has no `state` any more.
- `replay.publish()` returns a `ReplayPublishOutcome` directly. Replace
  boolean checks with `result.outcome`. A platform throw, including a payload
  serialization failure, returns the original `error` with an uncertain
  delivery result. Only `storage-rejected` permits a local fallback.
- `replay.publishOutcome()` and the `publishOutcome` flag in `features`, both
  new in next.98, are removed. Call `replay.publish()` instead. It returns
  the same outcome.
- Static and prerendered files carry an entity tag computed from their
  content, so unchanged files keep answering `304` across builds.
  `Last-Modified`, `If-Modified-Since` and `If-Unmodified-Since` are off by
  default. Set `staticLastModified: true` to use file dates. After the
  upgrade, clients fetch each mutable file once.
- `connect({ retryDenied: ['INTERNAL_ERROR'] })` retries temporary
  subscription failures up to three times. By default only `RATE_LIMITED`
  retries. Permission denials remain final and every denial reaches `denials`.
- Programmatic subscriptions take effect before the returned promise
  settles when no hook, prefix check or pending grant delays the join.
- Numbered live messages carry their replay generation in JSON and binary
  without a separate handshake. Upgrade clients and servers together.
- CellSnap decodes wide records faster by reusing blank templates for
  repeated 16-to-96-field ASCII layouts in single and grouped updates. The
  wire format is unchanged.
- Cursor and Smooth append short sequences of packed numbers (up to 16
  bytes) directly to the frame without allocating a temporary byte view.
- Smooth reuses active numeric streams across grouped updates that also
  change literal fields, and reuses row stream lookups across consecutive
  repeated numeric groups. Each update still returns its own state object.
  Owner acknowledgements with one changed text field write directly into
  the outgoing frame while keeping a detached baseline value.
- Status-only browser imports omit unused clock helpers, and implicit
  store connections omit five debug notices (overload, revocation, binary
  ingress, permanent closure and dropped sends) that only explicit
  `connect({ debug: true })` or `connectCore({ debug: true })` connections
  can enable.
- [WebSocket cookies](docs/configuration.md#websocket-cookies) are documented:
  `upgrade` and `authenticate` trim only ASCII spaces and horizontal tabs from
  names and values regardless of the SvelteKit or `cookie` version an
  application resolves. SvelteKit 2 apps using `cookie` 0.6.x can override it to
  `^0.7.2` for the same behavior on HTTP routes.
- The [migration guide](./MIGRATION.md#replace-adapter-node) shows how to replace adapter-node for HTTP and when to use a local build for SvelteKit 3.
- The Docs link in the README now opens the setup guide for svelte-adapter-ws.
- The README now recommends svelte-adapter-uws for production until svelte-adapter-ws reaches 0.6.0.
- The test suite discovers Vite server tests and metrics registrations
  from the project files. Server log checks ignore comments and browser
  client entries. The API probe writes a local report.
- Browser builds now check [compressed download limits](docs/client.md#what-a-page-loads)
  for 13 client and plugin imports. The cursor limit covers the initial
  download, including shared chunks. Smooth includes its cell decoder.
- The Smooth decoder checks the minimum size of an update batch with integer
  arithmetic, even when the frame has an odd number of bytes left.
- Public declarations now describe how to suppress external bus echoes
  with `processId` and when a cursor socket clears `wireMismatch`.
- Without a tracing provider, WebSocket hooks now start with a null trace
  context. See the [migration guide](./MIGRATION.md#check-websocket-trace-context)
  for automatic and manual header extraction.
- Each WebSocket message starts a root span linked to its upgrade.
  Cluster workers preserve the context of each publish across both relay
  transports, including explicitly detached publishes. Policy-deferred
  operations keep their registration context, including explicit detachment.
- Custom peers sending `game:1` or `game.fanout:1` frames must use schema
  version 1 and encode exactly `[event, data]` or `[event, data, id]`.
  [Remove extra fields and trailing bytes](./MIGRATION.md#binary-game-messages)
  before upgrading.
- [CRDT authorities](docs/plugins.md) reuse exact duplicate updates up to
  256 KiB. Client and cluster checks stay separate, including for small
  updates that were previously shared between sources.
- The [cluster relay](docs/deployment.md) carries each wire value once in its
  envelope, wakes waiting peers once per group of frames and reassembles
  large frames in one buffer across ring refills.
- Cursor batches reuse coordinate storage.
- Smooth updates and acknowledgements reuse the two words of each
  double-precision value while encoding and decoding. The wire bytes
  stay the same.
- WebSocket handshakes pass connection permits and request IDs separately
  from application data. This avoids switching small user data objects to
  dictionary mode in V8 when a connection limit is set.
- The CRDT update scanner avoids decoding root names twice for duplicate
  inserts without a delete set. Updates with new edits or deletions still
  check every root.
- The CRDT authority reads an update that only deletes directly instead of
  decoding it through Yjs first, as long as no edits wait for a predecessor.
- The CRDT authority recognizes typing without a second scan of writer clocks.
- Each worker keeps at most 64 MiB of static file contents in memory. Files
  over 4 MiB and overflow assets stream from the indexed build directory.
- With `precompress`, the build also writes zstd (`.zst`) files beside the
  Brotli and gzip ones. Static files, rendered pages and API responses answer
  `Content-Encoding: zstd` to clients that prefer it or do not take Brotli.
  This needs Node 22.15 or 24; older versions keep Brotli and gzip.
- SSR compresses eligible dynamic bodies up to 1 MiB. Bodies over 64 KiB, for
  gzip over 8 KiB, use the worker pool. Concurrent readers of a public render share one
  compression job per encoding. Compressed responses preserve an existing
  `Vary: *` or `Accept-Encoding` token without adding duplicates.
- `createTestServer` refuses a `port` that is a non-empty string or `null`.
  Earlier releases passed a decimal string such as `process.env.TEST_PORT`,
  or `null`, to the listener. Pass `Number(process.env.TEST_PORT)`, or omit
  `port` to let the system choose a free port.
- Wire and game broadcasts, JSON batch fallbacks and `sendTo` can reuse
  the complete WebSocket frame for recipients receiving identical bytes.
  Each socket keeps its own delivery order and backpressure limits.
- Connections that negotiate flow control retain a smaller lease record.
  Built-in capability names are reused across sockets while each socket
  keeps its own capability set.
- Idle WebSockets, drain checks, cursor broadcasts, presence grace periods,
  throttles and debounces share timers. In production, `platform.request`
  timeouts of 500 ms or more expire on the first 250 ms tick at or after
  their deadline.
- WebSocket compression skips text below 256 UTF-8 bytes and binary messages
  below 512 bytes. Consecutive plain writes can share a socket flush even
  when the connection negotiated compression.
- The shared diagnostic reader changes attribution for some bare prefixes
  and no longer parses the old `[adapter-ws/...]` forms. See
  [archived logs](MIGRATION.md#preserve-the-source-of-archived-logs).
- Lock, queue and channel error messages no longer contain keys, topic or
  event names, or a validator's own message. Read `err.code` and `err.key`
  on lock and queue errors.
- HTTP/1.0 requests and WebSocket handshakes receive 400 Bad Request.
  Configure proxies and health checks for [HTTP/1.1](MIGRATION.md#check-requests-and-stored-addresses).
  Use a path starting with `/` and exactly one Host header. Invalid request
  lines and missing or duplicate Host headers can fail before request
  metrics run. Node can reject oversized headers with 431. The error body
  depends on which parser rejected the request.
- After an explicit client close, call `connect(options)` to start another
  connection. Reading a store no longer reopens the socket.
- When replacing an in-memory replay buffer on the same runtime, clear the
  retired buffer before accepting new subscriptions. Otherwise clients can
  miss messages after their first reconnect.
- Numbered topic messages include their replay generation even before a
  capability handshake. Unnumbered messages still omit the generation.

- `platform.publish`, `batch` and `deliverReceived` return `true` when the
  topic had a subscriber, also if each one was past its backpressure limit.
  `publishWire` with a per-connection codec and `publishWireBatch` with a
  stateful codec return `true` once they commit. See the
  [migration guide](./MIGRATION.md#check-publish-calls-and-game-messages).

- `replay.publish()` returns a `ReplayPublishOutcome`. Check `result.outcome`
  instead of testing the result as a boolean. The prerelease `publishOutcome()`
  method and feature flag are removed. See the [migration guide](./MIGRATION.md#check-the-replay-publish-result).

- Synchronous binary ingress routes now release their message admission slot in
  the same turn. Queued and asynchronous routes still hold their slot until they settle.
- CRDT channels can send reliable binary updates through a bound ingress.
  Presence now sends field changes in the same binary format to all
  subscribers that support binary presence.
- CellSnap reuses a bounded scratch buffer and writes structured updates
  directly into each frame. Encoded payloads still own their bytes.
- Smooth reuses numeric field order across grouped updates, reads packed
  numbers a word at a time and sends short integer stops in the existing
  stream when that saves bytes. An incomplete group still rolls back.
- The package root exports only the default adapter factory at runtime.
  Public types remain available. Build helpers are now private.
- An in-memory replay requested with a stale epoch ends with `rehydrate`
  and the current epoch. The `onReplay` store keeps its `truncated` signal.
- CI and contributor setup use `npm ci` with committed lockfiles for the
  adapter and its SvelteKit test fixture.
- Smooth `removeWs()` now visits only the entities bound to that socket and
  returns their keys in binding order after a rebind.
- Room publishes share a JSON envelope when a stateful codec's
  `canEncode()` declines the event for every subscriber.

#### Upgrading from 0.0.1

- [TLS](./MIGRATION.md#configure-one-tls-certificate-and-key) loads one
  certificate and key pair. TLS 1.2 requires ECDHE and
  AEAD by default. Check `SSL_CIPHER_POLICY` for legacy clients.
- Startup fails if `TRUSTED_PROXIES` contains only commas or spaces.
  Supply proxy addresses or ranges. Use a string for `envPrefix` and
  [literal mount paths](./MIGRATION.md#check-requests-and-stored-addresses)
  with the same encoding a browser sends.
- [Static paths](./MIGRATION.md#revalidate-static-files-by-content) use
  literal slashes and real directories. Replace encoded slash separators
  and directory aliases in URLs. The adapter streams large files from disk,
  so keep each build intact until its workers exit. Deferred streams and
  dynamic bodies over 1 MiB go out without adapter compression.
- Use booleans for the [WebSocket options](./MIGRATION.md#check-websocket-options-and-hooks)
  `sendPingsAutomatically` and `closeOnBackpressureLimit`. Numeric
  `compression` and `maxBackpressure` have a ceiling of 2147483647. Derive
  `PressureThresholds`, `UpgradeAdmissionOptions` and `WaitingRoomOptions`
  from `WebSocketOptions`. Plugin socket parameters use `WebSocket`.
  Remove boolean returns from `unsubscribe` hooks.
- [CRDT authorities](./MIGRATION.md#check-crdt-limits-before-loading-stored-documents)
  default to 1 MiB and 1024 root types per document. Client updates
  default to at most 256 KiB, 4096 structs and 256 concurrent inserts at
  the same position. Size the limits for stored documents before
  deployment. Cap finite timers at 2147483647 ms.
- [Deploy matching clients and servers](./MIGRATION.md#deploy-matching-clients-and-servers-together).
  The current browser client requires a wire revision in the server welcome.
  Custom subscribe hooks no longer grant presence or cursor snapshots
  on their own. Wait for confirmation of the base subscription.
- [Rate limiter administration](./MIGRATION.md#check-rate-limiter-administration)
  checks keys, tenant IDs and argument counts. Replace `Infinity` and
  `null` ban durations with positive finite milliseconds or omit the duration.
- Client types reject `url` together with `resolveUrl` and require a provider
  for `refreshOnUnauthorized`, as the runtime does. Code that extends, wraps
  or implements `ConnectOptions` may need an
  [edit](./MIGRATION.md#update-typescript-code-that-wraps-connection-options).
- [Publish calls](./MIGRATION.md#check-publish-calls-and-game-messages)
  require string topic and event names and reject functions or symbols
  as JSON data. Omit `onCommit` in place of `null` or `false`. A shared
  `publishWire` can return `false` on an empty topic. Return a `Uint8Array`
  or `null` from wire encoders. Omit a game message's `id` or use a string or
  finite number in place of `null`.
- WebSocket fan-out compresses a shared message of up to 16 KiB once per
  window size instead of once per subscriber, and TLS connections batch
  their frames like plain ones. Compression keeps the caller's async context
  without creating a resource per message.
- With `WS_DEBUG=1`, the subscription diagnostics carry a `topicRef`
  reference in place of the topic name, like the publish debug lines.
- The liveness and readiness probes answer with `Cache-Control: no-store`.
- Empty values for `PROXY_PROTOCOL`, `WS_DEBUG`, `SSL_WATCH`,
  `RESTART_ON_STATE_DIVERGENCE` and `RECONNECT_DISPERSAL_MS` keep their
  defaults, and so does any value the server cannot read. It logs a warning that
  names the variable. Decimal delays such as `12ms` still work. See the
  [upgrade guide](./MIGRATION.md#check-environment-values).

### Fixed

- Vite 5 now respects a plugin's redirect of an already loaded server module
  when it copies the graph's property descriptors to a subclass.
- Vite 5 starts and reloads WebSocket handlers when an earlier plugin
  prevents extensions on the module graph, including through a transparent
  proxy. If server configuration fails, the adapter releases its shared
  hooks before reporting the error. A replaced server cannot reinstall
  them when an earlier configuration read finishes. The
  [development lifecycle](./docs/development-lifecycle.md#module-graph-on-vite-5)
  explains which methods a plugin has to leave configurable.
- A Smooth channel keeps peers that arrive during a live resync and keeps later
  departures removed. The sync roster no longer replaces those newer changes,
  whether the channel rebuilds after `resync()` or resumes on a surviving socket.
- A live Smooth resync now applies the socket's actual receive order: updates
  and removals before the reply yield to its roster, even through an awaited
  RPC reply. Tracking the order leaves application events and sync replies
  unchanged, including their own keys when copied with `Object.assign`.
  A status event with the same fields as an empty RPC roster no longer
  changes which peer updates survive a copy of that roster.
  An older request that answers last no longer changes the order of a
  copied empty roster with a distinct reply header.
  The client builds the interpolation batch in the same pass that decodes
  the roster and leaves out rows superseded by later frames.
  A decoder that starts a fresh sync during refocus no longer loses updates
  for that request. Destroying the channel from the decoder stops the
  current roster and releases the subscription even during its first replay.
  Browser builds that omit Smooth can drop the roster tracking code.
- A cell-batch departure buffered behind a live Smooth sync reply now removes
  a peer first named by that reply or placed in another cell before it.
  A newer placement still protects a peer from a stale departure. Other
  updates in the same batch still reach the channel.
- TypeScript accepts the codec of `createCrdtWireCodec()` in `platform.publishWire` and
  `platform.sendWire` without a non-null assertion. A call with `binary: false`
  returns `null`, and a boolean chosen at runtime still requires a check.
- Firefox recovers from longer outages without repeatedly queuing
  WebSocket handshakes while the server is unreachable. The client
  checks the same origin over HTTP only after a failed handshake, including
  when a full WebSocket URL omits the trailing slash.
  Slow connection refusals on Windows no longer trigger a WebSocket
  attempt on every HTTP timeout. When Firefox reports that the page
  blocks the check or the browser lacks the HTTP APIs it needs, the
  client continues with ordinary WebSocket retries. Other browsers skip
  the reachability checks without repeating browser detection on each retry.
- `platform.grantPublish` returns `false` and binds nothing for a topic that
  `platform.subscribe` refuses as `INVALID_TOPIC`. A `game` frame of such a
  client is answered with `game-denied`; it could close the connection.
- `platform.requestTopic` resolves at `timeoutMs` with the replies that have
  arrived. A silent subscriber could hold them back for up to 250 ms more.
- `sample()`, `stats()` and `shoot()` of a smooth channel leave the drawn motion
  unchanged between paints, and a `resync()` finishes as a full rebuild when the
  page is hidden and shown before the reply arrives.
- A connection that has closed in `runSim` no longer makes room for one more
  reader under a delivery ceiling.
- The `drain` hook runs right after the drain event instead of inside it. It no
  longer runs for a connection that closed in between.
- A worker that is shutting down refuses cluster relays once its relay is closed.
  Without the relay ring it used to queue them and schedule another flush.
- A smooth channel whose join was refused or lost asks again on its own with
  growing pauses. A viewer without input used to see an empty room until the
  next reconnect. `FORBIDDEN` and `UNAUTHENTICATED` are not repeated.
- `onReplay()` fills the gap of
  [every reconnect](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#reconnects),
  or emits `truncated`. After its first replay it used to lose what was
  published while the connection was down. A `.scan()` that is released and
  read again continues after its last message instead of adding everything again.
- `withLock()` rejects a `maxWaitMs` above 2147483647, and `deliverWebhook()` sends
  nothing with a `timeoutMs` or `callbackTimeoutMs` outside 1 to 2147483647 and
  says so in the outcome. These values, `Infinity` among them, ran out after 1 ms.
- `deliverWebhook()` refuses an idempotency key with a character no HTTP header can
  carry before it sends anything. Such a key used up the retries and could open the
  circuit breaker of a healthy endpoint.
- The in-memory replay buffer keeps the JSON form of published data. It kept a
  copy of the object, which sent recovering clients the fields that a class
  instance leaves out in `toJSON()`. `since()` and `read()` now return this form
  as well, so a `Date` is its ISO string.
- `platform.deliverReceivedBatch` sends each subscriber one frame with its own topics on
  the built server too. As soon as two subscribers had different topics, or one could read
  no batches, everybody got single events.
- A batch frame over 256 KiB is named in the log, at most once a minute.
- Builds without the Vite plugin read `.env` files again when Vite 5 is only
  installed in the application, as in a strict pnpm install.
- An error that escapes the answer to a page request is reported as the assertion
  `ssr.request-escaped` and closes the connection. It was answered with 500 and not named.
- On Node 26 a stopping server answers a visitor who connected just before. Node 26 also
  closes connections that have not sent their first request yet.
- `crud()` no longer loses rows when its starting data has an empty slot, `null` or
  `undefined` in it, and an `updated` event without a key leaves such a slot alone.
- A cursor tracker with `viewport` or `backpressure` that is no longer used leaves nothing
  behind. Without `CLUSTER_WORKERS` each one left a small entry until the process ended.
- `SIGTERM` and `SIGINT` stop a server while the `init` hook of `hooks.ws` never finishes. It
  used to stay until it was killed, a cluster until `SHUTDOWN_TIMEOUT`. Now `init` gets up to
  5 seconds, then the server stops with exit code 0 and leaves out the `shutdown` and `dispose`
  hooks. A migration in `init` can ask for more time. See
  [a stop while `init` runs](./docs/deployment.md#a-stop-while-init-runs).
- A page that shows cursors or members only after the server has put it in the room with
  `cursors.attach` or `presence.join` sees the people at once. It saw nobody for up to
  30 seconds. `platform.checkSubscribe` takes the channel of a plugin as `tap`.
- A build no longer stops at `node:sqlite`, `node:sea` and `node:test`, or when a package in
  `devDependencies` names an optional package that is not installed. It warns about the
  second and goes on.
- An app with `src/instrumentation.server.js` builds on SvelteKit 3. The build stopped with
  `adapter_instrumentation_file_missing`.
- A graceful stop waits for the rest of an answer that the socket has not taken yet. A
  visitor on a slow line got files and pages cut off.
- A page still open on 0.5 gets the cursor list and the presence list again when it reconnects
  to a 0.6 server that accepts its subscribe to the topic. It asks before it subscribes and
  got no answer, so every person was there with an old cursor and a new one.
- The startup messages about certificate paths and `SSL_CIPHER_POLICY` repeat no value
  that could be a part of a key.
- A subscribe that arrives in one packet with the close frame of the client is still
  answered, and the `close` hook finds its topic.
- Saving a file shortly after the Vite dev server has started no longer leaves every route
  without an answer, or with a 500 on Vite 5, until the next restart.
- The `cursor(topic)` and `presence(topic)` lists of a page go on when its last `on(topic)`
  closes. They used to stand still until the page was loaded again.
- `minMove` also counts `z`, and a change of `yaw` or `pitch` by 0.01 radians. With it, a
  cursor frame for which `position()` returns `undefined` goes to everybody, as with `null`.
- An `onCommit` of `platform.publish()` that returns a rejected promise is reported. It
  ended the process.
- `ws.end()` ends the TCP connection right behind the close frame, without waiting for the
  answer of the client.
- The next message of a connection waits until an async `message` hook has gone through the
  promises that are already settled, and does not reach the hook when that one failed.
- In a `close` hook `platform.forEachSubscriber()` still visits the connection that leaves.
- `ws.publish()` returns `false` and sends nothing until its connection has been on a topic.
- `ws.cork()` and `ws.getRemoteAddress()` throw once the close hook of the connection has
  returned, as the other methods of a closed connection do.
- A connection whose first frame cannot be sent closes with code 1011 and is reported.
- A client that hangs up while its accepted upgrade waits for its turn gives its place back.
- Sending a value again that did not fit no longer counts as a skipped event.
- A refused request that declares a body of more than 8 MB is answered and closed at once.
  The server went on reading the body for up to ten seconds.
- With tracing, a page that is not prerendered has one server span instead of two.
- `platform.observeDelivery()`: an observer that removes itself while it is asked hears
  that the event went out.
- `platform.subscribe()` joins at once when no hook has to be asked, so a value published
  right after the call reaches the connection.
- A failing `resume` hook tells the client which topics it could not catch up, so the page
  loads them again. It looked like a session without a gap.
- Restarting the sequence of other topics no longer changes the epoch of a topic that a
  connection holds.
- A binary value whose codec changes its `schemaVersion` while it encodes is sent with the
  version that belongs to it.
- Startup messages name each setting with the configured `envPrefix`.
- `postureExport` no longer deletes a file or link that is already at its path. Only a
  socket that no process serves any more is replaced. When another server listens there,
  the new one leaves it alone and takes the path over once that server stops.
- The client no longer reconnects without a pause when `maxReconnectInterval` or the delay
  a draining server asked for is above 24.8 days, the longest a browser timer can wait. It
  now waits that long.
- The canvas fallback of the cursor plugin no longer fills the cursor list again when the
  `viewport` getter took the canvas down, and a cursor worker sends its first viewport at
  once.
- With no reconnect attempt left, `failure` keeps the reason of a server that has just
  closed the connection, for example code 4401. When the network or the tab came back
  before the close event, it said `EXHAUSTED` without a code.
- `decodeBinary` of a smooth channel with cells is no longer called for the last entity of a
  frame that has bytes left over. Such a frame was already dropped afterwards.
- CRDT documents whose store keeps failing no longer fill the memory. A minute after the
  last visitor left they take [a 128th of the heap limit](./docs/plugins.md#crdt-documents-replicas-sync-persistence)
  at most, past that the largest are dropped and reported. They also no longer keep a
  process alive that has nothing else to do. A store that never answers needs a timeout
  of its own.
- A CRDT document that is edited while its store hangs no longer queues a full copy for
  each save, about 1 GB an hour for a document of 0.9 MB. Only the newest state waits.
- `persistNow()` of `createCrdtAuthority` lists a topic in `dirty` while a newer write of
  it is under way. It answered `ok: true` without the newest edits.
- With `CLUSTER_WORKERS`, cursor moves reach the viewers on every worker also when
  somebody reports a visible part, or with `backpressure`. They used to reach only
  those on the mover's own worker, and everybody else kept the old position.
- Somebody who opens a page no longer sees a cursor jump back for a moment. The
  first positions could be newer than the ones the server sent next.
- A download over HTTPS is no longer cut off when one large chunk of it takes the
  client more than a minute, as long as the client keeps reading.
- `ws.close()` runs the `close` hook before it returns, as `ws.end()` does. The
  platform still counted the connection until the socket had gone.
- The `drain` hook no longer runs for a connection that a value sent just before
  has closed.
- The warning about clients that share the address of a proxy also comes when
  `upgradeAdmission.maxConnectionsPerIp` refuses, and names the option that did.
- Taking a refused certificate back ends the degraded state of the reload.
- The `open_fds` metric turns to `NaN` when the descriptors cannot be counted. It
  kept the last value, and hid that the process had run out of them.
- An upload that takes longer than five minutes is no longer cut off with `408`.
  A connection that sends less than 16 KiB a second for ten seconds is still closed,
  also when nobody reads the body: on a `GET`, or behind a redirect or a refusal.
  [Request body limits](./docs/configuration.md#request-body-limits) names the pace.
- A response waits up to 60 seconds for a client that has stopped reading, instead
  of 30. Slow lines that report no progress for a while keep their download.
- Header values of a `Response` go out with the bytes they hold. A proxied answer
  with UTF-8 text in a header, such as a file name, left with that text encoded
  twice. Cookies set through `cookies.set()` are text and are still encoded.
- A client learns which topic numbers the server has retired when a plugin or
  `trackedUnsubscribe` ends a subscription, so a long session no longer keeps them.
- `platform.publishBatched` reads the `data` of an entry when it serializes that
  entry, so a getter may hand out the same object for each of them.
- A message that arrives together with a `subscribe` finds the subscription in
  place. The bundled client sends both in one go on every connect.
- A page still open from 0.5 no longer shows a gap notice as data. After a short interruption
  of Redis a flag turned into an object and a list got a foreign row, until the page was
  loaded again. A client of your own that sends a `hello` now has to list
  `relay.resync:1` in it to get these [notices](./docs/source-gaps.md#pages-from-before-an-upgrade).
- A request head may have 16 KB instead of 4 KB, as in Node. A login that splits its
  session over two cookies used to lock the signed-in visitor out with a `431`.
  [`--max-http-header-size`](./docs/configuration.md#request-head-size) sets another limit,
  and so does `UWS_HTTP_MAX_HEADERS_SIZE`, which was ignored.
- A cookie or header with a character above U+00FF, such as a euro sign, no longer
  makes a page answer 400. The app reads the cookie as the page wrote it.
- A renewed certificate is served without a restart when its key arrives later in
  another folder, or when `SSL_CERT` is a link into one. The files are compared
  once a minute, also when the directory cannot be watched.
- `platform.introspect()` includes `versions` and `diagnostics`, as the types and
  `createTestServer` already did.
- `platform.forEachSubscriber` passes an error of its callback on instead of
  swallowing it.

- A page that unsubscribes from a topic no longer ends a join that the server made with
  `ws.subscribe(topic)`. Without a `subscribe` hook the page got no events of that topic
  any more until it connected again. End it with `ws.unsubscribe` or `platform.unsubscribe`,
  see the
  [migration guide](./MIGRATION.md).
  A join your `subscribe` or `subscribeBatch` hook makes for its topic still ends with the page.
- A CRDT document that stays open for long no longer counts bytes toward
  `maxDocumentBytes` that are not in its stored form. Edits that fit were refused.
- An open CRDT document no longer sends all its deletions both ways with every background
  sync. For a rich text after 5,000 edits that is 234 bytes instead of 11 KB, every 30
  seconds and for each tab.
- A replay buffer whose first row was sent before the publish threw no longer gives a later
  row the same epoch and number, when another row was published during that call. A client
  with the first row was told that it had everything. The same holds when the buffer
  publishes through a wrapper that copies the data or renames the topic, after a page load
  has read the epoch, and a cleared topic of such a wrapper is no longer called complete.
  The server moves a cleared topic of such a wrapper to a new epoch when more than 4,096
  others were cleared after it and no client is subscribed to it.
- `createRateLimit` no longer refuses or bans clients that stay below the limit. Short
  windows could last up to a second too long: 10 messages per second banned a client that
  sent 8. Outside a ban `resetMs` is never above `interval`.
- Smoothed entities and cursors are no longer drawn later after a pause in which nobody
  moved. The pause used to count as an interval between two updates.
- A WebTransport server that accepts the stream and never sends `welcome` now gets
  a close record with code `1002` after ten seconds, and the client connects again.
  It used to see the session end after 15 seconds, without a code.
- `ws.end(code, reason)` with bytes whose `ArrayBuffer` was transferred away closes
  with the code alone. It threw and left the connection open.
- Topics, events and coalescing keys that begin with U+FEFF keep it on the way to the
  other workers, so their subscribers there get the message.
- Binary presence frames with bytes after the last roster are dropped, like those
  of the other plugins.
- A smooth channel draws the others as late for a user who moves as for one who only
  watches: twice the interval between position updates. Acknowledgements of the user's own
  commands used to count as well and shortened the delay to 32 ms, which made the others
  jump. Set `interpolationMs` to choose a shorter delay.
- The client guide shows how to type a topic, as in `on<Todo>('todos')`. Two of its first
  examples fail in a strict TypeScript component.
- A caret stored with `anchorRange(5, 5)` of a collaborative text stays a caret when others
  type there. It came back as a selection of their text. Offsets given backwards resolve
  like the same range forwards.
- An `async` callback that rejects no longer ends the server process: `onCommit` of every
  publish method, `onPressure` and `onPublishRate`, the groups callbacks, `onEvict` of the
  rate limiter and the smooth authority, `onDrop` of the queue and `onError` of the CRDT
  authority. It is reported or counted like a throw. So is one from `attribution` or from
  the filter of `sendTo` or `adviseReconnect`, which must be synchronous. `runSimSwarm()`
  waits for `onResult`.
- A client that asks for a topic while `platform.subscribe(ws, topic)` still waits for a
  subscribe hook gets the outcome of that call. It was refused with `FORBIDDEN` for good,
  so a page behind an `upgrade` hook could miss a topic granted in `open`. A presence or
  cursor snapshot request waits the same way.
- `vite dev` handles an application message before an unsubscribe that was sent after it,
  as the built server does.
- `latest()`, the `.scan()` of a whole topic and of `onReplay()`, and `once(topic)` leave
  out source-gap notices. After a short Redis interruption a chat list showed an empty
  row. A reducer on a 0.6 prerelease that read `event.sourceGap` moves that to `on(topic)`.
- `runSim()` with one worker gives the same frames for the same seed on every run in one
  process, also when the handler publishes through a replay buffer. The second run found
  the topic used by the first and sent other frames.
- After `platform.bumpTopicEpoch()`, a replay buffer that publishes through a wrapper
  with only `publish` agrees with the server again at the next publish, as it does
  through the platform. Later subscribers of the topic were sent to a full reload.
- After a `publish` wrapper given to `replay.publish()` has thrown, the buffer and the
  server name the same new epoch. Clients that subscribed later were sent to a full
  reload until the topic was cleared.
- When the in-memory session store is over `maxEntries`, it evicts the session that went
  unused longest. It evicted the oldest one, also while its user was active. `drain()`
  of the queue plugin works without its object, as in `const { drain } = queue`.
- A message on a topic that the replay buffer had dropped past `maxTopics` no longer makes
  every page showing the topic load its whole list again. The topic
  [keeps its number and epoch](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#more-topics-than-maxtopics) for 24 hours and
  goes on from there. Only a client that missed a message loads again. A topic numbered with
  `{ seq }` refuses lower numbers during that time. The buffer warns once when dropped topics
  keep getting messages, because `maxTopics` is then too small.
- `replay.since(topic, seq, epoch)` answers `null` when the buffer has lost a message after
  `seq`, also because the topic had more than `size` messages. It returned the rest without
  a sign. Without an epoch it answers as before.
- With `createTestServer`, replay recovery works on every server of a test file. From
  the second one on, a client lost its first recovery when a server before it had
  used the topic with another buffer.
- Tracing shows failures. A span whose operation threw and an HTTP span with a 5xx
  answer get the error status, and HTTP spans carry `http.response.status_code`. A
  page request no longer writes a second, empty `adapter.http.prerendered` span. The
  [OpenTelemetry recipe](./docs/configuration.md#tracing)
  links messages to their connection.
- A container that runs `node build` as its first process with `CLUSTER_WORKERS` is
  restarted when a worker hangs or has used up its restarts. The server could not
  kill itself there and went on with connections that hang. See
  [process 1 of a container](./docs/deployment.md#process-1-of-a-container).
- With three or more workers, or after a worker has ended, the `_sum` values and
  fractional counters of `platform.metricsSnapshot()` no longer fall by a rounding
  error, which Prometheus read as a restart and showed as a peak.
- A page that catches up through the `resume` hook no longer gets the same messages
  again at the next interruption, and no longer loses messages later on. The client
  counts replayed messages once the server has answered. A `subscribed` answer may
  leave out its epoch.
- A client no longer misses events after a reconnect when two replay buffers of one
  topic publish at the same time and one of them could not move the platform to a
  new epoch, or when they come from two copies of the package in one process.
- A client that stopped reading for a moment and missed events is told so once it
  reads again, with a `__realtime.gap` notice for each of its topics. Its page
  kept the old rows until they changed again. See
  [slow clients](./docs/source-gaps.md#events-skipped-for-a-slow-client).
- `platform.request` and `platform.requestTopic` wait for the answers with a
  `timeoutMs` above 2147483647 in `createTestServer` and `vite dev`. They timed
  out at once. `Infinity` now waits on the built server as well.
- `ws.isSubscribed()` and `ws.getTopics()` throw in the `close` hook on every
  server and say to read `ctx.subscriptions`. In development `getTopics()`
  answered there, and in `runSim` both answered as if the connection had left
  every topic.
- `platform.grantPublish` returns `false` and counts in `platform.closedWsAborts`
  when the connection has closed or is closing, as documented. It used to return
  `true` and bind the room to nobody.
- An `open` or `message` hook that freezes `ws.getUserData()`
  gets its connection closed with 1011 and an error that names the cause. It
  used to end the process when that connection closed. Shared topic ids are
  released in any case.
- A `shared: true` codec registered for the prefix of another one no longer
  sends its frames to clients that asked for the earlier capability. A topic
  with readers stays with their codec, and other capabilities get JSON there.
- A delivery policy on the built server sees a `JSON.rawJSON()` value inside a
  payload as the value the client reads, no longer as `{ rawJSON: '...' }`.
- Static files with 31 more endings are sent with their own type instead of
  `application/octet-stream`, among them `.mov`, `.m4a`, `.mpg`, `.jxl`, `.rss`,
  `.atom`, `.geojson`, `.gpx`, `.tsv` and `.log`. A link to a
  log or an audio file opens it now; browsers used to download it.
- The 500 for a `Response` that was already sent or read now carries
  `X-Request-ID` and is reported as `runtime.ssr.failed`, like other failures.
- The build error for a `staticHeaders` value with a character above U+00FF, such
  as the euro sign, names that character instead of control characters.
- A route's response with a `Content-Range` in bytes is no longer compressed,
  whatever its status, so the range still counts the bytes that are sent.
- A WebSocket upgrade that arrives while the `shutdown` hook runs, or is still
  waiting for the `upgrade` hook then, now gets `503` with a varying
  `Retry-After`. The server used to open it and close it again with 1001.
  `upgrade_rejected_total` counts these under the new reason `shutdown`.
- A certificate or key that is replaced by a named pipe while the server runs no longer
  stops the server. It keeps the old certificate and logs one warning until regular
  files are back.
- A renewed TLS certificate is served within about a minute when its key arrives
  later in another folder, when `SSL_CERT` or `SSL_KEY` is a link into another
  folder, and when the folder cannot be watched. The server used to keep the old
  certificate until a restart.
- Stack traces of a deployed build name the files and lines of the app. They
  used to end at intermediate files that exist only where the app was built.
  The maps in the build now contain the source text of your server code. Do not
  serve or publish the build folder. See
  stack traces.
- `status` reports `disconnected` again when a page wakes while its socket is still
  closing. It went straight from `open` to `connecting`.
- The WebTransport client announces `liveness:1` like the WebSocket client. A page
  on which nothing happens no longer reconnects every three minutes, and clock sync
  works there. PROTOCOL.md 15.4 now recommends it.
- The auth preflight retries after 407, 408 and 425, which stopped the client for
  good, and waits for `Retry-After` on every status it retries. Up to a quarter of
  that time is added at random, so that clients do not return all at once.
- A dead connection is noticed in time after the computer's clock was set back, and
  the `maxAge` of `crud()`, `lookup()` and `presence()` no longer depends on it.
- On a page that shows cursors only with `cursor(topic, { canvas })`, other users see
  the user's own `move()`. In worker mode the server used to drop every one.
- An event published while an async `resume` hook runs reaches the client also when
  server code subscribes the connection to the topic in the meantime.
- `onReplay()` delivers a message that is published while the server's replay runs,
  and emits `truncated` when its last message came from `platform.publish()`, which
  numbers apart from the buffer. Custom handlers pass `msg.event` as the last argument.
- The WebTransport client sends `hello` as soon as its stream is open. It used to
  wait for `welcome`, which never came where the browser announces a stream only
  with its first data, as Safari does. PROTOCOL.md 15.3 now requires it.
- `cursors.hooks.message()` takes a parsed frame in `data`, as the presence hook does.
  It used to drop it without a word.
- A user who leaves a page while the WebSocket stays open takes their cursor along,
  and the page's cursor and presence traffic ends a second after the last reader of
  the topic is gone. `cursors.detach()` removes the cursor too, and
  `cursors.remove()` takes a topic.
- A canvas cursor follows `connect().close()` and the next `connect()`. Its worker
  used to keep a socket open as the user who had signed out.
- A client reply above 8191 bytes rejects `platform.request()` at once with its size
  and the limit. The request used to wait for its timeout.
- The browser client no longer drops a message above 1 MiB in silence. The console
  names size and topic and the new `oversized` store reports it. The server logs
  `wire.message.oversized`.
- `group()` from `plugins/groups/client` joins its group and leaves it with the
  last reader. A group that server code joined stays joined. `group.join()` with
  another role changes the member's role, `trackedSubscribe()` takes a `platform`.
- The development dashboard no longer shows zeros for publish rate, memory,
  backpressure, dropped frames and egress, or a "no pressure" badge. Only the
  built server measures these, as `platform.pressure`, and the page says so.
- `vite build --watch` on SvelteKit 2 no longer stops at the first rebuild.
- The Vite dev server reads `websocket.authorizeWireSubscribe` from the adapter
  options. An app that set it only there developed without the subscription
  check its build enforces, and was told to set the option it had set. A
  different value on `uws()` still wins in development and prints a warning.
  `true` or `'strict'` on `uws()` alone prints one too, because the build does
  not read it.
- A route that returns a `Response` whose body was already sent or read now
  answers `500` with the "already read" message. One kept from an earlier
  request used to answer an empty `200`, and one the route had started to read
  itself sent only the rest. A `Response` without content can still be returned
  any number of times.
- `SSL_CERT` and `SSL_KEY` can name a pipe again, as with shell process
  substitution. The startup check used to read the pipe empty. A named pipe
  made with `mkfifo` stops the start with an error instead of hanging it.
- A middleware that calls `next()` without awaiting it no longer makes
  `pipeline.run()` answer `null` while a later one is still working, and an error
  in a later one rejects `run()` instead of ending the process. A `next()` called
  after its middleware has ended no longer runs the rest of the chain.
- Under `vite dev` the socket in a hook and `platform.subscribers()` answer as in
  production. In the `close` hook the leaving connection is no longer counted,
  `ws.publish()` does nothing before the first subscription, and the methods of a
  closed socket throw, except `end()` and `close()`.
- Under `vite dev` a message that arrives together with a `subscribe` no longer
  runs its hook before the subscription exists.
- The `upgrade` hook gets `traceContext` under `vite dev` and `createTestServer`
  too, `null` without one. An `upgrade` that returns `remoteAddress: undefined`
  keeps the client address under `vite dev`.
- A runtime set with `setRuntimeEnv` also drives the chaos mode, the warmup deadline
  and the animation frames of the cursor and smooth clients.
- `vite dev` and `createTestServer` print the error a WebSocket hook threw, with its
  stack, after the error ID. A failed delayed publish of `throttle()` or
  `debounce()` gives a sink the name, code and message of the error.
- A WebSocket handler whose import creates a file and then throws is no longer
  imported without end under `vite dev`.
- With Vite 8, a file saved while only an HTTP route was importing it no longer
  leaves the WebSocket handler on the old revision under `vite dev`.
- On SvelteKit 2, a WebSocket handler that is deleted and created again under
  `vite dev` no longer comes back with its old code when HMR is off or a plugin
  has a slow `hotUpdate` hook.
- `adapter({ out })` refuses `src`, `static`, `.git`, `node_modules` and
  `.svelte-kit` instead of clearing them. On a Windows drive without a native
  `realpath`, such as some RAM disks, a second build no longer stops with `EISDIR`.
- A `hooks.ws` file bundled without the Vite plugin gets the names from `$env/*`
  that a route gets when `kit.env.privatePrefix` is set. It got every other name
  as well.
- Saving a file while the Vite dev server loads the WebSocket handler for the
  first time no longer leaves HTTP routes and a framework that had already
  imported the module on two instances of the same modules. On Vite 6 this also
  happened when a plugin invalidated a module and imported it right away.
- Sent cursor positions are freed by the next small garbage collection. A topic
  with few movers used to keep nearly all of them until a major one.
- With `viewport` or `backpressure`, somebody who leaves while positions are being
  sent, for example because a delivery callback ends the connection, no longer
  stays on the screen of some viewers. With `topicThrottle: 0`, a move that such a
  callback makes goes through viewport culling and the buffer limit too, after the
  move that caused it. It used to go to everybody at once.
- `driftMeanMs` and `driftMaxMs` of `cursors.stats()` say how late the flush timer
  runs. They used to count every pause between two moves as well, so a quiet
  board looked like an overloaded server.
- `minMove` filters a trembling hand on screens of 60 Hz and less too. Nearly every
  one of its moves used to go out there. After a longer trembling, the place
  where it rests goes out after 100 ms of quiet, or twice `throttle` if that is more.
- With `minMove`, a cursor that returns to the same position after a frame without
  coordinates is sent again once it rests. Observers used to keep the old frame.
- One user whose presence `select` returned a BigInt or a cycle no longer blocks
  everybody else's joins, diffs and heartbeats. Only [that join is refused](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#presence),
  with a `TypeError` that names the field.
- A room refused with `RATE_LIMITED` on a connection's last subscription no longer
  leaves the user in the presence roster. The `unsubscribe` hook now runs for a
  topic that the subscribe hook admitted and the adapter refused for capacity.
- A flow-control window refused because an `authorizeDelivery` policy holds
  frames is sent again once there is room for it, also while new frames keep
  arriving. Without a drain event the client could keep its queued sends
  indefinitely. The Vite dev server now also sends a window again that a full
  socket refused.
  The same holds for a window refused while only the answers to pings filled the
  socket, on the built server and in `createTestServer`.
- A smooth channel that comes back from a hidden tab drops the entities that are no
  longer in the room or in range. They used to stay on screen when their
  removal had been lost.
- `frame.changed` of a smooth channel stays `true` while entities are moving, also
  after a frame whose `forEachRemote()` was left out. It turned `false`, and
  the entities stood still until the next message.
- `cursor(topic, { canvas })` takes over changed options such as `hideSelf`,
  `smooth`, `maxAge` and `mainThreadFeed` on the next mount. They used to be
  ignored until the canvas element was replaced. It warns when it cannot.
- With `viewport` or `backpressure`, a cursor plugin viewer no longer [keeps
  cursors where nobody is](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#cutting-cursor-volume-opt-in-reducers).
  It gets the first position of somebody who leaves its visible part, and after
  scrolling, or once its full buffer is free, the last positions it missed.
- Canvas cursors are drawn on the main thread when the render worker cannot
  start, for example with the app's files on a CDN (`kit.paths.assets`) or a
  strict `worker-src`. The canvas used to stay blank. With `rendering: 'worker'`
  it is an error that names the reason.
- The render worker of a canvas cursor ends once its canvas has left the page
  and is garbage collected. Every visit to such a page used to leave one
  paused worker behind until the tab was closed.
- The `egress` byte ceilings charge `publishWire` with a codec for the frames
  each reader is sent, JSON or binary.
- Clients joined with `ws.subscribe` now count against the `egress` ceilings of
  the built server, as they did in `createTestServer` and `vite dev`.
- `ws.end()` and `ws.close()` do nothing on a connection that has already closed.
  They threw, and from a timer that ended the server process.
- Events from `platform.topic(name)` go through a `platform.publish` that a
  library replaced, so they also run effects and reach a Redis bus.
- With several workers, `publishBatched` no longer overtakes a `publish`,
  `batch` or `relayCoalesced` made before it. Clients on the other workers kept
  the older value.
- The relay keeps its `setImmediate` referenced so a quiet worker flushes events
  published from a timer or an immediate callback. Those events used to wait
  up to a second for the next timer.
- A custom codec with a `schemaVersion` outside 0 through 127 is refused with a
  `RangeError`. Its frames reached the client decoder as another version, 128
  as 0. [Pick a free number](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/plugins.md#binary-wire-mode-1) for both sides.
- A connection that leaves a topic gets nothing more that `authorizeDelivery`
  was still holding for it, also from a grouped delivery. See
  [the delivery policy](./docs/plugins.md#delivery-authorization).
- A stateful codec that fails to encode for one connection no longer ends
  `publishWire` or `publishWireBatch` for the connections after it and for the
  other workers. That connection gets JSON, as it does for a relayed message.
- A connection that falls back to JSON for a codec now also gets JSON on the
  `shared` topics it was already reading in binary.
- Replay buffers track delivered generations on the epoch authority until a
  topic is cleared, forgotten or collected, keeping live topics and cold
  subscribers aligned with the platform epoch across sustained topic churn
  while rejecting old cursors after replacement.
- Coalesced relay refusals now count under `lane="coalesced"` of
  `relay_frame_refused_total`, no longer under `lane="publish"`.
  A refused frame does not establish local subscriber delivery.
- The [proxy configurations](./docs/proxies.md) keep forms that arrive while the app
  hangs for some seconds, and nginx and Apache no longer answer 502 for a page with
  a long `Link` header.
- The proxy page has configurations for [several servers](./docs/proxies.md#several-servers)
  behind nginx, HAProxy, Caddy or Traefik. The site stays up while you restart one
  server after the other. Behind nginx a form can still get lost in rare cases.
- With several servers in one process, `replay.publish()` through a bound or
  forwarding `publish` takes the epoch of the server that receives the row. It took
  the epoch of the newest one, so clients of the others missed the replay.
- When the `resume` hook throws, for example because its store is away, the
  client gets `truncated` for each topic it asked for and can load it again. It
  used to be subscribed as if it had missed nothing.
- `crud()` replaces a row when a `created` event repeats its key, so a list no
  longer holds it twice. `crud()`, `lookup()` and `latest()` with starting data,
  and `count()`, no longer apply [an event from before their first read](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/client.md#the-topics-last-event),
  and no store applies the topic's last event twice.
- `platform.checkSubscribe(ws, topic, { requireGrant: true })` answers
  `FORBIDDEN` for a socket that has closed, before the `subscribe` hook runs
  and again after it, and counts it in `platform.closedWsAborts`. A closed
  socket that had held the topic was still allowed.
- The CRDT authority accepts every update `Y.UndoManager` emits. It refused
  some that restore list items or several values of one map key, and then held
  back every later edit of that editor.
- A socket excluded from `publishWire` or `publishWireBatch` also skips that
  event during resume. Per-entry exclusions override the batch default.
- A room revoked at the moment its presence or cursor snapshot request was allowed no
  longer leaves the presence channel open, nor sends the cursor list.
- `denials` and the browser console no longer report the refusal of a subscribe that
  the page released before the answer came. A visitor who left a room and came back
  while the first request still waited was shown an error, although they got in.
- A `subscribe` hook may call `cursors.attach()` for the topic it is deciding.
  `attach` runs that hook to check the topic, so the hook ran itself about 2,000
  times for one subscribe, filled the log and refused the topic with
  `INTERNAL_ERROR`. It now runs once for the subscribe and once for the check.
- The members of a group no longer keep an entry for a visitor who left while the
  `subscribe` hook still waited, or whose connection may hold no further topic.
- Server modules bundled without the Vite plugin read `$env/static/*` from
  `kit.env.dir`. They always used the working directory.
- Text such as `"false"` now fails validation for `precompress` and
  `websocket` instead of turning them on. Every other value keeps its
  meaning: `null`, `''` and `0` are off, `1` and `"true"` are on. Refusals of
  adapter options describe the rejected value without printing it.
- `uws({ devSkipOriginCheck: 'false' })` now fails at startup. Any value other
  than `true` or `false` was read by truthiness, so this string switched the
  development Origin and Host checks off.
- WebSocket option validation requires booleans for `allowSystemTopicSubscribe`,
  `allowNonAsciiTopics`, `authPathRequireOrigin`,
  `compressCredentialedResponses`, `unsafeSameOriginWithoutHostPin` and
  `adminAuthAcknowledged` across the build, the `uws()` Vite plugin and
  `createTestServer`. A string such as `'true'` was ignored without a message;
  convert environment variables to booleans first.
- A read-only CRDT mount now restores the server snapshot after a rejected
  optimistic edit, including nested values and deletions. A later write
  grant cannot upload edits made while the mount was read-only.
- Writing one map key of a shared document again and again, as dragging a card
  does, no longer copies the document on the server from the tenth write on.
- A `Transfer-Encoding` in `staticHeaders` no longer reaches static responses.
  It went out next to `Content-Length`, and clients such as `fetch` refused
  the reply. The build now logs a warning and ignores it.
- The build refuses a `Map`, `Headers`, `Set` or class instance as
  [`staticHeaders`](docs/configuration.md#static-response-headers). It used
  to accept a `Map` or `Headers` and serve none of its headers. Convert one
  with `Object.fromEntries()`.
- After a registry replacement, the old built-in registry refuses new
  counters, gauges and histograms. Read `platform.metrics` again to register
  them on the active registry. The built-in registry also reserves the
  `_bucket`, `_count` and `_sum` sample names of adapter histograms.
- Closing a client while a subscribe, batch subscribe or resume hook is pending
  now stops later recovery, subscription and acknowledgement work in production,
  `vite dev` and `createTestServer`.
- Cursor updates continue after a scheduled move fails.
- Cursor updates made while another cursor frame is being published are no
  longer dropped by `topicThrottle`, and `minMove` compares with the newest
  position that was sent, also when a send fails.
- Throttle and debounce now report failed deferred publishes once per update
  through the operational event sink.
- The build, Vite plugin and test server now reject idle timeouts outside
  the supported range. Use 0 to disable the timer or 8 to 960 whole seconds.
- Invalid mount paths and overlapping routes now produce diagnostics
  that name the options and explain the rule without printing the paths.
- The export check now detects added, removed and changed socket methods.
- [Windows test runs](CONTRIBUTING.md) default to at most three workers to
  limit contention when starting servers.
- Vite gives replacement WebSocket handlers a fresh platform. Editing
  `hooks.ws` no longer leaves RPCs blocked by an earlier shutdown.
  Cleanup registered while the module loads belongs to that instance.
- Vite now loads a newly created `src/hooks.ws` file, picks the next
  candidate when you delete one, and serves new code when you recreate
  it. Removing an explicitly configured file refuses upgrades and
  authentication until the file returns.
- Vite development now resolves SvelteKit aliases in `websocket.metrics`
  just as [production builds](docs/configuration.md#building-server-modules)
  do. A configured registry could previously fail to load in development.
- A SvelteKit 3 server module that imports from `$app/env` without the
  Vite plugin now reports the module, import and required `uws()` plugin.
  Setup hints show the [full Vite configuration](docs/configuration.md#building-server-modules).
- A hook can read `event.platform?.requestId` during prerendering and
  preview, including [builds without the Vite plugin](docs/configuration.md#building-server-modules).
  When no development server provides a platform, the adapter returns
  `undefined` instead of throwing on property access.
- The waiting-room gauge now describes repeated polls. Relay refusal metrics
  count coalesced values separately. The warning no longer claims local
  delivery for coalesced values.
- Batched delivery checks only the topics in the publish and shares frames
  across matching recipients, including compressed messages. A subscription
  change during serialization or another send keeps the remaining events
  on their own topics.
- A `welcome` with an extra `topic` still gets a wire revision check on
  both the main and cursor sockets. Late incompatible cursor welcomes
  preserve retry backoff. A matching cursor welcome restores the tab's
  ability to [reload after the cooldown](./docs/client.md#wire-revisions).
- A frozen page releases its connection and asks the cursor worker to
  pause its socket. Restoring the page keeps subscriptions, replay offsets
  and remaining retries. The first idle check after reconnect no longer
  counts sleep during backoff against the new socket.
- Repeating a store unsubscribe call leaves other readers subscribed.
  Request replies stay on the original connection. A disconnect during
  a queue flush preserves unsent messages in order. A queued stream record
  at the size limit no longer ends the connection that should carry it.
- Static files now honor mixed-case byte range units and very large decimal offsets, including end positions and suffixes beyond the file size.
- Immutable assets now support single byte ranges. Mutable files use strong
  identity ETags for resumable downloads and weak tags for compressed bytes.
- SSR can send up to 1 MiB of ready chunks with a measured length on all
  request paths, including POST and authenticated requests.
- Shutdown waits for SSR handlers after a disconnect, within the shutdown
  budget. An unfinished admin request no longer delays shutdown.
- A standalone server can load its own `ws` and `parse5` dependencies when a
  parent directory contains svelte-adapter-ws 0.0.1.
- Startup errors for an incomplete TLS pair or a missing same-origin host pin now include a stable error identifier and use the configured environment prefix.
- Failed WebSocket setup releases both worker and address reservations even
  when the attribution resolver freezes its input. Vite and the test server
  close a failed socket without calling the application open or close hook.
  The simulator preserves that close when it happens during the handshake.
- HTTP requests and WebSocket upgrades no longer add a read-only trace
  property to the shared platform. Each socket keeps its own trace context.
- Simulated WebSocket connections now hold a `maxConnections` slot until
  close. They used to release it at open and again at close.
- Closing a simulated client while its upgrade is pending now cancels the
  upgrade. The server used to open a socket that kept its connection slot.
- Separate copies of the adapter issuing requests on the same socket now
  keep their replies distinct. If a payload cannot be serialized, the
  failed request releases its timer without disturbing another request.
- A negative zero in a cursor or Smooth stream now keeps its sign and
  no longer changes the signs of later positions. Smooth rejects command
  batches with extra bytes after the last command.
- The client retries when the network returns during a pending close before
  the welcome. An incompatible welcome that arrives after the first second
  now counts toward the retry limit and keeps the increasing delay.
- Streamed positions refuse a nonfinite value when encoding, and an integer
  difference too large to represent exactly uses the exact float encoding.
- Smooth acknowledgements keep the first value read from a nested getter
  when encoding a change or falling back to JSON. Cell batches reject a
  list whose length changes while the encoder writes its entries.
- When the server cannot read an upgrade hook's returned user data, it
  now sends HTTP 500 and frees the connection slot.
- WebSocket handshakes can complete during drain. The server runs `open`
  and includes the socket in shutdown with close code 1001. Return upgrade
  metadata as enumerable properties to keep it on the socket.
- Static text files such as `.txt` now include a UTF-8 charset.
- Ordinary HTTP/1.1 responses that send their headers during graceful drain
  now include `Connection: close` over HTTP and HTTPS. A refused WebSocket
  upgrade can still leave the connection open for one more HTTP request.
- The dev dashboard caps live streams at 32 per server, skips updates for
  slow readers and releases a slot on disconnect. It checks browser
  `Sec-Fetch-Site` metadata on all dashboard routes.
- With the WebSocket endpoint at `/`, an unparseable request target now
  falls through to Vite without a URL parsing exception.
- The dev dashboard and its saved diagnostic report now identify the WS
  adapter in both the page title and heading.
- HTTP and WebSocket requests agree on forwarded protocols and the decimal
  port range 0 to 65535, which the warning for a refused port names. A
  percent-encoded scheme such as `%68ttps` now answers 400 on rendered
  pages. Hexadecimal IPv4-mapped proxy ranges below /96 are rejected at
  startup.
- Rendered responses match compressible media types regardless of case.
- Simulations now control chaos sampling, warmup deadlines
  and browser frame scheduling. Run `npm run sim:golden` to check the
  saved fingerprints for the single-worker and cluster simulations.
- Cursor and Smooth clients now discard incomplete updates, non-finite
  coordinates and frames with unexpected trailing data before advancing
  their decoding state. A rejected frame leaves the previous keys,
  timestamps and positions available to the next update.
- The 10-second upload timeout pauses while the server applies backpressure.
  After refusing a request based on its declared size, the server closes
  the connection if the remaining body exceeds 8 MiB or takes over 10 seconds.
  The PROXY v2 timeout now starts when the connection opens, and ordinary
  HTTP requests split across reads keep their initial bytes.
- `publishBatched` splits JSON batches at event boundaries to keep each
  batch frame within 1 MiB. An event that fits only without the wrapper
  travels on its own. Binary frame builders reject invalid varints.
  A connection with 256 session resume hooks still running closes with
  code 1013 if it requests another resume.
- WebSocket, subscribe, resume, recover, posture and deferred-upgrade hook
  failures report bounded details through the operational sink as `application`
  data while default console output prints only the stable error ID. Trace
  providers receive bounded error details without original stacks or extra
  properties, and repeated attribution refusals are rate-limited per failure
  kind.
- The `close` hook runs as soon as a client's close frame arrives, in
  production and in `createTestServer`. A client that has seen its socket
  close finds its subscriptions already released.
- Coalesced values from another worker go through `platform.sendCoalesced`
  on the receiving worker and in `createTestServer`, so a library that wraps
  that method sees them.
- TypeScript accepts `'smooth'` as a `MetricSource` for `createMetricProfile`.
- The private brand of `upgradeResponse()` is no longer visible as an
  export of `svelte-adapter-ws/upgrade-response` in TypeScript.
- `instanceof WebhookCircuitOpenError` recognizes errors from separately
  loaded copies of the webhook breaker. The error code remains
  `WEBHOOK_CIRCUIT_OPEN`.
- `createTestServer` skips closing sockets in `publishWire` and
  `publishWireBatch`. A failed topic ID announcement to a closing socket
  could make the next binary publish require JSON.
- A subscription removal observer that publishes while its connection closes
  no longer skips JSON readers when the value has no JSON form. The publish
  throws, as it does at any other time.
- SvelteKit 3 builds without the Vite plugin resolve an aliased WebSocket
  handler from the Vite root and read its `.env` files there, also when that
  is not the working directory.
- A webhook receiver that answers `101 Switching Protocols` now fails the
  attempt. The delivery used to wait forever and kept its place in the
  caller's concurrency limit.
- A webhook delivery that ends before its first request gives its half-open
  probe back, so the circuit breaker can try the endpoint again. `guard()`
  returns that release function. Custom breakers may still return nothing.
  The open-circuit error no longer prints the endpoint key.
- Page requests and the authentication POST accept mixed-case HTTP and
  HTTPS schemes from a configured proxy header, just like WebSocket upgrades.
  Send a literal scheme. Percent-encoded schemes now return HTTP 400.
- `createTestServer` answers 400 and closes the connection for ambiguous
  request framing on a path no route serves, as the built server does.
- A session attached by the `withHooks` helper of
  `svelte-adapter-uws-extensions` reaches the connection when the wrapped
  `upgrade` hook returns `upgradeResponse()`.
- Each worker reuses up to ten reset WebSocket inflaters across connections
  with matching windows and payload limits. Idle connections hold no
  compression streams.

- Dynamic responses that set cookies can use gzip or Brotli again without
  sharing the response across requests. A malformed `Cache-Control` value
  only prevents compression if it mentions `no-transform`.
- A client file named like a page's URL, such as `static/about` for
  `/about`, takes precedence over the prerendered page. Standalone `.gz` and `.br` downloads include the original filename.

- While a socket is backpressured, `sendCoalesced` keeps the newest value for
  each key without serializing every overwrite. A serializer that continually
  replaces its own key is dropped and reported after eight replacements.

- Server codecs with a missing or null `schemaVersion` once again send
  binary frames with version zero.

- The first shared binary publish and its batch counterpart skip redundant
  JSON serialization. A different codec capability on a promoted topic
  falls back to JSON. Egress charges include wide topic IDs and generations.

- `websocket.egress` byte ceilings count the replay generation of numbered
  JSON messages on every publish method.

- A binary publish to a topic without subscribers no longer serializes JSON.

- With `excludeWs`, shared stateless publishes now skip the JSON envelope
  when the sender is the only JSON reader or all JSON readers subscribe to
  other topics. This also applies to individual entries in `publishWireBatch`.

- Clients can opt into three retries after temporary subscription hook failures
  with `retryDenied: ['INTERNAL_ERROR']`. Permission denials remain final.
  The retry queue stays bounded when subscription leases fill it.
- The cursor worker follows the server's drain window, terminal refusals
  and negotiated liveness settings. The canvas handle's `wireMismatch`
  store is now available to TypeScript users.
- TypeScript accepts `null`, `''` and `0` to disable `websocket` or `precompress`.

- Replay keeps sequence numbers and generations consistent across nested
  writes, buffer restarts and failures during delivery.

- An empty topic keeps the replay epoch it sent with `rehydrate` across
  reads, a refused publish and the first delivery. A sequence-zero cursor
  taken before startup or between runs in the same worker survives the
  first publish, including through a forwarding wrapper. Separate plugin
  copies distinguish replacement histories even after a standalone
  publisher clears its buffer or fails during delivery. Shutting down a
  server restores the previous running server's replay epoch source.

- `publishGame` excludes dropped sends from its delivered count and omits the sender from recovery. Binary `sendWire` and `sendWireBatch` validate topic and event names before attaching a codec or encoding data.
- Invalid TLS files now stop startup before the listener opens. The diagnostic names the configured path and environment variable without printing certificate or key data.
- Smooth updates and acknowledgements now send excess numeric fields as
  literal values when the connection's stream dictionary is full. Renaming
  a field at capacity no longer drops the update.
- Smooth rechecks pending updates and acknowledgements when a state getter
  sends another frame on the same connection. The next frame uses the
  state the recipient actually received.
- `platform.batch` checks each topic and event before publishing. Array-like
  input still works with a warning. A missing socket returns `2` (DROPPED),
  and an invalid `sendTo` filter with no peers returns zero. Each method
  warns once about an invalid argument.
- A set of unrecognized `uws()` options is reported once per process, also when
  a SvelteKit build evaluates the Vite config several times. The warning keeps
  their names and values out.
- Smooth cell updates and removals now resolve numeric identities in the same
  order over JSON and binary. The first removal after sync clears that row.
- Compact CellSnap updates and Smooth acknowledgements preserve dates, boxed
  values and custom JSON serializers, including the original property name.
  Both codecs retain the coordinates they validate, even for nonnumeric
  pairs. Nested getters run once when the state needs JSON. Smooth also
  retains each row's key and state while writing a group of updates.
- Compact acknowledgements keep their validated IDs and timestamps.
- Smooth reads each state field once per frame and keeps only a reference
  to the application's state between frames. A getter that throws or
  changes cannot corrupt later updates, and connections that receive the
  same state share it.
- Smooth updates preserve dates, boxed primitives and custom `toJSON`
  results even inside nested state. The serializer sees the same property
  name in single updates, groups and JSON messages.
- Cell updates and Smooth acknowledgements preserve unpaired surrogates
  in nested text and field names, including in mixed cell batches.
- Presence sends roster keys containing unpaired surrogates as JSON, as it
  already does for fields, so distinct keys stay distinct.
- `encodeCell` and `createCellWireCodec` preserve full timestamps by default.
  Pass `fullTimestamp: false` for short stamps, and `refEpochMs` in the
  sender's clock domain to decode short stamps directly.
- `createTestServer` rejects empty and non-string bind addresses before
  opening a listener. Omit `host` to use the default address.
- `createTestServer` warns about unknown options and misspelled hook names
  and suggests the closest match. It also reports bad hooks, out-of-range
  numeric ports, options that are not an object and unused production
  settings without preventing a test server from starting. A hook set to `null` or `false` is off. Bind errors
  include the requested address and port and keep the Node error as `cause`.
  A conditional `handler: enabled && hooks` still starts with a warning
  when disabled. A `null` handler is invalid.

- Nested Smooth drains leave the active command and its random sequence
  with the calling tick, so each command is applied and acknowledged once.

- Socket `isSubscribed` and `unsubscribe` now accept UTF-8 topic bytes and
  respect view offsets. Removing an absent topic returns false.
- Vite keeps the same subscription hooks throughout an observer check,
  even when the application reloads while a prefix hook is running.
- CRDT replicas validate available parents before holding out-of-order
  edits. They account for pending changes without encoding the entire
  document after each unrelated edit.
- CRDT updates compare root objects directly when resolving list edits.
  This keeps work per edit independent of the number of roots.
- Smooth channels hold commands until the current connection finishes syncing.
  Queued commands still predict immediately and replay on the new state.
  A custom transport must return a catalog object to finish syncing.
  A null or undefined result keeps up to 256 unsent commands queued.
- Smooth channels rebuild their roster after reconnecting in a hidden tab.
  Refocusing a tab that kept its synchronized socket preserves live entities.
- Wire publishes honor sender exclusions during the replay-to-live handoff.
- A Smooth channel on a `cells: true` topic now delivers discrete events
  published on its cell topics to `onEvent`. The new `cellEvents` property
  is `true`, so a wrapper that delivered them itself can stop doing so.
- A client that held a flow-control lease no longer stops sending
  subscribes after it reconnects to a server without one. The lease, its
  queue and the degraded signal reset with every new socket.
- A throttled topic keeps its cadence after a trailing publish throws, and
  `flush()` sends the remaining topics before it rethrows the first error.
  Cancelling a topic from inside its own publish leaves no cooldown timer.
- After `lock.clear()`, a holder that started before the clear no longer
  releases the key held by a later caller, so callers that arrive afterwards
  still wait their turn. A waiter that times out leaves the queue at once and
  frees its place under `maxWaitersPerKey`.
- `vite` is an optional peer dependency, so strict pnpm and Yarn Plug'n'Play
  installs resolve the types of `svelte-adapter-ws/vite`. Without the Vite
  plugin the build loads `esbuild` and `vite` from the application and uses
  `process.env` when `vite` is not installed.
- `maxReconnectAttempts: 0` now also holds when a page returns from the
  back/forward cache or the browser reports it is online or visible again:
  the connection fails with `EXHAUSTED` instead of opening a second socket
  on the same URL. These events no longer reset a finite retry count either.
- A background tab whose timers the browser throttles now drops a dead
  socket and reconnects. A late liveness check sends one more probe and
  the silence check waits one more interval, where both used to postpone
  the decision for as long as the tab stayed in the background.
- With more than 1,000 buckets, the rate limiter now sweeps expired buckets at
  most once per `interval` (between 1 s and 60 s) instead of on every
  `consume()`, which walked the whole map each time. At `maxBuckets` it
  sweeps at most once per second before evicting a live bucket.
- `ratelimit.ban()` on a key the limiter has not seen, or has forgotten, no
  longer blocks it beyond the ban until a full `interval` has passed. A window
  that is still running keeps its points and refill time.
- The rate limiter's expired-bucket sweep cooldown now runs on the monotonic
  clock, so backward wall-clock steps do not reset the cooldown or trigger a
  full-map sweep on every `consume()`.
- A page with a cursor canvas can enter the back/forward cache. On
  `pagehide` the cursor worker closes its socket with code 1000 and keeps
  its canvas; after `pageshow` it reconnects once the main connection is
  open. A worker socket still opening after 15 seconds is closed and
  retried. Unmounting a topic's cursor store or canvas releases the
  identity capture `move()` holds for it, and `move()` holds at most 64,
  so moving through many rooms no longer accumulates listeners.
- A cluster worker that exits before it can be asked for its metrics keeps
  its last counter and histogram totals in the scrape. Its counters used to
  drop for one scrape, which Prometheus reads as a reset. A worker that
  answers and then exits during a scrape is no longer counted in
  `metrics_snapshot_workers_reporting`.
- `websocket.handler` and `websocket.metrics` accept SvelteKit aliases such as
  `$lib/server/ws.js` and `kit.alias` entries. A build with an aliased handler
  used to fail the bundled-handler check.
- A transient presence field such as `typing` that is set in the same moment as a join
  reaches the other members. They did not hear of it before its next change.
- An idle connection stays open for 10 to 11 seconds instead of 6, as on svelte-adapter-uws,
  and a request that arrives while the app hangs is answered. Behind the documented
  [proxies](./docs/proxies.md) a form sent at such a moment got a 502.
- A plain request to the WebSocket path that asks for `Connection: close` ends the connection.
  It stayed open for some seconds.
- A second `SIGTERM` or `SIGINT` closes the open connections before the process ends. On
  Windows a client that had not read its answer yet lost it and got `ECONNRESET`.

### Documentation

- The [plugin guide](./docs/plugins.md#waiting-for-a-lock) explains lock wait
  limits and which [webhook settings](./docs/plugins.md#webhook-limits) stop
  delivery before the first request.
- The `init` example explains how to use the lifecycle hooks returned by
  `realtime()` in an app with svelte-realtime.
- The README and the migration guide install the current release on SvelteKit 2 and 3.
- The type comments say that `createQueue` needs a `maxSize` below `maxPendingTotal`,
  and that the page knows the numbers of `ctx.rng` in advance.
- The [smooth authority guide](./docs/smooth-authority.md) explains how the first
  frame after a pause can show motion past a stop while the last repeated position
  awaits delivery.
- The [plugin guide](./docs/plugins.md#presence-and-cursor-snapshots) says in
  which request a presence diff goes out when several changes share a timer.
- The [presence guide](./docs/plugins.md#repeated-joins) and option reference now
  explain which joins wait or drop when a page requests more than 4,096 rooms
  at once. The default 100 rooms still fit in one burst.
- The types and the [development lifecycle](./docs/development-lifecycle.md) say what
  `platform.unsubscribe` does after a socket has closed.
- The [proxy guide](./docs/proxies.md) has complete configurations for nginx,
  Caddy, Apache, HAProxy and Traefik. `npm run test:proxies` checks them.
- Clarified which protocol bindings and close behavior apply to the server.
  The delivery test vectors are reusable by any compatible adapter.
- The [client guide](./docs/client.md#page-suspension-and-reconnects) explains
  when Back or Forward can reload the page in Firefox and how to detect a
  cache restore.

## [0.0.2-next.0] - 2026-12-12

### Upgrade highlights

- SvelteKit 3 is supported alongside SvelteKit 2. On Kit 3, pass the
  adapter to `sveltekit()` in Vite. See the [quick start](./README.md#quick-start)
  for both configurations.
- Before restarting, [check your TLS and proxy settings](./MIGRATION.md).
  The server loads one certificate and key pair. Only changes in the
  certificate directory trigger a reload. TLS 1.2 uses forward-secret
  AEAD suites by default.
- Set health probes and upstream proxies to HTTP/1.1. HTTP/1.0 requests
  now receive 505. Review custom mount paths and address-based keys before
  rolling out the new server.
- WebSocket subscribers can negotiate compact topic IDs and replay
  generations. Applications can authorize each delivery and distinguish
  local publication from a relay commit.

### Added

- Smooth acknowledgements encode field and timestamp deltas. Cell updates
  can share timestamps and use numeric ids. Both accept application state
  bytes. See [binary state and spatial cells](./docs/plugins.md#binary-state-and-spatial-cells).

- Negotiating `seq.epoch:1` adds a 32-bit generation to numbered JSON
  events and uses the `0x04` binary header. A replay reset now synchronizes
  subscription acknowledgments, buffered deliveries and live traffic.
  Legacy peers keep their existing frames, including the `0x03` header.

- A peer can negotiate compact lists of shared topic IDs and releases.
  Active subscriptions keep their IDs through cache pressure, and leaving
  the last cohort releases its slot. Single-topic batches can also lift
  the topic and repeated event name into the batch header.
  When a peer offers `hello.ok:1`, the server confirms the negotiated
  options in one `hello-ok` reply. The client can then group topic
  departures in `unsubscribe-batch` frames.

- Cursor roster renewal now runs in small groups of rooms. Closed and
  denied cursor subscriptions keep the topic on the error object without
  including it in the message. Reserved socket method names in upgrade
  data are skipped before property access.

- The welcome frame advertises the server payload limit. Resume replies
  echo valid references and clients can use an optional capability on
  topic ID announcements to select a decoder.

- Smooth channels share clock samples with the active connection and
  stop receiving samples when the channel is destroyed.

- Deferred delivery receipts are restored on drops, and draining continues
  after a refused frame when the transport remains writable. Deferred batch and wire
  sends serialize their values again if the policy is removed before replay.

- Compact values now encode small integers, short strings and short arrays
  inline, use 32-bit floats when exact, and support byte arrays. Decoders
  enforce canonical varints and bound their per-connection dictionaries.

- The optional `svelte-adapter-ws/client/webtransport` entry connects to
  a compatible HTTPS endpoint over a reliable stream. The bundled server
  continues to use WebSocket. The browser client loads binary ingress only
  when used and can consume negotiated topic ID and batched event frames.

- Added `client/core` for sends and requests, `plugins/cursor/store` for DOM rendering,
  `plugins/revocation` for worker-local identity revocation, metric profiles on
  `observability` and access to the package manifest through `package.json`.

- The adapter option `bodyLimits` lowers upload budgets by path, prefix and
  HTTP method. The authentication endpoint also respects `BODY_SIZE_LIMIT`
  when it is below 64 KiB.

- Plugin sockets expose `getUserData()` and the full socket API. Sockets
  accept buffer views, return themselves from `cork`, expose the TCP peer
  port and support pings and bounded fragmented messages.

- `platform.pressure.publishRateFor(topic)` returns a frozen
  `TopicPublishRateEstimate` for the last completed sample window.

- The pressure sampler keeps the last usable memory and kernel readings
  on transient read errors, marks `platform.pressure.stale` and reports
  `ADAPTER-ERR-PRESSURE-SAMPLE`. A failing resource probe no longer stops
  sampling its siblings. Topic registry warnings include the busiest
  publishers in the open window with rates based on elapsed time.

- `svelte-adapter-ws/platform-contract` exports production and test contracts,
  `definePlatformContract`, `assertPlatformContract` and typed activation errors.
  The test platform now exposes the runtime clocks, random source and warmup check.

- `createTestServer<UserData>` and `TestServerOptions<UserData>` type socket
  data across hooks. `TestWebSocketHandler` and `TestConnectionPlatform`
  distinguish connection callbacks from worker callbacks.

- Codec versions must be integers from 0 to 127. Out-of-range versions
  use JSON on the server and return false on client ingress so the caller
  can fall back. The high bit is reserved for negotiated framing.

- A stateless codec can skip JSON serialization for an all-binary audience.
  A stateful publish and every batch entry that needs JSON serialize before
  the first sequence is assigned. If a reader needs JSON only after that
  point and the value has no JSON form, the server skips that reader and
  reports `wire.json-fallback.unserializable` without logging the payload.

- Binary wire frames omit a zero sequence only after `wire.noseq:1`
  negotiation. Shared frames retain it until every connection opts in.
  `hello-ok` confirms ingress support with `noSeq: true`, and
  `binaryFrameChargeBytes` accepts an optional third argument for short
  frames. Private topic IDs are even and shared IDs are odd.

- The README now walks through a working WebSocket handler and Svelte
  client on SvelteKit 2 and 3. Configuration, metrics and deployment
  references are available under `docs/`. The environment table covers
  `RESTART_ON_STATE_DIVERGENCE`.

- The package includes a migration guide for TLS deployments on 0.0.1,
  contributor setup instructions and security reporting guidance.

- A standalone WebSocket handler build warns how to register the Vite
  plugin and share module state with server routes. Handler and metrics
  builds without esbuild point to the plugin, and the host-pin error
  identifies where each SvelteKit major configures the adapter.

- Subscribe hooks expose the original wire topic through `ctx.wireTopic`
  or aligned `ctx.wireTopics` when prefix authorization rewrites topics.
  Unsubscribe hooks receive the wire topic. Programmatic subscriptions
  that lose their socket during authorization resolve to `null` and
  increment `platform.closedWsAborts`.

- Cursor `move()` sends compact binary frames for finite `{ x, y }` positions
  after ingress negotiation. Other payloads and older servers keep the JSON
  path. Both paths deliver the logical cursor message to the application hook
  and preserve the sender echo.

- `platform.setMetrics(registry)` attaches adapter instruments to an
  application-owned registry and replays buffered upgrade refusal counts.

- The browser client accepts an async `resolveUrl` provider for per-attempt
  WebSocket credentials. Opt in to `refreshOnUnauthorized` to refresh on a
  `4401` close. The client also reports revocations and source gaps through
  its connection and topic stores.
- Clients that negotiate `liveness:1` can detect a quiet connection whose
  network path has failed and reconnect with resume. Negotiated probes
  support additive fields, JSON clock samples and binary clock pings.
  Unnegotiated probes still reach the application hook. Only text starting
  with the exact `{"type":` prefix enters the control parser.
  The client closes with code 1000 on `pagehide` and reconnects with resume on
  `pageshow` or when the page first becomes visible again.
- `svelte-adapter-ws/connection` exports `LEAVE_CLOSE_CODE`,
  `REVOCATION_CLOSE_CODE`, `REVOCATION_REASONS` and `mayHoldAfterClose()`.
  Use `close({ leave: true })` for an intentional departure. The close hook
  exposes `leave` and reports `recovery: true` for adapter recovery closes.
- Replay buffers can use caller-supplied sequence numbers through
  `replay.publish(..., { seq })`. The first publish selects the numbering mode
  for the topic generation. Other keys in the options argument now throw.
- The replay plugin names the generation of each topic's sequence.
  `replay.currentEpoch(topic)` and the synchronous `replay.cachedEpoch(topic)`
  return an opaque integer that changes whenever the topic's sequence
  restarts: on eviction past `maxTopics`, `clear()`, `clearTopic()` or a
  process restart. `since(topic, seq, epoch)` returns `null` for a cursor from
  another generation, `replay(ws, topic, since, platform, reqId, epoch)`
  answers it with a truncated end marker and no messages, and
  `onReplay(topic, { since, epoch })` sends the epoch with every request.
  Callers that pass no epoch behave as before. A restart also gives the topic
  a fresh `platform.topicEpoch(topic)`, so a resume hook that compares
  `lastSeenEpochs` cold-rehydrates the topic instead of gap-filling from the
  new sequence. A worker holds 4096 such epochs exactly; past that, each
  further restart sends about 1/65536 of all other topics' next resume to a
  cold rehydrate (about 1.5% after 1000 such restarts), never to another
  topic's history. Size the replay buffer's `maxTopics` above the working set
  to stay clear of it.
- `replay.read(topic, sinceSeq, epoch)` returns `{ events, seq, epoch, complete }`
  from a single buffer read. Use `complete` to decide whether to apply the
  returned events or reload a snapshot.
- Cursor `attach()` observes subscription authorization and reports denial or
  a closed socket with typed errors. `detach()` cancels an outstanding attach.
  Cursor ticks deliver at most `maxMovers` per topic (64 by default) and carry
  deferred movers' latest positions into later ticks. Set `maxMovers: Infinity`
  to lift that tick limit. `hooks.subscribe` authorizes `__cursor:<topic>`
  subscriptions when system-topic subscriptions are enabled.
- Presence `grace` preserves a member during an eligible reconnect window.
  `releaseHeld()` ends the window for one member. Intentional departures leave
  immediately, while an adapter-issued recovery close keeps the member eligible
  for the configured grace period.
- Smooth authorities expose per-queue eviction statistics, callbacks and
  metrics. `queueCap` now rejects non-positive and non-integer values.
- `registerIngress(kind, handler)` accepts a synchronous `bind(ws, target,
  platform)` policy. `bind()` and `route()` receive independent parsed targets.
  Refusal removes any prior binding for that id and sends `ingress-refused` in
  the built runtime, Vite development server and `createTestServer`. The smooth
  plugin exposes `features.ingressBind`.
- Smooth channels report unknown wire options, preserve null initial state,
  and reject command rates that would overflow the scheduling interval.
- CRDT replicas enforce per-update and retained document byte budgets for
  client updates, cluster updates, and persistence loads. The default document
  cap is 1 MiB and the default client update cap is 256 KiB. Check
  `features.documentBudget` for support and use `documentBytes(topic)` to
  read the retained and pending state size.
- Successful publish and relay operations can report committed entries to an
  `onCommit` callback. Its `relayed` flag reports the actual worker relay
  write so a broker copy can cover local siblings after a refusal.
  Use `platform.deliverReceived()` for a message received
  from an external bus so it fans out locally without being checked against
  the publisher's egress budget or relayed again.
- `platform.relayCoalesced()` sends a latest-value update to sibling workers.
  Its commit hook reports whether that update entered the worker relay. Relay
  refusals use lane `coalesced`; see [Coalesced delivery](docs/coalesced-delivery.md).
- The `svelte-adapter-ws/egress` entry exports the egress account constructor
  and option validators.
- The `svelte-adapter-ws/subscriptions` entry exports
  `registerPrefixSubscribeGate()` to validate wire subscriptions before
  they reach the application hook. Use `hasPrefixSubscribeGate()` and
  `getPrefixSubscribeGates()` to inspect installed gates.
  `observeSubscriptionRemovals()` lets plugins release state after a topic
  is removed or a socket closes. `isSubscriptionSettled()` detects a closed
  socket or a settled subscription registry.

- SvelteKit 3 build and development support. The peer range accepts
  `@sveltejs/kit` 3, the adapter can be passed to `sveltekit()` in the Vite
  configuration, and SvelteKit 3 builds use the builder-generated server
  instance while development loads the WebSocket handler and metrics module
  through the Vite SSR environment runner, so HTTP routes and WebSocket hooks
  share one module graph. SvelteKit 2 keeps its existing builder and dev APIs.
  User WebSocket, metrics and waiting-room modules now evaluate after the
  SvelteKit server has initialized, so module-level environment reads see their
  values.

- **Authoritative platform member inventory.** The new
  `svelte-adapter-ws/platform-contract` entry exports `PLATFORM_MEMBERS`, a
  generated immutable list of public platform members, and the
  `PlatformMember` type, so extension wrappers and tests can compare their
  supported surface against the adapter declarations without maintaining a
  separate list that can silently omit new methods or inherited context
  members. Additive inventory; it does not establish which optional
  capabilities another runtime implements.

- `examples/deployment` carries a systemd unit and a container compose file
  with readiness, restart policy and termination grace.

- `platform.processId` identifies the process across worker threads and
  respawns so external fan-out can suppress echoes of messages already
  delivered through the built-in relay.

- A WebSocket upgrade rejected with 429 while keyed on a loopback or private
  client address and `ADDRESS_HEADER` is unset prints a one-time warning that an
  address-rewriting proxy may be collapsing every client onto one rate-limit
  bucket, with the settings that restore real client addresses.

- Client connections expose `sendSerialized(text): boolean` for pre-encoded JSON
  text. The method reports local transport acceptance, preserves the text exactly,
  and never retains it for reconnect.

- `CANONICAL_HOST_ALIASES` optionally redirects exact host authorities to `ORIGIN` before static delivery and SSR, while keeping health and readiness probes available.

- Smooth authorities accept an optional positive integer `maxCommandsPerTick`
  to bound client command work per entity, retaining ordered tails and
  acknowledging only applied work. Omitted preserves full draining; trusted
  server injections remain unpaced.

- `releaseSubscription` in the subscriptions subpath removes failed framework admissions, including derived and publish access, while independently pending authorizations can still complete. Explicit unsubscribe continues to cancel pending attempts.

- `pendingSubscribe`, `registerPluginOwnedPrefix`, and `markSideEffectHooks` in the subscriptions subpath let plugins coordinate cancellable asynchronous subscription setup and plugin-owned topic namespaces.

- `websocket.closeDrainTimeoutMs` bounds WebSocket close handling to five
  seconds by default. `createTestServer` accepts the same setting and the
  production backpressure settings. Vite dev uses the transport timeout.

- `platform.authorizeDelivery` supports per-recipient authorization at
  delivery time, including ordered, bounded asynchronous decisions.

- The simulator exports a delivery queue reference model, portable trace
  replay, and seeded history exploration through `createDeliveryQueueModel`,
  `runDeliveryConformanceTrace`, and `exploreDeliveryConformance`.
  `DELIVERY_CONFORMANCE_SCHEMA_VERSION` identifies the portable trace format.
- The simulator exports the leak lane thresholds, verdict rules, and
  self-check through `LEAK_LANE_THRESHOLDS`, `judgeLeakLane`, and
  `judgeLeakLaneSelfCheck`.

- The runtime environment reference documents `WS_DEBUG`.

- Client connections expose `simulateOffline()` and `resumeOnline()` to pause and
  resume connectivity while preserving subscriptions, listeners, queued messages
  and the retry budget. Resume uses a fresh authentication preflight.

- WebSocket debug logging includes connection lifecycle, capability negotiation, resume, ingress fallback and publish activity; topic and event identifiers remain private.

- Missing and duplicate Host fields replace small responses buffered earlier in the same read.

- A completed request that closes its connection releases its buffered answer before the socket ends.

- Parser-generated header errors discard small responses buffered earlier in the same read.

- Pipelined reads hold small responses until request validation completes and deliver large completed responses before a later refusal.

- Unreadable pipelined input leaves preceding answers and event streams running.

- Split non-ASCII request targets retain HEAD response framing over HTTP and HTTPS.

- Subscription acceptance and removal emit structured diagnostics with `WS_DEBUG=1`, and batched subscriptions report the number of newly installed topics.
- **Pipelined HTTP dispatch follows application callback boundaries.** Promise
  jobs finish before the next request is considered; delayed responses close
  an unanswered pipeline. Application `Connection: close` headers retain their
  wire value while preserving the native transport behavior.

- **Refused WebSocket handshakes keep their HTTP connection.** Safe refusals
  accept later requests and synchronous pipelines; ambiguous framing still
  closes, and a request arriving behind a pending admission hook closes the
  connection without an HTTP answer.

- **Error reference details include explicit anchors and runtime guidance.** Each
  section now shows the code or event, searchable message prefix, operator
  shortlink, runtime help route and emitting source links in the family format.

- PROXY protocol v2 works on HTTP and HTTPS, including fragmented preambles
  and persistent connections. `PROXY_PROTOCOL=1` uses the claimed source for
  SSR, WebSocket upgrades and authentication. The listener accepts one
  bounded preamble at connection start, including LOCAL health checks and
  extension TLVs. Peers outside `TRUSTED_PROXIES` keep their socket address
  and cannot select a client identity through forwarded headers.

- **`event.request.signal` aborts when the client disconnects and when
  shutdown stops waiting.** The Request handed to SvelteKit, and to an
  `admin()` handler, carried no signal, so it never fired. It now aborts
  when the client goes away before its request body has arrived in full -
  always, for a request without one - as under SvelteKit's Node adapter,
  and when the process exits with the request still in flight - the shutdown
  budget runs out, the shutdown sequence itself throws, or `fatal()` or an
  uncaught exception the application does not handle ends a worker - with an
  `AbortError` whose message names the shutdown. A request whose response
  completes never sees it, and neither does one whose client leaves after its
  body arrived, so a form action that has its data finishes what it started.
  `createTestServer`'s admin lane aborts it on a disconnect too.
  It is the signal that a `Request` makes for itself, so a request does not
  follow a second one.

- **Server entries a Vite plugin adds to the build are bundled and run at
  startup.** A `__`-prefixed `.js` entry in the server build, such as the
  registry `svelte-realtime` emits, is now bundled with the server and
  imported by the generated `index.js` before the server starts, as on the
  family's native tier; the build never picked them up before. Each is
  imported by the file Rollup wrote for it, so a name with a `#`, `%` or an
  apostrophe loads, and in file-name order on every filesystem.
- **`svelte-adapter-ws/subscriptions`: accounted topic membership for
  plugins in other packages.** A plugin that called `ws.subscribe` and wrote
  the connection's subscription registry by hand left the worker's
  accounting behind, which the consistency auditor reports as
  `subs.total-mismatch`. The new entry exports the runtime's own
  `trackedSubscribe(ws, topic)` and `trackedUnsubscribe(ws, topic)`, the
  helpers the bundled plugins use: native membership, the registry, the
  per-connection cap, the shared-codec cohort and the accounting move
  together, and they reach the running app's connection state from any
  module instance.

### Changed

- `platform.batch()` calls the built-in `publish` for each message. If you
  wrap `platform.publish` to observe every publication, wrap `batch` and
  `publishBatched` too.

- Static and prerendered files use content-based ETags for revalidation.
  GET and HEAD omit `Last-Modified` and ignore file date conditions by
  default. Set [`staticLastModified: true`](./docs/configuration.md#static-file-revalidation)
  to restore date checks.

- Publishing across topics reuses JSON prefixes by event and topic. The
  cache holds up to 4096 pairs. At capacity, new pairs stay uncached until
  the next 60-second maintenance sweep frees half the entries.

- Uncompressed topic broadcasts prepare one complete WebSocket frame for
  subscribers receiving identical bytes. On idle TCP sockets, small shared
  broadcasts and binary sends in the same turn share a vector write. The
  adapter flushes before a ping or close. Buffer limits and drain notifications
  follow each connection's transport queue.

- SSR `getClientAddress()`, authentication, upgrades and the default
  `userData.remoteAddress` now report the same client IP in production,
  in `vite dev` and on the test server wherever those APIs are available.
  IPv4-mapped IPv6 becomes a dotted quad and IPv6 uses RFC 5952 short form.
  Update stored keys and allowlists that use older spellings, for example
  `::ffff:127.0.0.1` becomes `127.0.0.1` on a dual-stack listener.

- Ordinary JSON publishes make one authorization check before selecting the
  inline unarmed path or armed helpers with scoped cleanup. Per-recipient
  checks remain live if a policy arrives during a walk, and socket writes reuse
  the drain callback. Relay intent and commit outcomes keep their existing
  return and callback semantics.

- `SSL_CIPHER_POLICY` defaults to `aead` on native HTTPS and WSS listeners,
  including cluster workers and renewed SNI contexts. TLS 1.2 requires ECDHE
  with AES-GCM or ChaCha20-Poly1305. `compatibility` restores Node's default
  suite list. Both policies follow client preference for compatible TLS 1.2
  suites and refuse renegotiation. An empty or unknown value stops startup with
  `ADAPTER-ERR-TLS-CIPHER-POLICY`, including when TLS is disabled or the
  cluster primary's initialization hook sets the value.

- Mounted paths (`healthCheckPath`, `readinessCheckPath`, `websocket.path`,
  `authPath`, `adminPath`, `waitingRoom.path`, `waitingRoom.admitCheckPath`,
  the dev dashboard path and the matching `createTestServer` options) are
  refused when the config is read unless spelled the way a client sends them,
  since a mount is matched on the target as sent: the WHATWG URL spelling with
  uppercase escapes, by the current URL Standard on every supported Node (`^`
  is `%5E` although the URL parser in Node 22 leaves it raw), and no segment
  starting with `:` or `*`, which the router
  reads as a parameter or wildcard. The error names the spelling to use, such
  as `/pr%C3%BCfung` for `/prüfung`; a literal `%` is written `%25`, and a tab,
  line feed or carriage return, which the URL parser removes, is refused
  outright. The admin prefix and the dashboard path take no escapes, and their
  error lists the plain ASCII they may use. Two exact mounts with one spelling,
  and an exact mount at or under the admin prefix or the dev dashboard, are
  refused too. The catch-all now also refuses other spellings of an escaped
  mount (a lowercase escape, the raw character, a data request), as it does
  for plain ones, judged by the decoded path: a target that only decodes to
  the escaped spelling, such as `%2520` next to a `%20` mount, still reaches
  the app. A `healthCheckPath` of `null` or `''` mounts no liveness route, as
  `false` does. The `websocket` path checks now run when the adapter is
  created instead of after bundling.

- `runSim` reports framework assertions that fired during a run, including
  ones the scenario swallowed, as invariant violations named by category with
  their count, in category order, for single-worker and cluster runs.

- Shutdown closes every WebSocket with 1001 `Server shutting down`, also when a
  reconnect dispersal window is set; the close reason was `Server draining`.

- A second stop signal forces shutdown, aborts open requests, and exits with status 1 instead of waiting for unfinished teardown. Cluster workers abort their own requests before exiting.
  - **Affects:** Operators sending repeated SIGTERM or SIGINT signals, including with SHUTDOWN_TIMEOUT=0.
  - **Action:** Send one signal to allow graceful cleanup; repeat only to force termination.
  - **Compatibility:** Repeated signals now end the process rather than being ignored.

- Server log lines that began with `[ws]`, `[tls]` or `[primary]` begin with `[svelte-adapter-ws/runtime.websocket]`, `[svelte-adapter-ws/runtime.tls]` or `[svelte-adapter-ws/runtime.primary]`, so a diagnostic parser elsewhere in the family no longer attributes them to `svelte-adapter-uws`; this package's `parseDiagnostic` attributes them to this adapter with the same component. The indexed message prefixes in `docs/errors.md` change with them.
  - **Affects:** Log searches and alerts matching the bare prefixes.
  - **Action:** Match the named prefix, or the error id the indexed lines carry.

- Probe GET responses use implicit length framing; HEAD keeps its explicit body length.

- Request lines retain their original boundaries across fragmented reads. Invalid
  versions are refused promptly, unreadable lines stay buffered, and forbidden
  methods retain HTTP keep-alive framing.

- Request bodies left unread after an answer are drained, including bodies
  rejected by the authentication size cap, so keep-alive requests continue
  while the body arrives within the receive deadline.

- A full request-path cache discards its oldest half
  every 60 seconds, allowing stale entries to age out after traffic changes.

- The deprecated `WS_REQUEST_ID_KEY` constant and its declaration now use
  `__adapter_uws_request_id__`, matching the native adapter.

- **A request line the family's native tier does not read is refused with
  `505`, and its connection ends.** HTTP/1.0 was served, a streamed answer
  close-delimited unless the request asked for chunked. A request whose line
  is not a method, a target that starts with `/` and `HTTP/1.1` - HTTP/1.0, a
  line with no version, `HTTP/2.0` sent as text, a version in lower case,
  `OPTIONS *`, a target in absolute form, a `CONNECT` to a host and port, a
  method or a target with a byte below SP inside it, a
  line that starts with a bare LF, a space in front of the method unless the
  target follows it at once - is now answered `505 HTTP Version Not
  Supported` and its connection closed before its method, headers or route
  count, as on the family's native tier, on the runtime and in
  `createTestServer`. Each sends the native HTML page framed by connection
  closure, including HEAD requests. The refusal is not counted
  as a request, and an HTTP/1.0 WebSocket handshake is refused the same way
  without reaching the `upgrade` hook. A `CONNECT` reads in its connection's
  line like any request: behind an answer that ends the connection it goes
  unanswered, behind one still waiting the connection closes, and otherwise
  its `405` follows the answers ahead of it, and so does a `TRACK`, a
  `TRACE` or a `CONNECT` spelled in lower case. A DEL in the method or the
  target gets the application's `400` and the connection stays open. A
  request without exactly one `Host` gets the closing `400`, a `TRACK`, a
  `TRACE` or a `CONNECT` too, ahead of its `405`. The head is read as the
  native tier reads it, so a bare LF or a header name that is not a token
  in it is a `400` at once, and a head past
  the header limit a `431`. A line with a CR before its version is held
  without an answer, unless its short suffix already rules out a supported
  version. Anything that talks
  HTTP/1.0 to the server directly stops working: nginx before 1.29.7 proxies
  with HTTP/1.0 unless `proxy_http_version 1.1` is set on every location that
  proxies to it, and a health check that defaults to HTTP/1.0, such as
  HAProxy's `option httpchk`, must be set to HTTP/1.1. `vite dev` still serves
  HTTP/1.0.
- **A request pipelined behind one still waiting for its answer closes the
  connection unanswered.** node queued it and answered both in order. Now,
  as on the family's native tier, the request behind is read once the turn
  the one ahead was handed to the application in has run its ticks and
  microtasks: if that answer has been written by then, the request is
  served, and if it is still waiting, the connection closes and neither
  request gets a byte it did not already have. The waiting request sees its
  client go, as for any disconnect, and the one behind it never reaches a
  route. A WebSocket handshake behind a waiting request is decided the same
  way. An HTTP/1.0 request behind one gets its `505` at once, an
  HTTP/1.1 request without a `Host` its `400`. A handshake later in a
  pipeline is upgraded once every answer before it is on the wire. Nothing
  behind an answer that ends the connection - a `505`, the `400` for an
  ambiguous body framing - is read: such a request ran the application
  before and its answer was dropped. A request queued behind another was
  counted in flight and never settled when its connection went, so a later
  shutdown waited out its whole budget; it is no longer counted.
- **A `Host` value that is not an authority is refused with `400`.** With no
  `ORIGIN` set the request URL is the `Host` value plus the target, so
  `Host: a/__realtime/introspect?` had SvelteKit route to a path the request
  line never named, inside the admin prefix. A `Host` that is not
  `host[:port]`, and a configured `HOST_HEADER`, `PORT_HEADER` or
  `PROTOCOL_HEADER` value that is not a host, a port or a scheme, are now
  refused with `400` on the page, admin and auth lanes and in
  `createTestServer`'s admin mirror, as on the family's native tier; pages
  answered them with a `500` and an error event before. A refused configured
  header prints one warning naming the setting.
- **A request target RFC 9112 does not allow is refused with `400`, and so is
  one that resolves onto one of the adapter's own paths.** A `#` in a target
  stayed part of the path, so `/healthz#frag` missed the probe and reached the
  app's router as `/healthz`, as did `/x/../healthz`, `/%68ealthz` and
  `/healthz/__data.json`. Each is now refused with `400`, as on the family's
  native tier, for the probes, the auth path, the waiting-room pages and the
  WebSocket path while a ceiling answers its GETs, and a `#` or a byte outside
  visible ASCII in the WebSocket handshake's query is refused as a malformed
  handshake. A raw non-ASCII byte, which node's parser already refused, now
  gets the same `Bad Request` body as every other refused target, and a HEAD
  its length alone. A static file whose name a browser percent-encodes is
  served for that spelling decoded, with an encoded `/` kept inside its
  segment so it never reaches into a directory, and a name written
  decomposed is found for its composed spelling too.
- With `precompress` enabled, a `.br` or `.gz` file is held back as a
  precompressed companion only when the file it compresses sits beside it,
  and is then served only as that file's encoded form. Any other `.br` or
  `.gz` file, such as `archive.tar.gz`, is served like any static file, and
  with `precompress` disabled none is held back; every such file was held
  back before. The build's dotfile warning follows the same rule, so it now
  lists a dot-named archive such as `.backup.tar.gz`.
- **The request id and the connection permit cross the upgrade on keys only
  the runtime can name.** `createTestServer` and `vite dev` carried a
  connection's request id to `open` on a string key, and every surface
  carried its `maxConnections` permit on one, so an accessor on
  `Object.prototype` for such a key could take the value. Each now rides a
  private Symbol, as on the family's native tier, and an application's own
  upgrade userData property of the old request-id name reaches its hooks
  unchanged instead of being overwritten and deleted. `WS_REQUEST_ID_KEY` from
  `svelte-adapter-ws/testing` is still exported and marked deprecated: the adapter no longer reads that key, and the id is read from
  `userData[WS_PLATFORM].requestId`.
- **The flow-control window narrows along a ramp as memory fills, not in one
  step.** Past a `heap_used_ratio` of 0.7 a flow-controlled connection's
  window fell from the full 256 requests to under a third at once; it now
  ramps down linearly, reaching half at the default 0.85 MEMORY threshold
  and a twentieth near the wall, as on the family's native tier. Below 0.7
  every window is the full base, as before, and between 0.7 and 0.985 every
  window is larger than it was. The knee sits below the MEMORY threshold on
  purpose: between the two, windows are already smaller while
  `platform.pressure.reason` still reads `NONE`.
- **Closing a socket refuses a code it cannot send and never splits a
  character in the reason.** `ws.end()` handed its code and reason to the
  `ws` library, which throws for a code outside the sendable ranges and for a
  reason past 123 bytes; that throw was caught as a closed socket, so the
  connection stayed open and nothing said why. One rule now applies on every
  surface, as on the family's native tier: a code outside 1000-1003,
  1007-1014 and 3000-4999, a non-number, a reason without a code, and reason
  bytes that are not UTF-8 throw a `TypeError` and leave the connection open;
  a longer reason is shortened at a character boundary and a lone surrogate
  is sent as U+FFFD. `createTestServer` no longer sends 1000 for an `end()`
  with no code, it sends no status as production does. Under `vite dev` a
  long reason no longer throws, a binary reason is sent as its bytes, and
  `ws.close()` drops the connection without a close frame, so the client
  reads 1006 rather than 1005.
- The `close` hook reads the code and reason the server sent when the close
  was the server's own, and 0 for a close sent with no code, as on the
  family's native tier, where it read the peer's reply (1005 for an empty
  close). In the simulator a close with no code reports 0 to the server and
  1005 to the peer, where it reported 1000 to both.
- On Windows, a request path that does not percent-decode is no longer
  refused by the reserved-character check, which now reads the decoded
  spelling only when there is one. GET and HEAD still get `400` from the
  static lookup; other methods reach the app's router, as they do on every
  other platform and on the family's native tier.
- An SSR response that declares a plain decimal `Content-Length` is framed by
  it, so a streamed download shows its size instead of going out chunked; the
  last declared byte is held until the body ends. A body that ends short of
  its length or runs past it has its connection closed before the length
  completes, so the client sees a failed exchange rather than a truncated or
  overlong body. A blocked write gets another 30 seconds only if its queue
  shrank during the previous interval. A stalled write closes the connection
  without a second wait. When later pipelined requests arrived in the same
  read, the connection closes without sending the responses still corked
  from that read, as the family's native tier closes inside a read. The
  mismatch is reported once per route as `runtime.ssr.length-mismatch` with
  the stable `ADAPTER-ERR-SSR-LENGTH` id, carrying the declared and observed
  lengths only. A response with no usable declaration (none, not plain
  digits, a 204, 205 or 304, or one beside a Transfer-Encoding) is framed by
  what is written: a body that ends after its first chunk goes out whole with
  its real length, and one that keeps streaming goes out
  `Transfer-Encoding: chunked`. A Transfer-Encoding the
  Response itself carries, as one relayed from `fetch()` does, is dropped
  rather than written beside that length, on the SSR lane, the authenticate
  endpoint, the admin lane and `createTestServer`'s admin mirror alike. A
  stream that enqueues strings or ArrayBuffers is written like one that
  enqueues bytes.
- **A malformed WebSocket handshake is refused with `400`, and an unsupported
  version with `426`.** One rule now applies on the runtime, `createTestServer`
  and `vite dev`, as on the family's native tier: `400` unless there is exactly
  one `Upgrade` line naming `websocket`, a `Connection` that lists `upgrade`,
  exactly one key that is the base64 of 16 bytes, and at most one version
  line; `426` with `Sec-WebSocket-Version: 13` for any version but 13. Letter
  case is ignored and only spaces and tabs are trimmed. The refusal comes
  before the capacity, origin, rate-limit and application checks, so it is
  never answered or counted as load; it is counted as
  `upgrade_rejected_total{reason="malformed_handshake"}`. A GET to the
  WebSocket path that carries a key or a websocket `Upgrade` without the rest
  of the handshake is refused the same way. Without an admission ceiling, a
  plain GET to the WebSocket path, and an upgrade to another protocol such as
  `h2c`, now reach the application instead of a `426`; with a ceiling a
  navigation still gets the upgrade hint or the capacity answer.
- **Only a GET to the WebSocket path is taken as a handshake.** A complete
  handshake on any other path or with any other method went to the upgrade
  listener, which answered `404` off the path and closed the connection; a
  `POST` on it ran the application's `upgrade` hook first and, unless the
  hook refused it, was answered `405`. It is now an ordinary request,
  answered as it would be without the upgrade headers - by the liveness
  probe, a built asset or the application, body and all - as on the
  family's native tier, on the runtime and in
  `createTestServer`, on every node release the package supports: those
  before 22.21 and 24.9, whose `http.createServer` ignores the
  `shouldUpgradeCallback` option, route the same way. A key that is not 24
  bytes long is refused `400` by the GET answer on the WebSocket path. The
  WebSocket path and the waiting room's two pages answer GET only: a HEAD to
  any of them reaches the application, and the `426` upgrade hint no longer
  carries an `Upgrade` header.
- The `bytesOut` and `bytesIn` a `close` hook reads count a text frame in
  UTF-16 code units, the `length` JavaScript reports, as the family's native
  tier counts them, where they counted UTF-8 bytes; binary frames are still
  counted in bytes. The two agree for ASCII text, and a non-ASCII frame now
  reads lower. An exact UTF-8 count would scan every frame on every send.
- `platform.sendCoalesced` queues under the `key` it is given, as the
  family's native tier does. A call without a key used to queue under its
  topic and event; such calls now share one slot. A socket that closes with
  values queued drops the whole queue at the next flush instead of keeping
  it.
- **Section 15 of `PROTOCOL.md` carries empty messages and WebSocket
  closes.** The WebTransport reliable-stream binding, which this runtime does
  not serve, carries an empty WebSocket message as a zero-length record and a
  close as a close record (`kind` `0x02`) holding the close frame's payload:
  empty, or a code and a UTF-8 reason of at most 123 bytes. A byte after a
  close record is a `PROTOCOL_ERROR`. A well-formed record whose inner
  message is malformed is now handled as on WebSocket instead of resetting
  the lane. A sender holding a message larger than it may emit resets with
  `RECORD_TOO_LARGE`, except a live relayed `game` event, which is not
  delivered, and recovery answers such a message with a truncation. The
  pending bound counts unsent bytes; an endpoint may also cap pending records
  at no fewer than 65,536, and a server bounds bytes sent but not yet
  acknowledged at no less than 1 MiB. A receiver limit is never below 125
  bytes. A client opens the stream only after the successful CONNECT
  response, and a server may refuse with `STREAM_LIMIT` one that arrived
  before it. `NO_ERROR` (`0x00`) joins the stream errors.
  The description and `x-webtransport` block of `protocol.schema.json` and
  `test-vectors/webtransport-stream.json`, now an eight-record transcript
  whose every refusal names its `check`, change with it. The WebSocket wire
  is unchanged, and section 15 stays provisional until its wire-status line
  reads frozen. Appendix D no longer links a separate protocol-compatibility
  page.

### Fixed

- Binary state values keep a leading U+FEFF in strings and object keys.
  This keeps two keys distinct when only one starts with that character.

- A built WebSocket server resolves `ws` from the adapter even when the
  package manager keeps it private. Standalone builds can still load
  `ws` and `parse5` from their own runtime dependencies.

- On POSIX, a WebSocket upgrade on the first request keeps Node's normal
  socket reads, even when the handshake spans multiple TCP or TLS reads.
  Ordinary HTTP keep-alive requests still use direct reads after the first head.

- The CRDT client and channel import the browser decoder directly.
  Browser builds no longer reach Node socket utilities through the encoder.

- The Vite plugin now builds tracing, primary initialization and waiting-room
  modules alongside handlers and metrics. Add `uws()` from
  `svelte-adapter-ws/vite` after `sveltekit()` when using Vite 8 without esbuild.

- A responsive WebSocket client stays connected when the idle timer runs
  just before its next ping is due. A pong moves the next ping deadline
  with it. Unanswered pings still expire at the configured idle timeout.

- Reject an explicit empty port in an allowed origin before URL parsing can
  erase it. This also applies to the authentication endpoint.

- A WebSocket client offering unknown deflate parameters or invalid window
  sizes can still connect. Valid small server windows remain effective.

- WebSocket option errors identify the rejected option without serializing
  its contents, including circular objects and bigints.

- Production SSR builds retain spelling suggestions for unknown plugin
  options. Production browser bundles omit the suggestion code.

- The adapter, Vite plugin and test server reject numeric compression and
  backpressure limits above 2147483647. `sendPingsAutomatically` and
  `closeOnBackpressureLimit` require booleans. Development also validates
  `closeDrainTimeoutMs` before ignoring it.

- CRDT admission validates a new item's parent against its anchors before
  applying the update. Pending edits and deletes count against the document
  budget without cloning the document for each small edit.

- Under Vite, authentication and upgrade hooks enforce the configured
  development Host policy before accepting unpinned same-origin requests.
  Non-GET upgrades receive 405. A failed message dispatch reports
  `ws.message-work.failed` and closes the affected socket with code 1011.
- Vite authentication streams request bodies to the hook and bounds unread
  uploads. Disconnected clients cancel pending response reads in development
  and on the test server's admin route. Production records escaped request
  failures in `platform.assertions` after releasing the request.

- SSR, admin and auth enforce route-specific request body budgets, including
  chunked uploads the handler leaves unread. Response writers strip
  connection-specific fields before sending the answer.

- Forwarded host, scheme and port respect `TRUSTED_PROXIES` across SSR, redirects, admin and WebSocket requests. Authentication checks the browser Origin and Fetch Metadata before accepting the legacy XMLHttpRequest header.

- WebSocket upgrade hooks set handshake headers only through the value
  `upgradeResponse()` returns; a plain object's `__upgradeResponse` key is
  ordinary data. Compression negotiates no context takeover in either
  direction. Each worker reuses up to ten reset compressors across
  connections with matching windows. Idle sockets keep no zlib streams.
  Clients can still request a small server window.

- Setting `upgradeTimeout` to zero lets asynchronous admission finish without a deadline. Cluster workers report ready when using the message-port relay. Generated builds preserve static header keys and CSS comments in configuration, and skip reserved static environment names.

- SSR shares concurrent GET renders only for matching Accept values and
  explicitly public responses. Requests with credentials, ranges, preconditions
  or cache bypass directives render independently.

- Disconnecting from the authenticate endpoint aborts the hook's request
  signal. The auth and admin endpoints cancel response streams when a client
  leaves before the answer is available or while its body is being read.

- SSR, WebSocket upgrade and auth resolve forwarded addresses through the
  configured trusted proxy chain. Alternate IPv4-mapped IPv6 spellings and
  ephemeral ports now count toward the same client rate limit.
  `TRUSTED_PROXIES` entries match those spellings too: an IPv4 entry matches
  the hexadecimal and fully expanded IPv4-mapped forms of its address, and a
  mapped range such as `::ffff:10.0.0.0/104` is accepted and matches IPv4
  peers. The one-time warning for an upgrade 429 keyed on a loopback or
  private address classifies IPv4-mapped and fully expanded IPv6 spellings
  by the address they carry.

- A `TRUSTED_PROXIES` value that is set but names no address, only commas or
  whitespace, and an entry whose CIDR prefix is empty or not plain decimal
  digits, such as `10.0.0.0/` or `10.0.0.0/0x8`, stop startup with an error
  that names the setting. The first was read as unset and an empty prefix as
  `/0`, and either trusted every peer.

- Relayed publishes whose topic, event or codec capability is longer than 65535
  UTF-8 bytes are refused at the sending worker on both relay transports and
  reported as `cluster-relay.frame-refused`. The refusal covers the coalesced
  lane too, including its frame ceiling and topic and event name limits.

- Delivery policies receive the addressed topic for `platform.requestTopic`
  with `kind: 'request'` on production, `createTestServer`, and Vite dev,
  including while the request waits. Direct `platform.request` deliveries
  retain a null topic.

- Multi-recipient Vite and `createTestServer` deliveries share one parsed
  delivery descriptor across recipients, including game, chaos, and fast-batch
  fan-out. Each recipient is still authorized independently.

- Clustered relay tracking gives streams with recent ordinal progress a
  second chance at capacity. An evicted or ambiguous stream can still cause
  a topic epoch reset and an explicit rehydrate signal.

- Game relay frames require a string or finite number when an ID is supplied.
  Omit the key when there is none: `id: null` is answered with `INVALID` and
  is not relayed.
  A serialization failure leaves the room sequence available for the next
  valid publication and delivers no partial message.

- Rate limiter `keyBy` functions group primitive results by their string
  form, so `42` and `'42'` share a bucket. `null` and `undefined` share a
  separate no-key bucket, addressed by `null` in administration calls.
  Object, function and symbol `keyBy` results are rejected, as are
  `undefined` or object administration keys and `clear('')`.

- Rate limiter administration validates ban durations and rejects extra
  arguments to `ban`, `unban`, `reset`, and `clear` before changing state.
  `limiter.ban()` takes a positive finite duration. Pass a long finite
  duration where you used `Infinity`, and `undefined` instead of `null` for
  the default.

- `platform.publish` and `platform.batch` throw a `TypeError` for a topic or
  event name that is not a string. A number was converted before.

- Compact binary decoders reject non-finite floating values and retain the
  existing nesting and value budgets.

- Presence and cursor snapshots require a confirmed base subscription when the application exports a subscription hook without observer-check support. The bundled stores retry after the base subscribe is acknowledged, including after reconnect. Unarmed public wrappers can opt in through `markSideEffectHooks(hooks, names, { observerCheck: true })` and skip side effects while `ctx.authorizationOnly` is true.

- A wire subscribe to `__presence:<topic>`, reachable when system-topic
  subscriptions are enabled, is answered with the observer decision for
  `<topic>`. The presence `subscribe` hook resolves to `null` once the tap is
  installed and its snapshot sent, and otherwise to the refusal reason:
  `INVALID_TOPIC` for a malformed or `__`-prefixed topic, the authorization's
  own reason or `FORBIDDEN`, and `RATE_LIMITED` when the socket cannot take
  the subscription. A refused check no longer leaves the subscription to the
  tap channel standing.

- Delivery authorization conformance reports use the installed package
  version unless the caller supplies a revision. Portable traces can run
  against any package version.

- Whole-session WebSocket resume honors subscription authorization when a
  subscription hook export is truthy. It filters invalid offsets and epochs,
  acknowledges empty resumes, and retains offsets for subscribe retries when
  the subscription cap prevents replay.

- Runtime metrics snapshots include attached registry instruments, including
  smooth command evictions, after registration succeeds.

- A refused WebSocket upgrade or an unanswered handshake retries even when
  the transport emits no close event. A retry resolves a fresh URL when
  `resolveUrl` is configured. A late close cannot schedule a second retry.
- `package.json` declares `sideEffects` so bundlers can omit unused browser
  client modules and retain plugins that register codecs on import.

- Certificate hot reload detects when the watched directory is removed,
  replaced or moved, even if the filesystem immediately reuses an inode.

- On production and `createTestServer`, server-initiated WebSocket closes
  (`ws.end()`) run close teardown and the application `close` hook
  synchronously while still allowing queued outbound
  bytes and the close frame to flush on the underlying socket, matching native
  WebSocket teardown timing and preventing unresponsive peers from holding
  connection permits or delaying close hooks until the transport close timeout.

- Production, `createTestServer`, and Vite dev now agree when reporting
  peer-initiated closes with codes `1012`-`1014` and `3000`-`3999` to the
  application. The close hook receives `1006` and the reason
  `Received invalid close payload`, so presence applies its configured
  reconnect grace on each surface. Adapter-initiated closes retain their
  explicit code and reason.

- If a chunked SSR response fails after writing part of the page, clients
  can receive the partial page before the connection closes. This corrects
  an empty reply seen on Node 24.22 and later releases that coalesce
  automatic chunked writes. The runtime flushes queued bytes without a
  terminal chunk and checks for progress every 30 seconds.

- In-memory presence passes `relay: false` alongside `seq: false` on both
  `platform.publishWire` and `platform.publish` so diffs and heartbeats stay
  local to the worker that owns those connections. In multi-worker clusters,
  one worker's anonymous `__conn:N` heartbeats or departures and keyed
  multi-connection leaves no longer overwrite or delete members on another
  worker.

- Outside production, an application close with code `4403` and an
  unregistered reason warns once without printing the reason.
- Presence `maxTopics` eviction removes every evicted participant's `wsTopics`
  entry (deleting empty per-connection maps and freeing `maxConnections` and
  `maxTopicsPerConnection` capacity), cancels held grace timers, folds any
  buffered leaves for the evicted topic into one immediate leave diff covering
  every visible live and held member (discarding superseded buffered joins and
  updates), runs eviction reentrancy-safely before committing new topic
  membership, and unsubscribes non-observer participants from
  `__presence:<topic>` while keeping `sync` observers subscribed.

- Plugin option and rate-limit key errors describe the kind of value supplied
  and omit the supplied contents.
- Throttle, debounce, dedup, lock, queue, session, smooth, CRDT and webhook
  controls warn once per unknown option set and treat null configuration
  values as absent. Smooth authorities and wire codecs also warn about unknown
  keys. Invalid `maxCommandsPerTick` values throw `Error`. Scheduled delays
  beyond 2147483647 ms throw during construction, including CRDT reconcile and
  finite flush delays. Dedup and session expiry, webhook breaker reset, and
  `flushTimeout: Infinity` keep their existing ranges.

- Plain ASCII keep-alive HTTP heads are scanned directly as bytes, HTTP body
  reads skip redundant PROXY preamble scans, and sockets hand reads straight
  to Node's HTTP data handler while it is the sole reader, removing the
  per-request decode and stream-dispatch overhead without affecting body or
  upgrade semantics. Windows reuses a native buffer per socket and copies each
  read before dispatch so retained bytes stay stable; paused, upgraded,
  customized, and otherwise incompatible streams retain ordinary readable
  delivery.

- Smooth authority drains continue past a failed entity. `SmoothDrainError`
  reports each failed entity and command in `failures` and includes all
  committed updates, acknowledgements and events in `partial`. Use
  `validateCommand` to refuse malformed commands before they enter the queue.

- The in-memory cursor tracker removes evicted cursors from live subscribers and
  confirms membership every 30 seconds. A dropped `join` recovers while the
  socket stays open, and clients release stale metadata after a missed removal.
  Position updates and their expiry keep their own cadence. Withdrawing a cursor
  subscription releases its viewport immediately, and each subscriber retains at
  most `maxTopics` rectangles.

- Bound cursor viewport index walks by the number of movers. Viewports outside
  the safe grid range receive the whole flush on the indexed path (512 or
  more movers). Smaller flushes cull by exact bounds.

- Cursor clients re-send the current rectangle when the snapshot catalog
  arrives after asynchronous subscription admission and after reconnecting.
  The cursor store, standalone `reportViewport()` and canvas worker remember a
  rectangle only once an open socket accepts it.

- TypeScript callers can call `cursors.detach(ws, topic)` without passing a
  platform; passing a platform as a third argument still compiles.

- Cursor roster keys use 96 random bits encoded as 16 base64url characters per
  tracking residency. An observer can follow movers tracked on separate workers
  and remove either one independently, and `maxConnections` eviction, removal
  or `clear()` ends the residency so readmission draws a fresh key.

- On reconnect, a standalone `resume` serves held topics immediately and saves
  other offsets for the next authorized subscription when subscribe hooks or
  the server grant gate are active. With any exported `subscribe` or
  `subscribeBatch` hook, the `resume` hook receives only topics the connection
  already holds. Malformed keys and unheld `__`-prefixed keys (outside
  registered plugin channels without `allowSystemTopicSubscribe`) are refused
  with a `__replay:{topic}` `denied` (`INVALID_TOPIC`) event ahead of
  `resumed`. A retryable refusal preserves the offset.

- A cursor hidden by `maxAge` reappears when the connected user moves again,
  in both the plain store and the canvas worker.

- Applications built with SvelteKit 2.0.0 start successfully on Node.

- Vite uses the adapter's WebSocket and authentication paths and rejects
  conflicting or unreadable configuration at startup.

- Legacy diagnostic parsing preserves package identity across ws, uWS, Bun,
  extensions, and realtime prefixes. Named ws prefixes identify this adapter;
  bare ws, tls, primary, pressure, worker, and group prefixes retain the uWS
  compatibility identity. The complete shared prefix inventory is packaged as
  `docs/legacy-diagnostic-prefixes.v1.json`.

- Throttling preserves finite retry budgets. A throttling response now advances
  only the reconnect delay while the finite retry budget counts actual attempts,
  so a client with a small `maxReconnectAttempts` value can retry after a
  temporary rate limit instead of immediately exhausting attempts that it never
  made. Authentication and socket-opening attempts each remain bounded at
  fifteen seconds; there is no overall reconnect deadline.

- Module-level `onRequest` handlers and pending `once` listeners follow a later
  explicit `connect()`, so replacing a connection ended with `close()` preserves
  listeners that are still active, while cleanup remains effective during
  replacement, including removal triggered by a callback, and removed listeners
  cannot reappear on the new connection. Permanent close still prevents
  implicit reconnection.

- Server-managed topic ownership applies even when an ordinary listener attached
  first, and queued, retry and reconnect subscription frames respect the current
  owner, so a frame prepared before the server claimed ownership no longer sends
  a redundant client subscription or bypasses the topic authorization model.
  Managed ownership remains in force until the final holder releases the topic
  or explicit unsubscribe clears it.

- **A Unicode-only presence identity key no longer blocks unrelated fields.**
  With a key such as `用户`, trusted server updates dropped every other name
  without ASCII letters or digits; the identity rule now reserves only the
  configured spelling when its folded name is empty. Identity keys with a
  nonempty lowercase ASCII letter/digit fold keep their existing alias
  matching, the configured key itself and other reserved names remain
  protected, and wire updates still require `clientUpdateFields`.

- Presence resolves the identity key only from an own property of the selected
  data, so an inherited value (a `constructor` or `__proto__` key, or a
  selector returning an object whose prototype carries the key) no longer
  merges unrelated connections into one user.

- Presence keeps the generated keys of anonymous members distinct across
  `clear()`. A selected identity that begins with `__conn:` is keyed as
  `__conn:user:<id>` in rosters, so it never collides with a generated
  `__conn:<n>` key; the member's selected data keeps the original id.

- `presence.join()` and `cursors.update()` throw `TypeError` for a topic
  containing quotes, backslashes or control characters before retaining any
  state, and the presence and cursor snapshot handlers ignore such a topic. A
  publication failure on one topic no longer stops presence diffs and
  heartbeats or the cursor flush for the other topics.

- The CRDT channel rejects a `reconcileIntervalMs` above 2147483647 ms
  before it can overflow the timer into a 1 ms reconcile loop. Negative,
  nonnumeric and nonfinite values also throw.

- A worker-rendered cursor canvas whose mount fails (a throwing worker
  constructor or canvas transfer) releases its mount reference, status
  subscription and topic, so the canvas can mount again, and a stale cleanup
  from a failed mount no longer tears down a newer one.

- Presence and cursor client helpers no longer reopen a connection closed with
  `close()`. Their sends, viewport reports and worker mounts stay offline until
  the app calls `connect()` again, and then use the new connection.

- `onReplay()` resumes an unanswered replay after a reconnection or an
  explicit replacement connection, asking from the last delivered replay
  sequence under a new request id and ignoring frames for the old one. A
  replay store created after `close()` no longer reopens the connection.

- Directed sends refused by backpressure no longer increase close-hook message
  or byte counters. Queued frames remain counted across production and testing,
  including wire batches, filtered sends, reconnect advice, game delivery and
  requests.

- Test-server wire broadcasts no longer inflate close-hook traffic counters;
  directed sends and wire-id announcements remain counted, including with
  outbound fault injection.

- Test-server topic broadcasts and packed batches also remain outside
  close-hook traffic counters when outbound fault injection walks individual
  subscribers; delivery, filtering, drops, and delays retain their existing
  behavior.

- `createTestServer` and Vite development subscription registries no longer
  charge or release a production worker's subscription total when both are
  loaded in one process; their memberships settle with the connection on close.

- In Vite development, `platform.requestTopic` sends to the open adapter sockets
  subscribed to the topic, so subscribers that already closed are skipped, and
  topic batch broadcasts stay out of close-hook traffic counters as they do in
  production.

- Malformed upgrades and disconnects cannot end the Vite dev server. Invalid
  WebSocket request targets receive 400, and a peer reset while the handler
  loads or its asynchronous upgrade hook runs closes only that connection,
  leaving the same server available for later clients without restarting the
  development process or losing other live connections.

- Extra entries load through symlinked project paths. A project reached through
  a symlink or Windows junction could import a nonexistent startup file after
  Rollup sanitized an extra entry name; the adapter now matches entry chunks by
  their real paths. Direct paths, startup order and generated import quoting
  are unchanged.

- A failed logger no longer lets a WebSocket hook failure escape. When an app
  or APM replaced `console.error` with a throwing function, the hook boundary
  could stop before closing the failing connection or completing close
  cleanup; logging failures are now contained while normal hook failure
  handling continues. Hook failures keep their existing 1011 close codes and
  reasons, and a failed close hook still allows connection cleanup.

- `platform.trace.withContext(null, fn)` clears inherited trace context across
  async work and suppresses the connection fallback. Development and testing
  expose the same context boundary.

- A custom runtime environment whose timers supply `setImmediate` without
  `clearImmediate` no longer has its handles passed to Node's canceller; the
  optional `RuntimeEnv.timers.clearImmediate` cancels a check-phase callback.

- `platform.sendWireBatch` rejects invalid codec payloads before binary
  admission. A codec returning an object, Promise or other non-byte value could
  announce a wire id before frame construction failed, or have its value coerced
  into unexpected bytes; the call now throws `TypeError` before announcing or
  constructing that frame, on the production runtime and under
  `createTestServer`. Valid payloads, including `Buffer` and byte-array views
  from another JavaScript realm, keep their bytes; nullish results keep their
  fallback and codec exceptions propagate unchanged. A failure on a later entry
  leaves earlier entries sent.

- Wire sends and publishes reject invalid codec payloads before binary
  admission. A codec returning an object announced a wire id before frame
  construction failed; an array or string could instead be coerced into
  unintended bytes, so `sendWire`, `publishWire` and `publishWireBatch` now
  throw `TypeError` for a non-nullish result that is not a `Uint8Array`, on the
  production runtime and under `createTestServer`. Valid bytes, `Buffer`, views
  from another realm and nullish fallback keep their behavior; earlier
  deliveries and publish bookkeeping are not rolled back. On the production
  runtime an exception thrown by a codec's `encode` from `sendWire` or a
  stateful `publishWire` now propagates to the caller instead of degrading that
  frame to JSON, and a connection whose `onAttach` returned null receives the
  codec's baseline binary encoding instead of JSON, as under `createTestServer`.

- A worker that re-encodes a relayed `publishWire` for its own binary-capable
  subscribers contains the failure of a codec that throws or returns something other than a
  `Uint8Array`, `null` or `undefined`. The connections the codec failed for
  receive the frame's JSON envelope, and the failure no longer escapes into
  the relay receive, so the worker and both relay transports keep running. A
  stateless or baseline codec is tried again on the next frame; a connection
  whose own stateful codec state the failed encode may have advanced stays
  on JSON for that capability until it reconnects. The failure is reported
  as `relay.codec.failed` with the stable `ADAPTER-ERR-RELAY-CODEC-FAILED`
  id, naming the codec capability, the failure kind (`encode-threw` or
  `invalid-payload`) and the number of connections affected, without the
  codec's error text. The first failure of a codec and failure kind is
  reported at once; later ones in the following 60 seconds are counted, and
  if there were any, one summary event whose `repeated` attribute counts
  those frames closes the minute. A worker tracks at most 1024 codec and
  failure-kind pairs. The oldest pair leaves the lookup table at capacity,
  but its pending count still appears in the scheduled summary.
  `createTestServer`'s relay receive behaves the same.

- `platform.publish` and `platform.publishBatched` serialize the payload before
  stamping a sequence number. A value the envelope cannot carry (a `BigInt`,
  function, symbol, cycle or throwing `toJSON`) still throws `TypeError`, but no longer consumes a
  seq or raises the topic's recovery watermark, so the next publish carries the
  next contiguous seq. A batch whose later entry is refused stamps none of its
  entries. Applies on the production runtime and under `createTestServer`.

- Retire wire topic IDs when their announcement is refused, so another codec on
  the same connection announces a fresh ID before sending binary. The testing
  server follows the same rule.

- Static `If-None-Match` uses weak comparison against the selected representation, so its quoted tag revalidates with or without `W/`, including lists. `If-Match` retains exact issued-tag matching across codings.

- Prerendered filenames written with decomposed Unicode now receive composed clean-path aliases and the matching trailing-slash policy, so their browser URLs serve the indexed page through either file-style or directory-style prerendered output. Raw names remain available; a real name wins over a generated alias, and normalization to plain ASCII adds no alias.

- On Windows, an encoded GET or HEAD for an indexed static file whose name holds a tilde and characters browsers percent-encode, such as `Übersicht~v2.pdf`, serves that exact file from the startup cache; it was refused as a possible short name. Unindexed short names and alternate streams still receive 400, as do encoded entries into reserved adapter paths.

- Static and prerendered lookups decode every escape in a target except
  `%2F`, which stays inside its path segment: `/a%2Fb.txt` never serves
  `a/b.txt`, a prerendered page is not found through a `%2F` in place of its
  slash, and a file literally named `a%2Fb.txt` answers to that target. A
  target's escapes are decoded first, so `label%20name.txt` serves
  `label name.txt` when both files exist, and the file literally named
  `label%20name.txt` answers to `label%2520name.txt`.

- Large static responses resume from the shared cache under socket backpressure, avoiding a full unsent-body copy for every slow reader while preserving complete ranges and encoded bytes. Under native TLS a body over 1 MiB is handed to the socket one slice at a time, so a stalled reader no longer holds an encrypted copy of the whole body.

- Static plain text, CSV, Markdown, HTML, CSS, JavaScript, calendar, WebVTT, and YAML responses declare UTF-8 so non-ASCII text decodes correctly. XML and RTF retain their own encoding declarations.

- A WebSocket connection whose setup fails after the upgrade no longer leaves its idle-timeout timer running.

- A request body read that a client abandons partway through, in an `authenticate` hook or an SSR route, rejects with the `Request aborted` error, as on the native tier, instead of the parser's `aborted` reset error.

- An `authenticate` hook that throws a value that cannot be inspected, such as a revoked proxy or an object with a throwing prototype trap, is answered with an ordinary 500 instead of ending the process.

- Cookies set from an `authenticate` hook, in production and in Vite development, refuse unpaired UTF-16 surrogates in the name, an unencoded value, the domain and the path, and accept only a finite native `Date` as `expires`, formatted through the native Date method so an overridden or duck-typed `toUTCString()` cannot supply header bytes. Such a cookie fails the hook with a 500 before any cookie is written.

- `Date` is reserved for the server in WebSocket handshake headers: `upgradeResponse()` rejects it case-insensitively, and the runtime's own pre-write check refuses it with the hook-error 500. The 101 and every refusal on the WebSocket path carry the server's own `Date`, in production and in `createTestServer`.

- Every `426` from production, `createTestServer` and Vite development, including the plain-navigation `426` on the WebSocket path, carries `Upgrade: websocket` and `Connection: Upgrade`.

- Vite development rejects authentication endpoint preflights before app-wide CORS can approve them. Exact custom auth paths retain the production `405` response without changing CORS on other routes.

- A WebSocket connection whose setup fails after the upgrade never runs the
  application `close` hook, however late in setup the failure lands, so the
  close hook stays paired with connections whose `open` hook could run.

- Node validates request framing on the original header and chunk bytes. Every
  route checks framing before dispatch, including probes and static assets.

- Runtime proxy warnings name the configured environment prefix in their explanations and suggested address, hop-depth, and trusted-proxy settings.

- Non-string `envPrefix` values fail adapter configuration instead of producing different environment lookups in development and production.

- On a node whose HTTP parser binding lacks `execute`, an HTTP/1.0 request
  pipelined behind another answer gets its `505` instead of crashing the
  process. In that mode a `505`, `400` or `431` written for a request later in
  a read replaces the answers held from that read, an HTTP/1.0 `TRACK`,
  `TRACE` or `CONNECT` gets the `505` wherever it sits in the pipeline, and a
  head past node's header limit gets the native `431` page.

- Local smooth reconciliation applies the existing `snapSpeedPerSec` policy to
  authoritative placements. A correction far beyond recent commanded speed snaps
  to the reconciled state, clearing the correction and render sweep while
  retaining the unacknowledged replay tail; ordinary corrections still ease.
  Full sync, reset and prediction overflow clear the recent command-speed
  baseline, and `0` disables the check for local and remote motion.

- The smooth client paints the frame that ends a local correction or sweep, so a
  locally driven entity comes to rest on its settled position.

- `sendCoalesced` drops and reports every thrown serialization value, including
  strings and null, and keeps a thrown native error's identity when it throws to
  the caller; any other thrown value reaches the caller as a TypeError. Values
  flushed immediately still throw to their caller.

- `sendCoalesced` rejects invalid topic and event names before queueing, even on
  a backpressured socket, and preserves an existing value for the same key.

- `sendCoalesced` contains reentrant sends from `toJSON`, discards superseded
  frames before sending, retains newer queued values when a send meets
  backpressure, and bounds repeated requeues per pass, continuing on a later
  turn while the connection stays open.

- A queued `sendCoalesced` value that cannot be serialized is reported through
  the operational sink as `ws.send-coalesced.unserializable` with the stable
  `ADAPTER-ERR-COALESCED-UNSERIALIZABLE` id, the connection requestId, private
  references for key, topic and event, and bounded error details, instead of a
  plain console line. Without a custom sink the record still prints to console.

- A rejection from an asynchronous group `onJoin` is reported through the
  operational sink as `group.async-on-join.rejected` with the stable
  `ADAPTER-ERR-GROUP-ASYNC-ON-JOIN` id instead of a plain console line. The
  configured sink receives a bounded error projection. The default console
  prints only the stable identifier for hook failures. Group names stay out
  of thrown errors. An async hook still fails synchronously with
  `group: onJoin must be synchronous`, and the late rejection is contained.

- Membership installed by a pending subscription hook does not grant observe or recovery access until authorization succeeds. Strict subscription policy is checked again after asynchronous hooks settle.

- Reused upgrade-hook data retains application fields while each connection receives fresh adapter state.

- A request body that arrives slower than 16 KiB/s closes its connection. The
  10-second receive deadline restarts for every 160 KiB the client sends and
  again when the answer is sent, whether or not the application reads the body.
  A body refused on its declared length closes the connection 10 seconds after
  the 413 unless it has ended. A read still pending when the deadline closes the
  connection rejects.

- WebSockets admitted by pending upgrade hooks close cleanly during shutdown.

- A WebSocket whose connection setup fails after the handshake is closed with
  1011 `Connection setup failed` instead of being dropped without a close frame.

- Awaiting `shutdown()` keeps the process alive until the WebSocket drain has
  finished; the process could exit with the shutdown still pending.

- Parser-level 400 and 505 responses use the native HTML body and connection-close
  framing, including HEAD requests.

- Anonymous HEAD requests cancel their response bodies unread and do not share
  rendered bodies with other requests.

- Corrupt subscription registries are normalized to an empty Set before close hooks.

- Generic HTTP parser refusals include the native Bad Request HTML body, including when they replace earlier buffered answers.

- Ready SSR bodies remain complete and retain length framing before a pipelined request closes the connection.
- Application HTTP responses retain one native Date field. Invalid final status
  codes yield a clean server error, and bodyless responses omit unsafe declared lengths.
- Memory pressure metrics omit unavailable readings and retract obsolete cgroup samples. Custom gauge registries can implement `remove()` to clear their samples. Cgroup measurements follow changing limits and retain the last known wall through temporary read failures.

- Deferred SSR and SSE bodies flush ready first bytes before later producer work. Disconnects cancel and release response readers, including after completed POST bodies and when source cancellation never settles. Ready finite bodies retain length framing and compression.

- Response streams preserve exact buffer/view bytes and UTF-8 strings. Invalid chunks cancel their producer. Single-string bodies now qualify for dynamic compression with the existing credentialed-response protection.

- When SSR compresses a response body, a strong `ETag` the app set is sent
  with a `W/` prefix, since the compressed bytes are not the bytes it names.
  A weak tag is sent unchanged, and an uncompressed response keeps its tag
  as set.

- Static assets omit Last-Modified for future or pre-1900 file timestamps while retaining their ETag.
- Static date preconditions accept the three HTTP date formats and ignore invalid dates, including years before 1900. Two-digit years follow the rolling 50-year boundary.
- Immutable assets evaluate entity preconditions: `If-None-Match: *` returns 304, `If-Match: *` succeeds, and specific or empty list entries cannot match an absent validator.
- With a `paths.base` set, files under `_app/immutable/` are served with
  `cache-control: public, max-age=31536000, immutable`, as they are without
  a base path; they were served with the revalidating cache policy of other
  static files.

- The HTTP server closes after the request carrying a `Connection: close`
  token, including when it appears in a list or repeated field.
  Missing and duplicate Host refusals now use the same response bytes whether
  an earlier response is buffered or already complete.

- Request bodies remain readable after the response finishes, including bodies
  first read later. Unread bytes drain so later requests can continue.

- A malformed WebSocket-path request carrying a 24-byte key records a rejected upgrade duration and no HTTP request metric, matching the native route. Other malformed handshakes retain HTTP metrics.

- Oversized request heads return one complete HTML refusal, including split request lines. Ordinary HTTP handling remains available when native parser internals are absent.

- Module client stores, accumulated helpers and binary ingress handles follow
  explicit connections created after close. Implicit store and plugin access
  after close stays inert, while connection-bound stores remain bound.

- Invalid-target refusals preserve GET bodies and bodyless HEAD framing when the HTTP connection is reused.

- When buffered static, realtime or probe responses exceed 16 KiB in one
  socket read, the client receives them before a later parser refusal. If the
  responses still fit in the buffer, the client can receive only the refusal.

- WebSocket upgrades are admitted while the server drains. Pending upgrade hooks can complete, and refused handshakes retain their HTTP connection after the listener closes.

- Long HTTP pipelines no longer accumulate connection close listeners or emit
  listener-limit warnings; aborted queued requests still settle once.

- Test server unmatched routes return `404 File Not Found` with the complete
  HTML body, including HEAD and WebSocket navigation without an admission limit.

- Parser refusals over TLS no longer terminate the server while an earlier
  response is still being written.

- Vite subscriber iteration passes the adapter socket and its user data to callbacks, so matching subscribers can be inspected and sent messages without throwing.

- Incomplete request heads no longer time out an active SSE stream or delayed HTTP response.

- Replay stores report standalone and inline truncation once per outstanding
  request. Recovery invalidation clears offsets while retaining their server
  generation, and unanswered recovery holds speculative live progress until
  its matching acknowledgement. Queued retries retain only wanted topics and
  cannot outlive their socket or subscription.

- Authentication rate-limit refusals round fractional windows up before jitter so `Retry-After` contains whole seconds.

- Client socket closes report `disconnected` before the closing handshake ends.
  `send()` returns local socket admission as a boolean while preserving
  serialization and transport exceptions. Delayed callbacks cannot overwrite a
  replacement connection or its subscription retries.

- Auth preflights send `x-requested-with: XMLHttpRequest`, allowing the bundled
  client to connect when `Origin` and `Sec-Fetch-Site` are absent. Custom
  middleware checking the previous `svelte-adapter-ws` value must accept
  `XMLHttpRequest`.

- The Vite plugin uses the adapter's `envPrefix` for the authentication request URL and both same-origin checks. A configured prefix ignores bare `ORIGIN`; an empty prefix keeps using it.

- Error reference entries follow the shared catalog order and include the previously
  missing cluster operator link.

- The test server answers invalid admin response statuses with a clean 500,
  matching production without carrying headers from the refused response.

- Incoming header values now use the native UTF-8 string decoding before application validation; WebSocket routing retains the original key byte count.


- Repeated Host fields now receive a closing 400 before routing, matching the native parser.
- Requests pipelined over TLS remain readable while earlier completed responses drain.

- Requests pipelined behind the first declined upgrade remain readable when another component attaches a TCP or TLS data listener.

- Malformed headers after a declined upgrade receive a 400 response and close the connection instead of silently stalling.

- **An SSR stream that fails in a later turn than its request's own, right
  after its last writes, delivers them before the cut.** A source that
  errors, or hands over a chunk that is not bytes, in the same tick as
  chunks the writer had just written had its connection closed while node
  still held those writes, so the client got nothing at all, not even the
  status line, where the native tier had already sent them. The bytes
  written before such a failure now go out first, and the chunked answer is
  cut before its terminal chunk.
- **Under `vite dev` over HTTPS the WebSocket, the auth endpoint and the
  dashboard accept a browser's requests.** Under `server.https` the plugin
  refused the browser's WebSocket, and over HTTP/2, which Vite 7.2 and later
  always speak there, its auth and dashboard requests; the auth hook also got
  `/` as its `url` and ran for `/__WS/AUTH` too. The dev auth lane now writes
  a hook's Response as production does, and the auth and dashboard mounts
  answer only their own paths.
- **A header value past ASCII goes out as its UTF-8 bytes.** node writes a
  header value one byte per character, so `x-note: café` went out as the
  single byte `e9`, and a character past U+00FF was answered with a `500`.
  Every lane that writes an app or configured header - pages, the auth
  endpoint, the admin route, the waiting-room renderer, built assets and
  `createTestServer` - now writes the value's UTF-8 bytes, as the family's
  native tier does, a lone surrogate included. A control character is still
  refused. A Response whose status node cannot write, or that carries a header
  node refuses, is answered as a failure of its lane, with a `500` that
  carries none of its headers or cookies; a page's now carries the request
  id and reports `runtime.ssr.failed`, where it answered with the error's
  text.
- **A static download whose file name is not ASCII is served.** Its
  `content-disposition`, and a `staticHeaders` or `staticCacheControl` value
  past U+00FF, failed the answer with an exception nothing caught, which ended
  the worker on the first request for the file.
- **A failing `open`, `drain` or `close` hook costs one connection, not the
  process.** These hooks are called from a transport callback and never
  awaited. A synchronous throw was caught and printed with a line of this
  adapter's own, but a returned promise that rejected went unhandled, which
  is fatal under node's default policy, and a failing `open` or `drain` left
  its connection open. They now run inside the family's hook boundary: a
  throw or a rejection from `open` or `drain` closes that connection with
  1011 and is printed as `ADAPTER-ERR-OPEN-HOOK` or `ADAPTER-ERR-DRAIN-HOOK`,
  and one from `close` is printed as `ADAPTER-ERR-CLOSE-HOOK` while the
  connection's own teardown still runs. The `then` read sits inside the same
  guard as the call, so a returned value whose `then` getter throws is
  contained too. `createTestServer` and `vite dev` contain `open` and `close`
  the same way; under `vite dev` a throwing close hook also skipped removing
  the connection from the dev server's live maps.
- **A `sendCoalesced` value JSON cannot carry no longer ends the process.**
  Serialization waits for the flush, so a value queued behind backpressure
  was first serialized from the drain callback, where a BigInt, a cycle or a
  throwing `toJSON` was an uncaught exception. Such an entry is now dropped
  and reported as `ADAPTER-ERR-COALESCED-UNSERIALIZABLE` while the rest of
  the queue goes out, and a value that flushes at once still throws to the
  caller, as `send` does. A function or a symbol, which the serializer turns
  into nothing, is refused the same way. An older queued entry that fails no
  longer throws out of a later, unrelated `sendCoalesced` call.
- **`createTestServer` has `sendCoalesced` and runs the `drain` hook.** Its
  platform had no `sendCoalesced` and its sockets never signalled a drain, so
  a suite using either met a missing method or a hook that never ran. It now
  queues and drains on real backpressure the way production does, through
  the outbound chokepoint so chaos scenarios apply, and runs the app's
  `drain` hook inside the lifecycle boundary. `vite dev` still sends each
  coalesced value at once and never calls `drain`.
- **A plugin's tracked join of a shared topic joins its own server's
  cohort.** `trackedSubscribe` and `trackedUnsubscribe` reached the
  shared-fan-out cohort through one process-wide hook that only the
  production runtime installed, so `createTestServer` never cohorted a
  plugin's join of a shared topic, and two servers in one process shared
  whichever hook was installed last. Each surface now carries the join and
  leave on its own platform. A tracked leave that lands after its socket
  closed no longer releases the shared wire-id reference the close already
  released, which dropped the id from under the members that remained.
- **Message data JSON has no form for is refused, never put on the wire.**
  A function or a symbol serialized to `undefined`, and every envelope
  builder concatenated that into the frame as `"data":undefined`, which no
  client can parse. `publish`, `send`, `sendTo`, the batch lanes, the
  `sendWireBatch` JSON envelopes and the game lane now throw a `TypeError` to
  the caller for it, as they already did for a BigInt or a cycle, on the
  runtime, `createTestServer` and `vite dev`.
- **A connection attempt the network never answers is abandoned and
  retried.** A WebSocket handshake or an auth preflight that got no response
  at all - no open, no error, no close - left the bundled client in
  `connecting` indefinitely, as on networks that silently drop traffic
  (captive portals, broken proxies, mobile handovers). Each attempt is now
  bounded at 15 seconds and then handed to the usual reconnect path; the
  bound is internal, and the backoff, `maxReconnectAttempts` and the failure
  classes are unchanged.
- **A rate-limited auth preflight no longer closes the client for good.** The
  bundled client read every 4xx from the preflight as a verdict on the user,
  so a `429`, which clients behind one address earn together, marked them all
  permanently closed until a reload. A `429` now backs off like a throttling
  close: the failure store reads `class: 'THROTTLE'` with
  `kind: 'auth-preflight'`, and the reconnect waits no sooner than the
  `Retry-After` the server sends, capped at five minutes. The preflight's
  `429` now carries `Retry-After` of about one `authPathRateLimitWindow`,
  jittered. Every other 4xx is still terminal and 5xx still retries.
- **The error reference quotes a message prefix that carries backticks
  intact.** `docs/errors.md` put each prefix in a single-backtick code span, so
  a prefix with backticks of its own, as `ADAPTER-ERR-METRICS-MODULE-SHAPE`'s
  has, closed the span early and the rest spilled out as prose. Each span's
  fence is now one backtick longer than the longest run inside it.
- **The control-channel ceiling documents its worst case.** The README
  quoted a subscribe batch of short topics, about twelve times amplified, at
  one frame more than this runtime sends. Filling the 256-topic cap and
  padding with empty entries, each denied on its own, is twenty-one times:
  measured on this runtime at 2,466 frames and 174,956 bytes for an
  8,175-byte request, so the 4 MiB per 10 s ceiling is reached from about
  20 KB/s of inbound rather than 34. The ceiling itself is unchanged.
- **`sendWireBatch` reports a dropped last frame.** When the codec declined
  the batch and the binary frame for the final entry was dropped, the call
  returned 1, as if everything had gone out; it now returns 2, on the
  production runtime and under `createTestServer`. A dropped frame followed by
  entries that fall back to JSON still reports the status of the last send.
- **`platform.assertions` is declared for TypeScript.** The per-category
  invariant-violation counter exists on every surface's platform and is
  documented, but the `Platform` type did not declare it, so a TypeScript app
  reading it failed to compile. It is declared as a read-only `Map`;
  `introspect().assertions` keeps its plain-object type.
- **A long diagnostic message parses back.** A message past 512 characters
  was cut after its whitespace was collapsed and trimmed, so a cut landing
  just past a space left a trailing one, and `parseDiagnostic` from
  `svelte-adapter-ws/observability` refused the line `formatDiagnostic` had
  just written. The message is trimmed again after the cut.
- **`vite dev` no longer withholds an echo that production delivers.** The dev
  plugin read `options.excludeWs` on `platform.publish`, and through it on
  `batch` and on the per-event fall-back `publishBatched` takes for a disjoint
  batch, while production reads no exclusion on any of those. An app developed
  against the dev server saw the sender suppressed and got the echo under
  `npm start`, with nothing to notice in between - and dev was not even
  consistent with itself, since the batched fast path never excluded.
  Exclusion stays declared and implemented on `publishWire` and
  `publishWireBatch`, which honour it in dev exactly as before; in production
  the same option also covers the envelope a codec falls back to when it
  declines a frame, which is the supported way to skip the sender without a
  binary payload.
- **`vite dev` refuses the seq values production refuses.** The dev plugin
  stamps no `seq` and read none on `platform.publish`, so `{ seq: 'x' }`, a
  zero, a negative or a fraction delivered under `vite dev` and threw a
  `TypeError` under `npm start`. Every dev lane now runs the value check
  production runs before it admits - `publish` and the wire lanes through the
  delivery seam, `batch` and `publishBatched` over every message before the
  first goes out - so a bad value throws the same error on both servers, with
  nothing of a batch delivered. The publish lanes in dev still stamp no seq on
  the values they accept; the send lanes carry an explicit one as before.
- **The liveness and readiness probes answer HEAD.** `healthCheckPath` and
  `readinessCheckPath` answered GET only, so a HEAD probe - the default for
  HAProxy's `httpchk` and for most uptime monitors - fell through to the
  app's router and was answered by its 404, which a balancer reads as an
  unhealthy instance. Both probes now answer HEAD with the GET status, the
  body's length and no body; `createTestServer` registers the same pair.
- The runtime's probe answers no longer carry `content-type: text/plain`.
  The length is their only header, as on the family's native tier and in
  `createTestServer`.
- **`bytes=-0` is answered 416, not with the whole body.** The range parser
  read a zero-length suffix as malformed, and a malformed Range is ignored, so
  a request for the last zero bytes got a 200 with everything. RFC 9110 14.2
  makes a suffix range satisfiable only with a non-zero length; the parser
  (`utils/byte-range.js`, the family's own) now reports it unsatisfiable, and
  the static lane answers `416` with `Content-Range: bytes */N` against the
  negotiated representation's length. `bytes=-` stays malformed and ignored.
- **A 304 carries the app's configured headers.** The revalidation response
  was assembled from four named fields (`ETag`, `Vary`, `Cache-Control`,
  `Last-Modified`), so every `staticHeaders` entry - HSTS, CSP, frame and
  referrer policy - was absent on every revalidation, and a client that
  revalidates on each navigation saw its security policy once. The 304 now
  writes the representation's 200 header tuples - validators, caching
  directives and every configured entry; `Content-Type` and `Content-Length`
  are written only beside a body - less the fields that describe the body it
  does not carry
  (`Content-Encoding`, `Content-Disposition`; RFC 9110 15.4.5), baked per
  representation at index time so the revalidation path stays one
  `writeHead`.
- **Accept-Encoding is negotiated by its weights.** The static lane and the
  single-chunk SSR lane honoured a `q=0` refusal but did not rank the rest,
  so `gzip;q=1, br;q=0.5` got brotli, and a header without weights was
  matched by substring, so `BR` got identity and `x-gzip` got gzip.
  `utils/content-coding.js`, the family's own, reads the list as RFC 9110
  12.5.3 does: coding names are whole tokens compared case-insensitively, an
  unlisted coding is acceptable only through `*`, `q=0` refuses, the highest
  weight wins and brotli breaks a tie; identity stays the fallback even under
  `identity;q=0`.
- **A prerendered trailing-slash redirect is percent-encoded, and a route
  named past Latin-1 no longer takes the process down.** The lookup matches
  the DECODED path and wrote it verbatim into `Location`. node writes a header
  value as Latin-1, so a route named `café` redirected with the raw byte
  `0xE9` in the header rather than a request target, and it refuses a
  character past Latin-1 outright, so a trailing-slash request to a route
  named `łódź`, or a bare request to a directory-style route named `żółw`,
  threw `ERR_INVALID_CHAR` out of the request listener, where nothing caught
  it. The target is now spelled as a request target
  (`utils/location-target.js`, the family's own), path segments and query
  alike, so the redirect lands on the lookup that issued it.
- The static lane's empty answers - the 412, the 416 and both prerendered
  trailing-slash 308s - carry `Content-Length: 0`. node builds the header
  block at `writeHead`, so without the length a GET got them
  `Transfer-Encoding: chunked` with a terminating empty chunk and a HEAD got
  no length at all, where the family's native tier writes the zero length.
- **Generated application answers carry their body length.** The authenticate endpoint's
  401, 403, 413, 429 and 500, a Response its hook returns, the socket path's
  capacity 503, the waiting room's poll answers, the SSR lane's two
  generated 500s (a header node refuses to write, a body already read) and a
  whole SSR body with no declared length (most endpoint Responses)
  went out `Transfer-Encoding: chunked`, since node frames a `writeHead`
  that names no length that way. Each now carries its length, as the
  family's native tier derives it from the body.
- **A 204, 304 or HEAD says only what it may about its length.** RFC 9110
  8.6 forbids `Content-Length` on a 204 and allows it on a 304 only when it
  names the 200's content length, and a HEAD's may only name the GET's. The
  SSR lane, the admin lane, the authenticate endpoint and `createTestServer`'s
  admin mirror now apply one rule: a 204 reports none (an app's own
  `content-length: 0` was written through), a 304 or a HEAD reports the
  length the app declared or none (the admin lane answered a HEAD with `0`
  and dropped a 304's declared length), and every other bodyless answer
  reports zero. A credentialed HEAD to a page or endpoint no longer reads
  the body SvelteKit renders for it: the headers go out with the declared
  length and the body is cancelled unread. Anonymous HEAD requests follow
  the same rule and do not enter response deduplication.
- **An uncredentialed page that streams strings or ArrayBuffers is no longer
  corrupted.** The request-dedup leader, which buffers an anonymous GET
  render it may share, copied an ArrayBuffer or a DataView into its
  buffer as zeros and a wider typed array as the wrong bytes, answered a
  string chunk `500`, and never counted a string toward its 512 KiB sharing
  cap, so a long string stream was held whole before failing. It now reads
  every chunk the way the response writer does, and hands a body past the
  cap to the writer as the chunks it read, so a body of one string chunk goes
  out uncompressed on every path, as the writer sends it.
- **A header node refuses to write is answered `500` on every lane, framed
  for the body it carries.** An SSR Response carrying such a `Set-Cookie`
  value got no answer at all and the connection waited for the client to give
  up; so did a waiting-room page whose renderer returned such a header, in
  the runtime and in `createTestServer`. A relayed `204` or `304` from the
  authenticate hook or the admin handler, and the authenticate endpoint's
  implicit `204` carrying a cookie set with a name or domain past U+00FF,
  were answered with a `500` whose declared body never came, because node
  had already settled that no body follows, and a relayed
  `connection: close` beside the refused header dropped a pipelined request
  behind it. Headers are now checked whole, then set, before the status is
  written, so a refusal commits nothing, and the answer is the lane's own
  `500`; `createTestServer`'s admin mirror and waiting room answer the same
  way. A relayed `Trailer`, which node refuses on an answer it does not
  stream chunked, is dropped there with the other framing headers the writer
  owns, and kept on an SSR answer node streams chunked.
- A `413` the adapter writes reads `Content Too Large`, as RFC 9110 and the
  family's native tier name it, where node's default wrote `Payload Too
  Large`, and the `500` that follows a relayed header node refuses reads
  `Internal Server Error` rather than `OK`.
- **The authenticate endpoint answers as the family's does.** The URL handed
  to the hook is built on `ORIGIN`, or on the configured `PROTOCOL_HEADER`,
  `HOST_HEADER` and `PORT_HEADER`, where it was the raw Host, and carries a
  query only when there is one (a bare trailing `?` is dropped); a header value
  no origin can be made of, or a Host the URL parser cannot read, is refused
  400 where the second was a 500. A declared body past the 64 KiB cap is
  refused 413 before any of it is read, and the body now streams into the
  Request, so an undeclared oversized one is refused only when the hook reads
  past the cap. A rate-limited preflight says `Too many authentication
  requests`, and the `adapter.http.websocket-authenticate` span opens when
  the hook runs rather than for every request to the path.
- A realtime build prints the family's endpoint lines at boot, ahead of the
  admin route's: `WebSocket auth endpoint registered at <authPath>` when the
  app exports `authenticate`, `WebSocket endpoint registered at <path>`, and
  `Client must match: connect({ path: '<path>' })` when the path is not
  `/ws`.
- **A request that frames its body two ways is refused, and its connection
  ends.** Every route, including built assets and health probes, returns
  `400` and closes for an empty `Transfer-Encoding`, alone or alongside
  `Content-Length`. Node versions that reject the request during parsing
  send the HTML error page before the admin or upgrade handler runs.
  On versions that pass it through, the admin endpoint returns plain text
  and the handshake increments `upgrade_rejected_total{reason="ambiguous_framing"}`.
  Only requests that reach the upgrade handler increment this counter.
  A coding list such as `gzip, chunked` also gets a closing `400`.
  A repeated `Authorization` or `Origin` gets a `400` and keeps the connection open.
- **An app that stops reading a request body no longer takes the process
  down.** The body stream fed from node's request kept pushing the bytes
  still arriving into a stream the app had let go of - `request.body.cancel()`,
  breaking out of `for await`, or cancelling a reader after a read - and the
  push threw inside the request's event listener, where nothing catches it.
  The rest of the body is now discarded and the connection reaches its next
  request. SSR routes and the authenticate hook share this stream.
- A WebSocket handshake refused before its header set is read - under
  siege, at a full handshake gate or connection ceiling - opens its
  `adapter.websocket.admission` span under the trace context the client
  sent, where it opened a root span; a deferred-overflow refusal is
  parented on the collected headers.
- **A throwing or rejecting `unsubscribe` hook no longer takes the
  connection or the process down.** The hook was called bare, so a
  synchronous throw escaped the message handler and an async hook's
  rejection went unhandled, which is fatal under node's default policy. It
  now runs behind a guard that catches the throw and attaches a rejection
  handler to a returned thenable, reporting either once as
  `ADAPTER-ERR-UNSUBSCRIBE-HOOK` with the topic and the connection's request
  id; the hook is still not awaited, and the `unsubscribe` type admits a
  promise return. `createTestServer` and the dev plugin run their hook the
  same way.
- **A shared cohort join holds one reference and leaves the connection in one
  cohort.** A socket that rejoins a shared cohort it already holds - a
  plugin's `trackedSubscribe` of a topic the client subscribed over the
  wire - no longer takes a second shared wire-id reference, which kept the
  id alive after its last member left. The same call could also leave a
  connection on BOTH cohorts: its own first announce refused past the
  backpressure limit put it on the JSON cohort, and a later successful join
  added the binary one without removing that, so it received every shared
  publish twice, as the frame and as the envelope. The successful join now
  moves the connection rather than adding to it, and a join that finds the
  capability gone - a re-sent `hello` replaces the set, a refused
  per-connection announce poisons the wire state - moves it the other way,
  out of the binary cohort and off its reference. Both in the runtime and in
  `createTestServer`. `ws_publish_outcomes_total` stays one outcome per
  cohort fan-out, so a `no_subscribers` on a shared topic answers for one
  cohort and not for the publish; the README and the type documentation now
  say so.
- Publishing to an existing shared binary topic preserves its position in
  the registry. Only admission of a new topic rotates the scan.

- The registry of topics on shared binary fan-out holds at most 4096 topics
  per worker, and per server under `createTestServer`. A topic enters it on
  its first shared publish with a local subscriber; a publish to a topic
  nobody on the worker subscribes to leaves it out. When the registry is
  full, an idle entry, one with no subscriber and no binary cohort member,
  among the 16 oldest is reclaimed for the new topic. When none is idle,
  topics already registered keep their binary cohort, the new topic's
  publish goes out to its subscribers as the JSON envelope, and sibling
  workers still receive the codec over the cluster relay. A refused
  admission is reported as `wire.shared-topics.full` with the stable
  `ADAPTER-ERR-SHARED-TOPICS-FULL` id at most once a minute per worker; the
  next report carries the number of refusals suppressed in between.
- The conformance-index links in `PROTOCOL.md` appendix F and in
  `test-vectors/README.md` open the page on svelte-adapter-uws. They pointed
  at `docs/protocol-conformance.md`, which this package does not ship. The
  vectors README links this repository's `main` branch.
- **A request pipelined behind an upgrade request the server declines is
  answered.** A request that asks to upgrade but is not the WebSocket
  route's - an `h2c` upgrade, a handshake on another path or with another
  method - is answered as an ordinary one, but node dropped whatever the
  client had pipelined behind it in the same packet as that request's last
  bytes: the request behind it was never answered, and the connection sat
  idle until it timed out. Those bytes now go back to node's parser, so each
  request is answered in order and the connection stays open, as on the
  family's native tier, in the runtime, over TLS, and in `createTestServer`.

### Removed

- TypeScript consumers that imported `PressureThresholds`, `WaitingRoomOptions`
  or `UpgradeAdmissionOptions` from 0.0.1 can [derive those types from
  `WebSocketOptions`](./MIGRATION.md#check-websocket-options-and-hooks).

- Removed the separate `SSL_KEY` directory watcher. TLS renewal watches only
  the certificate directory, including in the cluster primary. A key stored
  in another directory is read during renewal, but changes in that directory
  no longer trigger a reload.
- Removed comma-separated multi-certificate `SSL_CERT`/`SSL_KEY` lists and
  semicolon-grouped `SSL_SNI_HOSTS` overrides. Each path now names one literal
  file, and `SSL_SNI_HOSTS` is one flat comma-separated renewal hostname list.
  A deployment using `SSL_CERT=a.pem,b.pem` now attempts to open a file literally
  named `a.pem,b.pem` and fails at boot unless that file exists. Configure one
  certificate/key pair before upgrading from 0.0.1.

### Security

- Raw WebSocket `publish()` validates the topic before sending on production,
  Vite development, and `createTestServer`.

- Compact binary decoders validate declared lengths and counts before
  allocating containers and reject overflowing integers. Game and smooth
  messages that exceed the compact encoding budget keep their JSON fallback.

- Static files and their `.br` and `.gz` companions stay inside the client
  or prerendered output directory. Either root can itself be a link. Inside
  it, the index skips broken links, links to excluded dot paths and links
  outside the resolved root. Each directory is indexed once under its real
  path, so a directory alias such as `latest -> v3` serves only under `v3`.
  Update URLs that used an alias. To publish content outside the root, copy
  it into the build or serve it through a route.
- SSR compresses an eligible single-chunk dynamic body only up to 1 MiB, so
  the synchronous gzip or brotli work for one response stays bounded; a
  larger body goes out uncompressed.

- Under `vite dev`, while `ORIGIN` is unset and `allowedOrigins` is
  `'same-origin'`, WebSocket upgrades on the adapter's path and POSTs to the
  authentication endpoint of an app that exports `authenticate` are checked
  against Vite's host allowlist. A host passes when `server.allowedHosts` is
  `true`, when it is an IP address, `localhost` or a `.localhost` name, or
  when it matches an `allowedHosts` entry (one starting with `.` also admits
  its subdomains), `server.host` or the host of `server.origin`, compared
  without regard to case. Any other host is answered `403` with the body
  `Host not allowed`, and a refused upgrade closes its connection.
  `devSkipOriginCheck` skips the upgrade check but not the authentication
  endpoint's. Add a custom development host name to `server.allowedHosts`,
  or set `ORIGIN`.

## [0.0.1] - 2026-09-22

### Added

- `docs/errors.md` opens with the two indexes an operator reads it for: a
  row per stable id carrying the code or event and the start of the printed
  line, and a list keyed the other way round, by the event name a sink
  reports or by the printed prefix for the lines that never enter the
  diagnostic pipeline. Both are rendered from the registry, so an entry
  cannot appear in one and be missing from the other. The page also names
  the sibling packages that ship their own references, so a line from the
  client or the extensions package leads somewhere instead of reading as
  undocumented.

- The README documents the observability contract in three tables the build
  now gates: the registry contract method by method with its signature and
  whether it is required, every signal with its type and how it merges across
  workers, and a canonical row per signal carrying labels, unit, scope,
  aggregate, origin, formula and help. The `websocket.metrics` JSDoc lists
  every signal the adapter registers. A signal added to the manifest without a
  matching row, a registry method documented in a stale signature, or a help
  string that drifts from the manifest now fails the suite.

- The resume gap-fill flush knows when the socket refuses: it stops at the
  first frame shed past the backpressure ceiling instead of pushing the rest
  into the void, sends the client a `truncated` marker on the replay channel
  so it drops its stale offset and cold-resyncs, closes with 1013 when even
  the marker is refused, and reports that close to the subscribe lane so no
  ack or cohort join is attempted on a connection that is gone. A resume
  hook may report the watermark it covered, per topic or as a bare number on
  the single lane, and the flush skips what the hook already delivered.

- `ADAPTER-ERR-RESUME-HOOK-READ` (`resume.hook-read-failed`): reading a
  resume hook's returned value threw for a topic, which is treated as covering
  nothing for that topic alone.

- Static assets and prerendered pages evaluate `If-Match` and
  `If-Unmodified-Since`, in the RFC 9110 order ahead of `If-None-Match` and
  `If-Modified-Since`, and answer `412 Precondition Failed` when the
  precondition does not hold; a failed `If-Match` is never converted into a
  304 by a validator later in the chain. `If-None-Match` and `If-Match` take
  the list form and `*`. `staticPreconditions` is the exported pure planner
  the case table pins.

- Shared binary fan-out by cohort in production: a stateless wire codec marked
  `shared: true` announces one server-wide wire id to every binary-capable
  subscriber and delivers the byte-identical `0x03` frame to the binary cohort
  and the JSON envelope to the JSON cohort. The first shared publish migrates a
  topic's current subscribers into cohorts; later joiners are cohorted on the
  wire, batch and programmatic subscribe landings and on the tracked-subscribe
  primitive; an unsubscribe leaves; a publish with `excludeWs` or a declined
  encode takes the per-connection walk. The test server mirrored this lane
  already; production now does the same.

- `TRACE`, `TRACK` and `CONNECT` are answered `405 Method Not Allowed` with
  an `Allow` header on every lane, including the two node's parser never hands
  to a request listener: `TRACK` is not a method it knows and `CONNECT` is
  routed to the `connect` event. The test server's admin lane refuses them
  before building a `Request`, as the production admin route does.

- `platform.bumpTopicEpoch(topic)` on the test server, minting through the
  same epoch module as production; its `topicEpoch(topic)` now reads the
  per-topic generation instead of answering the process generation for every
  topic.

- `ADAPTER-ERR-SUBSCRIPTION-SINK-DISPLACED` names a second adapter runtime in
  one worker taking over the subscription accounting sink, the topology
  behind a subscription total frozen under its summed bookkeeping on one side
  and driven negative by unmatched releases on the other. The install reports
  whether it displaced a different sink; clearing the slot and reinstalling
  the same function are not displacements.

- `ADAPTER-ERR-CLUSTER-CONFIG-PORT` indexes the refusal of `PORT=0` under
  `CLUSTER_WORKERS`, which already exited before any worker spawned but did
  so on an unindexed line.

- `ADAPTER-ERR-TLS-WATCH-LOST` and `ADAPTER-ERR-TLS-PRIMARY-WATCH-LOST` report
  a certificate-directory watch that died after it had started, which arrives
  as an event rather than a throw. Their own ids rather than the existing
  watch ids, because that text promises a failure at start plus an arm-time
  catch-up read, and a post-arm loss gets neither: whatever was on disk when
  the watch died is what the instance keeps serving. The state is sticky on
  both the single-process server and the cluster primary, which now reads its
  degraded-state policy from the same ledger the worker half uses instead of
  clearing the state by hand on any successful read. Reachable here because
  the certificate and key directories are watched separately, so a renewal
  seen in the live one could clear a degradation the dead one caused.

- The control/ack channel is bounded per connection. Protocol frames the
  server sends because a client asked for them - subscribe acks and denials,
  `welcome`, `lease-ok`, window grants, protocol errors - are charged against
  a budget of 4 MiB per 10-second window on the production handler, the test
  server and the dev plugin alike, and a connection past it is closed with
  `4429`, which the bundled client classes as throttling and reconnects on.
  The channel amplifies: one legal 8 KB `subscribe-batch` is answered with
  about 97 KB across 1,345 frames, and nothing else bounded the rate because
  every `messageAdmission` ceiling is disabled until configured. Nothing new
  goes on the wire but the close; the operator gets
  `ADAPTER-ERR-CONTROL-EGRESS-EXHAUSTED` on the diagnostic channel.
  Application `publish` and `send` traffic is never charged.

- Every per-connection slot the runtime writes onto a connection's userData is
  declared as an own property at open. A plain assignment walks the prototype
  chain, so an accessor an application installed for one of the `Symbol.for`
  keys took the write and left no property behind - and because every slot
  site is a lazy init behind a falsy guard, the lane then redid its work on
  every pass instead of failing once. The declaration makes each later write
  an own-property write that never consults the chain. The same rule covers
  the process-global registries and the hook markers, which are published
  with `defineProperty` for the same reason.

- `tlsReloadState()` on the built handler reports the certificate reload path:
  whether this process is watching the certificate directory, why renewals
  would not be picked up if they would not, how many in-place swaps it has
  done, how many reloads failed and when, and the expiry of the certificate
  being served. Counts and reasons only - no key material and no certificate
  bytes. A fleet whose workers disagree on `generation` has a worker that
  missed a renewal. It answers on a plain-HTTP build too, with a zeroed
  record, and returns a snapshot rather than the live object.

  A degradation caused by a dead certificate-directory watch now survives a
  later reload that succeeds. Nothing restarts a watch, so a process whose
  watch died will not see the next renewal however well the current one
  swapped; reporting healthy there hid the one condition an operator needed.
  A reload that merely failed to validate is still cleared by the next
  success.

  The certificate-directory watch is armed once the listen socket is bound
  rather than while the module is still evaluating, so a certificate
  directory that disappears during boot is reported as the dead watch it is
  instead of as a live one.

- `platform.send()` and `platform.sendWire()` take an explicit `seq`. It is the
  channel a resume hook gap-fills history through, and it rides the JSON
  envelope and the binary frame's seq slot identically, so a client keys one
  watermark whichever form its connection negotiated - a capable subscriber and
  a degraded one no longer disagree about where a replay resumed. Both lanes
  previously dropped the option: `send()` built its envelope without a seq
  field, and `sendWire()` wrote a literal `0` into the frame's slot.

  Number and bigint stamp the exact value, under the same validation and
  safe-integer range the publish lanes apply to an explicit authority.
  `false`, `null` and absent mean no seq and emit the previous frame
  byte-identically. `true` throws rather than drawing the in-memory counter,
  because a single-target send has none to draw.

  A seq'd send stays side-effect-free: no counter advances, no max-seen is
  recorded, and an open resume capture does not receive the frame. Gap-fill
  replays history that is already accounted, so a second accounting would move
  the very watermarks the replay is reconstructing.

- Relay-gap detection rides the same reporter. A per-topic maximum only ever
  reveals a lost TAIL: two workers, one that received [2,3] of a stream and one
  that received [1,2,3], both report 3 and hash identically. The per-origin
  relay ordinal is dense by construction, so a hole in it is a dropped frame and
  nothing else, and the worker that finds one already knows it lost them - there
  is no majority to weigh, so a gap is REPORTED rather than voted on.

  Subscribers hear too. A client whose resume offset has already stepped past
  the hole would gap-fill straight over it, so every gapped topic gets a marker
  pushed to each subscriber that negotiated `relay.resync:1` (the bundled client
  always does) and a freshly minted topic generation on this worker, so a client
  that was not reachable cold-rehydrates at its next resume instead. A socket
  that cannot take even the marker is closed 1013. Reserved lanes and topics
  outside the sequence registry carry no offset to poison and are skipped.

- `websocket.stateHashIntervalMs`: the cross-worker state-hash reporter, which
  the build previously refused. Above `0` and under `CLUSTER_WORKERS`, each
  worker folds a structure-only projection of its per-topic delivered-sequence
  map into one 32-bit hash on a fixed period and reports it inward; the primary
  buckets the reports by an epoch it assigns itself and judges a bucket once
  every live worker has reported into it. A disagreement means a publish reached
  some workers and not another - a relay drop, a partial fan-out, a frame one
  worker failed to apply - which a single-process deployment cannot have.

  Only the two integers and a thread id cross the thread boundary: no topic
  strings, no payloads, no client identity. The log line names an opaque
  diagnostic id and nothing else; the per-worker evidence behind it is a keyed
  high-water summary, collected only after the aggregate fires and readable
  through `platform.diagnostic(id)`, whose topic identifiers are HMACs under a
  key that lives for one primary lifetime and never enters a log, a metric or a
  response.

  The comparison is split by activity. Topics whose sequence moved recently
  carry the restart-authorized vote; quiet topics ride a separate log-only hash,
  because a respawned worker legitimately holds none of its siblings' quiet
  history and, with nobody publishing those topics, can never re-learn it.
  Detection is observe-only by default: `RESTART_ON_STATE_DIVERGENCE=1` is a
  separate primary-level switch that asks each minority worker to exit so its
  replacement re-converges, and the quiet lane never restarts anyone whatever it
  is set to. `STATE_HASH_EPOCH_MS` optionally overrides the bucket width, which
  otherwise follows the period each worker advertises.

  Off by default (`0`): no timer is scheduled and the path costs nothing. Each
  worker jitters its FIRST report and then holds a fixed period, so the fleet is
  spread without drifting out of the shared bucket.

- `websocket.metrics`: transport, admission and posture observability, which
  the build previously refused. A module path (not a live object - adapter
  options are serialized into the build) whose default, `metrics` or
  `registry` export is a Prometheus-shaped registry; the adapter registers the
  manifest's worker signals into it and emits them from the request, upgrade,
  message and publish paths, with gauges riding the existing 1 Hz pressure
  sampler. It is republished as `platform.metrics`, and
  `platform.metricsSnapshot()` merges the whole cluster from the values the
  adapter wrote rather than from rendered text, so it needs no `serialize()`
  and keeps canonical unprefixed names whatever the registry renders. No
  client identity reaches a label. The adapter serves no scrape route: the app
  writes its own `+server.js`. A worker counts toward
  `metrics_snapshot_workers_reporting` only once it has registered every
  required counter family and sampled every required gauge. A worker missing
  from a merge and a scrape that never reached the primary are reported apart:
  the first shows as a reporting shortfall, the second sets
  `metrics_snapshot_degraded` and answers with the requesting worker alone.

- `websocket.protection`: the graduated protection posture over the 1 Hz
  pressure signal, which the build previously refused. It governs the admission
  of NEW upgrades only - an open connection is never touched at any level.
  `'auto'` escalates fast and relaxes slow (`normal -> elevated` on sustained
  pressure, `elevated -> siege` when over-capacity upgrade rejects run at twice
  the gate's admit rate, each step down behind a longer quiet dwell);
  `'elevated'` and `'siege'` pin a level. At `elevated` every capacity refusal
  widens its `Retry-After` jitter; at `siege` new upgrades are refused at
  static-serve cost, a browser navigation to the WebSocket path gets the
  capacity page instead of `426`, and `/__admit-check` always answers `202`
  with a doubled `pollAfterMs`. A per-IP `429` is counted apart and never
  escalates the posture. The live level reads back as `platform.protection`
  (also in `platform.introspect()`) and layers `'CAPACITY'` onto
  `platform.pressure`, behind `MEMORY`. Each level change prints
  `ADAPTER-ERR-POSTURE-TRANSITION` with the rejection rate and the base
  pressure reason.

- `websocket.postureExport`: a local stream socket - a unix domain socket path,
  or a `\\.\pipe\...` named pipe on Windows - that pushes the live posture to
  every connected consumer as newline-delimited JSON, once on connect, once per
  transition, and once per 1 Hz sample. The steady cadence is the liveness
  signal: silence means the adapter is gone. Local-only and payload-free
  (posture, reason and kernel pressure numbers). A listen that fails, or a
  socket that fails later, disables the export with
  `ADAPTER-ERR-POSTURE-EXPORT-DISABLED` and never touches the server it
  reports on. Takes a path string or `{ path }`.

- `websocket.consistencyAuditIntervalMs` (default `5000`): the per-worker
  consistency auditor, running the shared invariant predicates against a
  bounded, structure-only snapshot of live connections on a slow, jittered,
  unref'd timer. It never runs on the hot path. A violation logs and increments
  `platform.assertions`; only a subscription slot that is no longer a `Set`,
  persisting across two consecutive audits, escalates to a deferred worker
  restart. Set `0` to disable it and schedule no timer.

- `websocket.resourceGrowthAuditIntervalMs` (default `0`, off): the
  observe-only resource-growth trend auditor. It samples the SIZE of the live
  bookkeeping collections and logs one throttled
  `ADAPTER-ERR-RESOURCE-GROWTH` per worker when a series climbs monotonically -
  the signature of a close, unsubscribe or eviction path that stopped shedding.
  It never asserts, throws or terminates.

- The auto-mounted admin route and `websocket.adminPath`, which the build
  previously refused. When the WebSocket handler exports `admin(request)`, the
  adapter mounts it under a reserved prefix (default `/__realtime`) ahead of the
  static and SSR lanes, bridges the request to the Web `Request` -> `Response`
  contract the handler speaks, and writes the response back verbatim. All
  authorization lives in the app handler; the adapter's own answers are the
  transport failures alone - `405` for a fetch-forbidden method, `400` for an
  ambiguous header, an unusable Host, or a target that resolves outside the
  mount prefix, `413` for a declared body over `BODY_SIZE_LIMIT`, and `500` for
  a handler that throws, rejects or returns a non-`Response`. A throw or a
  rejection also emits
  `ADAPTER-ERR-ADMIN-HANDLER`, carrying the error; a returned non-`Response`
  is answered `500` without one, because there is no error to carry. Set a
  string to
  relocate the prefix or `false` to disable the mount; a value that is not an
  absolute path, or that collides with `websocket.path` or `websocket.authPath`,
  fails the build.

- `websocket.adminAuthAcknowledged`: silences the boot warning that the mounted
  admin route carries no adapter-level authentication. The adapter cannot see
  whether the app's `admin()` handler gates its own requests, so it says so once
  at startup; set this to `true` after confirming it does. It changes nothing
  about routing or authorization.

- `websocket.upgradeAdmission`: the upgrade gate, which the build previously
  refused. `maxConcurrent` caps handshakes in flight, `maxConnections` caps
  reserved-plus-live sockets with a permit held for the socket's lifetime and
  handed back on close, `perTickBudget` paces completions per event-loop tick
  behind a finite `maxDeferred` queue, and `cursorLane.fraction` carves a
  reserved sub-budget for the cursor-only lane so cursor reconnects cannot
  starve main admission. Refusals are content-negotiated: a browser navigation
  gets a self-polling holding page at `/__waiting-room` backed by the
  `/__admit-check` poll endpoint, WebSocket and non-HTML clients keep `503`
  with a jittered `Retry-After`, and `waitingRoom: false` answers an HTML
  navigation with a minimal accessible `503`. The page takes a
  `waitingRoom.template` document with `{{token}}` substitution or a
  `waitingRoom.renderer` module path for per-request localization, both
  validated when the adapter is configured. A typo one level down
  (`upgradeAdmission.maxConcurent`) is now named by the build warning rather
  than dropped in silence.

- The `./vite` subpath: the dev-server plugin, so `vite dev` serves WebSockets
  against the same protocol the built runtime serves. Dev applies the
  `upgradeResponse` contract's custom 101 headers the way production does,
  validated through the same snapshot, rather than declining to emit them.
  The subscribe, publish, batch and recover lanes answer through the shared
  policy modules, so a call dev accepts is a call production accepts. Two
  operator diagnostics ride with it, `ADAPTER-ERR-VITE-LOAD` and
  `ADAPTER-ERR-VITE-RELOAD`, for a handler that fails its first load and one
  that fails a hot reload, both documented in the error reference. With it the
  package declares all 34 of svelte-adapter-uws's export subpaths.

- The [public entry points](./docs/entry-points.md) link the available
  exports to their declarations and shared guides.

- The `./testing` and `./sim` subpaths: the in-process handler harness and
  the deterministic network/cluster simulator, both running against this
  runtime's own in-memory double, so a suite that imports them needs no
  native package. An export-subpath gate holds the declared surface inside
  svelte-adapter-uws's - a subpath declared only here fails the suite, because
  an app that imports it could not move back - and checks that every declared
  types and default target exists and imports.

- The in-process cluster: `CLUSTER_WORKERS=<n|auto>` runs a supervising
  primary thread with one worker thread per slot on Linux, io workers
  binding the shared port themselves via SO_REUSEPORT and compute workers
  (`websocket.workers.compute`) booting the app without a socket.
  `websocket.primaryInit` runs once in the primary and its return value
  (SharedArrayBuffers included) replays as `workerData.app` to every worker
  and respawn. Cross-worker publish fan-out rides one shared-memory ring per
  direction per worker (`CLUSTER_RELAY_RING_KB`, encode-once with the primary
  forwarding bytes verbatim) with postMessage as the fallback/control lane,
  bounded by per-peer spill ceilings (`CLUSTER_RELAY_MAX_PENDING_KB/_MS`,
  quarantine-and-replace) and a sender-side frame ceiling
  (`CLUSTER_RELAY_MAX_FRAME_KB`). The primary heartbeats the fleet with a
  separate boot deadline (`WORKER_BOOT_TIMEOUT_MS`), escalates wedged workers
  through the clean-exit protocol and terminates only the stuck thread,
  respawns crashed slots under per-slot exponential backoff with a
  stable-uptime budget reset, owns the TLS cert-directory watch (workers swap
  contexts on its broadcast; single-process keeps its own watch), and drains
  readiness fleet-wide ahead of the shutdown delay. Invalid configurations -
  bad worker count, compute >= total, unknown or acceptor mode, a non-Linux
  host - refuse before any worker spawns, through the error catalog. In a
  multi-worker topology, sequenced publishes require an external authority
  (`{ seq: <n>, relay: false }`) or `{ seq: false }`, batches vet their
  options and entry seqs atomically before stamping, and the game lane
  refuses topologies where sockets can land on more than one io worker.
  systemd `Type=notify` readiness/watchdog integration and the low
  file-descriptor-limit boot advisory ride along on every mode.

- Typed public entry points: AdapterOptions/WebSocketOptions/Platform/
  PressureSnapshot/Attribution in index.d.ts, plus typed upgrade-response and
  connection subpaths (resolving clean under `skipLibCheck: false`); the
  exports map carries types conditions and the publish gate (publint + attw,
  ESM-only profile) passes clean.

- The operator error reference: docs/errors.md, generated from the runtime's
  error catalog by `node scripts/render-error-docs.js`, so every stable
  ADAPTER-ERR-* id's help link resolves to its cause, consequence and next
  action. The catalog carries exactly the failures this runtime can emit -
  every entry has a live emit site, every hook-failure and TLS/shutdown
  console line prints through the catalog so the logged text and the indexed
  prefix cannot drift, a runaway publisher is reported (latched per topic)
  when no onPublishRate listener is registered, still-open requests are
  counted when the shutdown budget closes them, and a throw out of the
  shutdown sequence itself exits with status 1 instead of leaving a
  half-drained server running. A test pins all of it: emit sites, source
  paths, anchors and the rendered docs.

- The golden gate: an AST platform-surface parity test against svelte-adapter-uws
  adapter (fails on a missing key AND on a missing oracle checkout), the wire
  revision pinned byte-identical to the svelte-adapter-uws protocol.schema.json, and a
  deterministic golden trace - the real built runtime platform under a seeded
  seam and virtual clock, every emitted frame pinned byte-for-byte against a
  committed corpus under test/dst-goldens/. A missing corpus fails loud
  (UPDATE_GOLDENS=1 is the only write path), the corpus and conformance
  vectors are pinned against line-ending smudge in .gitattributes, and CI
  runs the whole suite with the svelte-adapter-uws checkout provided as the oracle.

- First-class in-process TLS: PEM pairs with comma-separated multi-cert SNI
  (per-name contexts from each cert SAN, wildcard SANs matched one label
  deep, or the SSL_SNI_HOSTS override) and certificate hot-reload on
  SSL_WATCH (default on) that applies setSecureContext to new connections
  without re-binding the listener and re-derives the SNI name set from the
  reloaded certificates, so a renewal that changes SANs serves the new names
  and drops the old. The
  probe TLS section now runs unattended against committed test fixtures
  instead of being recorded as manual.

- The pressure lane: a 1 Hz sampler behind `platform.pressure` (publish rate,
  subscriber ratio, memory-wall ratio, the bounded bufferedAmount walk, the
  exact backpressure-shed window, PSI/CFS signals on Linux, top publishers),
  `onPressure` transition callbacks, `onPublishRate` window callbacks,
  pressure-sized lease grants, `websocket.pressure` threshold overrides, and
  the slow-consumer bench (`npm run bench:slow-consumer`) that fails unless
  flow control demonstrably engages and recovers. Realtime-lane hardening in
  the same lane: the origin gate honors
  HOST_HEADER/PROTOCOL_HEADER/PORT_HEADER on both doors, the authenticate
  door checks origin before spending rate-limit budget, connection setup
  failures tear the socket down instead of leaking a half-registered
  connection, app open/drain hook throws are contained, resume gap-fill
  flushes detect shed frames and signal resync (closing 1013 when even the
  marker is shed), socket-level publish routes through peer facades so the
  backpressure ceiling applies, custom 101 headers write one line per array
  element, batched publish takes a batch-level compression decision, idle
  deadlines and close durations use the monotonic clock, and the per-topic
  seq registry warns at the family cardinality threshold.

- The binary wire: `0x03` frames for capability-advertising subscribers with
  the `wire-id` announce ordered before the first frame, per-connection topic
  ids and codec state, the stateful-drop poison rule (backpressure-shed
  stateful frames degrade that capability to JSON until reconnect), batch
  encode with per-entry fallback, the `wire.ingress:1` client-to-server lane
  with the `game:1` twin and compact `game.fanout:1` egress, and live
  per-capability connection counts so a binary publish skips the walk when
  nobody advertises the codec. The frame layout is pinned against the family
  conformance vector in `test-vectors/binary.json`.

- Managed WebSocket drain on shutdown: new upgrades are refused the moment
  drain begins, live clients receive the reconnect advisory with the
  `RECONNECT_DISPERSAL_MS` dispersal window (default 5000ms; 0 closes without
  the advisory) and a 1001 close, close handshakes are awaited within the
  shutdown budget, and sockets that ignore the close frame are terminated -
  after which the HTTP listener close can actually complete. App cleanup
  hooks run under a budget of the same length, concurrent shutdown calls
  share one drain, and a second SIGTERM/SIGINT exits immediately.

- The JSON realtime lane: WebSocket upgrades over `node:http` with async
  admission, origin policy, per-IP sliding-window rate limits, upgrade
  timeout, and validated custom 101 headers; the runtime owns the upgrade
  socket's error event for the whole admission window, so a client that
  resets mid-hook is a destroyed socket, never an uncaught exception; a socket facade that synthesizes
  the family tri-state send result from `bufferedAmount` plus the
  backpressure ceiling (shedding past it, optionally terminating the pinned
  consumer) and throws on closed sockets for the accessors sibling packages
  reap through; a topic registry with a per-topic reverse index; the full
  `platform` surface over JSON delivery - seq-stamped publish, batched
  publishing with the shared batch frame, send/sendTo/sendCoalesced with a
  drain pump, request/reply, the subscribe authorization machinery on the
  family's shared policy predicates and `Symbol.for` slots, the game lane,
  adviseReconnect, hlc - and the control-frame set: welcome, hello with the
  lease grant, subscribe and subscribe-batch with resume-on-subscribe
  gap-fill, unsubscribe, resume, reply, request-n, game, and the oversized
  control-frame refusal. The `authenticate` preflight endpoint ships with
  CSRF defense and rate limiting; idle connections are reaped by ping/pong
  with `idleTimeout`; app hooks (`init`, `shutdown`, `open`, `message`,
  `close`, `drain`, `upgrade`, `subscribe`, `subscribeBatch`, `unsubscribe`,
  `resume`, `authenticate`, `attribution`) run with svelte-adapter-uws's
  semantics. `svelte-adapter-ws/upgrade-response` and
  `svelte-adapter-ws/connection` are exported. Family websocket options whose
  lanes have not shipped here refuse the build instead of silently no-op'ing.

- The HTTP half: the `adapter()` build (rollup-bundled server output, the
  public `@sveltejs/kit/node` primitives bundled in as `server/kit-node.js`)
  and the `node:http`/`node:https` runtime. Static and prerendered assets are
  served from an in-memory index with negotiated precompressed
  representations (q-values honored, so `br;q=0` is a refusal and `*` an
  offer), per-representation weak ETags, single byte ranges,
  If-None-Match/If-Modified-Since/If-Range preconditions with Last-Modified
  beside each ETag, the dotfile refusal with the `.well-known` carve-out, and
  the prerendered trailing-slash rules. A name the raw fast path cannot hold
  (spaces, non-ASCII) gets one decoded lookup, so every indexed file is
  reachable; dot-segment paths still have no key to hit. SSR flows
  through the runtime's own request reader and response writer (every
  non-GET/HEAD body is read here, whether or not the client named a
  Content-Type, and the response is streamed here, a mid-body failure
  aborting the exchange) with concurrent-request dedup for
  anonymous GET/HEAD (bodies buffer only up to the 512K share cap - a larger
  render streams and is never shared), single-chunk dynamic compression
  (skipped for credentialed requests as BREACH defense), a default
  `x-content-type-options: nosniff`, and a duplicate-header policy that
  refuses repeated singleton headers and keeps the last line of proxy identity
  headers. Health and readiness probes, readiness-gated SSR warmup,
  `ADDRESS_HEADER`/`TRUSTED_PROXIES` client-IP resolution, and graceful
  shutdown that drains in-flight requests. The `websocket` and `tracing`
  options, `PROXY_PROTOCOL=1` and `CLUSTER_WORKERS` refuse loudly instead of
  silently doing nothing.

- The repository, its conventions, and the API probe. `probe/ws-api-facts.mjs`
  measures every `node:http` and `ws` behavior the adapter design depends on -
  send results, backpressure and drain signals, closed-socket behavior, the
  upgrade flow, payload limits, compression negotiation, ping and idle
  handling, message buffer lifetime, prototype patchability, shutdown drain,
  listen options, and the availability of the public `@sveltejs/kit/node`
  primitives - and writes a committed report so a Node or `ws` upgrade that
  changes an observed behavior shows up as a diff. The TLS section runs
  unattended against committed test fixtures.

- `protocol.schema.json`, vendored byte-identical from svelte-adapter-uws and
  held that way by `.gitattributes`, so the wire this adapter speaks is the wire
  svelte-adapter-uws declares.

- The determinism ratchet (`npm run check:determinism`): every clock, RNG and
  timer read under `src/` must go through the injectable runtime module, or the
  scan fails naming the raw call site.

- The `tracing` adapter option: point it at a server module exporting a
  vendor-neutral `startSpan(name, options)` provider and the runtime opens
  spans for SSR, static and prerendered serving, WebSocket upgrades (with
  per-rejection admission spans) and per-message hooks, threads the W3C
  context from the upgrade request into the connection, and serves it back
  through `platform.trace` / `platform.traceContext`. The provider module is
  bundled at build time behind a shape validator; without the option every
  tracing path costs one boolean test.

- The `./safe-url` subpath: the family SSRF validator, carried verbatim with
  its test suite.

- The `./client` subpath: the browser realtime client, carried verbatim from
  the family source with its store bindings and test suite.

- The full `./plugins/*` surface: replay, presence, channels, throttle,
  ratelimit, cursor, middleware, queue, groups, lock, session, dedup, crdt
  (with `/replica` and `/channel`), smooth (with `/random`) and webhooks -
  25 subpaths, server and client halves, carried verbatim with their test
  suites (~1400 tests). The crdt plugin brings `yjs` into dependencies.
  Shipped plugin type files spell the socket parameter `object`, matching
  this adapter's platform types.

- The `websocket.maxTopicSeqEntries` option: a bound on the per-topic
  sequence registry, evicting quiet topics once the cap is crossed so
  high-cardinality topic names cannot grow it without limit. Topics with live
  subscribers or an open resume barrier are never evicted, and a probe that
  throws protects rather than authorizes. Omitted, the registry keeps its
  warn-threshold default, so zero-config behavior is unchanged.

- `platform.bumpTopicEpoch(topic)`: mint a topic a fresh seq-space generation
  on this worker, so offsets recorded under the old one cold-rehydrate at
  their next resume instead of gap-filling. The escape hatch for moving a
  topic between sequence authorities.

- The `websocket.egress` option: publish-egress ceilings per topic and per
  tenant over messages, bytes and deliveries, enforced before anything is
  stamped so a refused publish (return `false`; batches refuse atomically)
  leaves no sequence gap. Every publish lane charges one shared ledger, the
  pressure snapshot carries the window's deliveries, bytes and refusals, and
  tenants resolve through the handler's `egressTenantOf(topic)` export.

- The `./observability` subpath: the observability manifest and contract,
  the canonical diagnostic record surface (`createDiagnostic`,
  `parseDiagnostic`, `formatDiagnostic`, `setOperationalEventSink`) and the
  W3C trace-context helpers.

- The root type declarations now cover the whole surface the package exports.
  `WebSocketHandler`, `MetricsRegistry`, `Platform`'s companions
  (`TopicHelper`, `TopicPublishRate`, `RuntimeVersionInfo`), every hook context
  (`UpgradeContext`, `AuthenticateContext`, `AuthenticateCookies`,
  `CookieSerializeOptions`, `OpenContext`, `MessageContext`, `CloseContext`,
  `SubscribeContext`, `SubscribeDenialReason`, `ResumeContext`), the game-lane
  frames (`GameFrame`, `GameDenialReason`, `GameDeniedFrame`), the shed-message
  frames (`MessageOverloadReason`, `MessageOverloadedFrame`), the egress
  sections (`EgressOptions`, `EgressCeilings`) and a `WebSocket` handle typed
  for this transport are all declared and exported. `svelte-adapter-ws/testing`
  imports four of these from the root, so that subpath now type-checks.

- `WebSocketOptions` declares `maxTopicSeqEntries` and `egress`, which the build
  already threaded into the runtime payload, and `compression` accepts
  `boolean | number` to match the value the config guard already admits.

- `node scripts/check-types.js` (`npm run check:types`): every subpath's runtime
  target is parsed for its export names and held against the declaration file
  its `types` condition points at, so an export that ships without a
  declaration - which degrades a consumer to `any` - fails before the tests do.
  The suite runs it too.

- The export-parity suite compares NAME SETS with svelte-adapter-uws in both directions
  for all 34 subpaths, runtime and declaration alike, resolving
  `export * from` chains. A name only this package exposes is as much of a
  break as one it is missing, and neither can pass now.

- `svelte-adapter-ws/sim` exports `createInMemoryUwsHelpers` and its
  `InMemoryUwsHelpers` type. A composer that builds its own in-memory server
  can hand the helper bundle to `createTestServer`, so the simulator and a
  downstream harness drive the same listen seam.

- `node scripts/check-declarations.js` (`npm run check:declarations`): every
  declaration file the exports map publishes is compiled under strict
  `nodenext`. The name check reads declarations as text and cannot see whether
  they compile, and neither publint nor attw lib-checks them, so a declaration
  surface could be broken in every consumer with all other checks green.

### Changed

- The `ADAPTER-ERR-CONTROL-EGRESS-EXHAUSTED` next-action names what the window
  holds, about 4 MiB of control frames in ten seconds with a subscribe ack
  costing roughly sixty bytes plus the topic name once per topic, and says
  that batching the subscribes changes nothing. The legitimate shape that
  reaches it is a reconnect whose acks add up to more than the window, and
  the remedy is fewer topics per connection or a restore sliced across
  windows.

- A certificate hot-reload serves the renewed certificate to handshakes that
  name one of its SNI hosts and leaves the server's own context on the boot
  certificate, so a client that sends no servername, or one the renewal does
  not name, keeps the boot certificate until a restart. This is the family's
  reload contract; the default context is no longer replaced in place. With
  a single certificate, `SSL_SNI_HOSTS` names what its renewal is served
  under, in place of SAN discovery, as it does across the family. The reload
  log line names the hosts, the expiry and the generation.

- A worker still alive when its exit grace expires takes the process down
  with a self-SIGKILL for the orchestrator to respawn, under
  `ADAPTER-ERR-WORKER-EXIT-SIGKILL` (`cluster.worker-exit-sigkill`), and an
  exhausted restart budget hard-exits the same way while other workers are
  alive. The family resolves a wedged worker by process death; the thread is
  no longer terminated in place with its slot respawned.

- `ws_publish_outcomes_total` counts fan-outs, not logical publishes, at the
  sites where the family's native tier hands one publish to its transport:
  one per publish, one per entry on the wire batch lane's JSON fast path,
  one per cohort of a shared publish, one per batched fast-path frame, and
  one per relay receiver's own fan-out. An excluding publish, a stateful or
  capable wire delivery and the game lane are per-connection walks and
  report none. The family no longer sums to `ws_publishes_total`; it reads
  the same on both adapters for the same traffic.

- `publishBatched` takes its per-event slow path whenever an interested
  subscriber has not advertised the `batch` capability, on the origin and on
  every relay receiver, so a mixed room receives per-event envelopes
  throughout rather than a shared frame beside them. A room where every
  interested subscriber is capable still receives one shared frame.

- The `Platform` declaration carries the full signatures: typed wire codec
  objects on the wire lanes, `coalesceKey` and the per-message `relay` and
  `seq` options on `publishBatched`, `seq?: boolean | number | bigint | null`
  on a `publishWireBatch` entry, generic `request<TReply>` and
  `requestTopic<TReply>` with the discriminated reply union, a required
  `key` on `sendCoalesced`, `senderWs: WebSocket | null` and optional `data`
  on `publishGame`, both `authorizeWireSubscribe` overloads, and the shaped
  `introspect()`, `diagnostic()` and `topic()` results in place of `object`
  and `unknown`. `PressureSnapshot`'s top-level fields are `readonly` and
  `topPublishers` is `TopicPublishRate[]`.

- `sendWireBatch` takes `options?: { compress?: boolean }` and no per-entry
  `seq`: the binary batch frame's seq slot is always 0, whatever an entry
  carries, and a codec without per-connection state sends the per-entry
  JSON envelopes rather than a binary frame. Those envelopes are the
  FALLBACK and are built only on the paths that send them, so a payload the
  codec carries and `JSON.stringify` cannot (a BigInt, a circular structure)
  still reaches the wire as its binary frame.

- Subscriptions per connection are capped at 65,536 (was 1,000,000): a landed
  subscription is a topic-registry entry as well as a Set entry, so one
  admitted connection must not be able to hold hundreds of megabytes the
  connection ceiling cannot see. The refusal (`subscribe-denied` with
  `RATE_LIMITED`) and everything the client already holds are unchanged.

- A stateless wire codec's `publishWireBatch` is rerouted through
  `publishWire` entry by entry after one egress admission for the whole
  batch, so a capable subscriber receives one `0x03` frame per entry rather
  than a single batch frame; a stateful codec keeps the batched walk.

- SSR dedup decides sharing before the body is held: a declared
  `Content-Length` past the 512 KB cap streams without reading a byte, and an
  undeclared body is read only up to the cap, then streamed on from where the
  read stopped.

- Control frames are charged to the control-egress budget at their UTF-8 size
  rather than their string length, the game lane's denial and the wire-id
  announces are charged like every other control frame, and the budget
  exhaustion event carries the connection's request id. A route registered
  through `registerIngress` receives the calling surface's budgeted control
  sender as its sixth argument for its own denials.

- The cluster primary stamps a worker's restart budget on its relay attach
  rather than on ready, so a worker the attach regime keeps killing is charged
  as a flapper and reaches the restart limit; its posture aggregate is keyed
  on the spawn-time thread id.

- `ADAPTER-ERR-PRESSURE-TOPIC-REGISTRY` describes the operational event the
  pressure sampler emits (with `topPublishers` and `topicCount`); the publish
  path no longer prints a second console line at the threshold.

- The relay frame ceiling is measured in encoded bytes: code units times three
  decide the certain-under case for free, only the band above walks the string.

- An extra TLS certificate is selected by SNI under the names the family's one
  host discovery finds: the SAN DNS entries, then the subject CN of a legacy
  single-name certificate. Boot and reload discover the same names; a
  certificate with neither is still refused.

- The README states the systemd floor for the notify transport: below systemd
  246 run the unit as `Type=simple` without `WatchdogSec=`.

- Vendored from svelte-adapter-uws at 6175223 (was 7c3da35): the cohort announce through
  the budgeted sender, the process-wide dashboard and warning slots defined
  rather than assigned, the dev plugin's sender threading, the cluster sim's
  shared health sweep and attach fault, the byte and import check scripts, the
  handshake vectors and the goldens.

- A certificate hot-reload reconciles each additional SNI certificate against
  what that certificate was already serving, instead of rebuilding every SNI
  context from scratch. An extra certificate whose bytes did not change is
  left alone rather than re-read and re-built on every reload, so a renewal of
  one certificate in a multi-certificate deployment no longer churns the
  others. Hosts a renewal dropped are removed, shared hosts are reloaded so
  the new bytes take effect, and new hosts are added - the served result is
  what it was before.

  Host discovery is unchanged: names still come from the certificate's DNS
  subjectAltName or the `SSL_SNI_HOSTS` group for that certificate, and an
  extra certificate carrying neither is still refused.

- The adapter's own fixed-shape answers declare a `Content-Length` instead of
  falling back to chunked transfer encoding. This covers the shared `405`,
  `400`, `413` and `500` writers, every answer the admin route produces
  including the empty-bodied ones, the `/healthz` and `/readyz` probes, the
  WebSocket-path `426` and the waiting-room refusals, and the authenticate
  route's own copies of `405` and `400`. Only the adapter's own answers are
  affected; anything your app returns is written back as it always was. A
  `HEAD` now carries the size a `GET` would have returned rather than no
  framing at all, which is what a load balancer probing with `HEAD` reads.
  `createTestServer` frames the same way, so a test written against the harness
  sees what the built server produces.

- Metric `# HELP` sentences say what a number measures rather than which
  runtime produced it. `ws_publishes_total`, `ws_publish_outcomes_total`,
  `ws_dropped_frames_total` and `ws_dropped_bytes_total` no longer credit C++
  fan-out or a native backpressure limit, neither of which exists on this
  backend: this adapter fans out in JS over `node:http` and `ws`. Metric names,
  types and labels are unchanged, so dashboards, recording rules and alerts
  keep working.

- `websocket.handler` is checked against the module the Vite plugin actually
  bundled. The plugin records which module became `ws-handler.js`; the build now
  reads that record, refuses when the two name different modules, and names the
  bundled module in the build log instead of only reporting that a handler was
  built. Which module wins decides which authorization hooks the server has, so
  a silent substitution can stand a gate down.

- Operational log lines now print the family's canonical diagnostic shape
  (`[lantean/diagnostic source=... component=... event=... severity=...]`
  followed by the message and the full JSON record) instead of the shorter
  `[svelte-adapter-ws] <event>: <message>` form, so one collector rule
  parses both adapters and `parseDiagnostic` round-trips this adapter's own
  output. A process-wide operational event sink (`setOperationalEventSink`)
  can capture the structured records before they reach the console.

- `SHUTDOWN_TIMEOUT` bounds the whole teardown sequence - app shutdown hooks,
  the WebSocket drain and the HTTP in-flight drain now share the one budget
  instead of each spending it in full, so the process is down when the
  configured number says it is. `0` still means no budget anywhere. In cluster
  mode the primary's force-exit fires one worker-exit grace after the budget,
  so a worker inside its own bound never loses the race to its supervisor.

### Removed

- `ADAPTER-ERR-WORKER-EXIT-FORCED` (`cluster.worker-exit-forced`). The family
  declares one id for a worker that misses its exit grace,
  `ADAPTER-ERR-WORKER-EXIT-SIGKILL`, and this adapter now raises that one.

- `SSL_PFX`, `SSL_PFX_PASSPHRASE` and `SSL_OCSP_FILE`. The family's TLS
  surface is the PEM pair, per-name extra pairs and the hot reload; a
  PKCS#12 bundle and OCSP stapling were knobs only this adapter read, and a
  deployment configured with them could not move back.

- `options.excludeWs` on `platform.publish`, `platform.batch` and
  `platform.publishBatched`. The family's JSON lanes read `seq`, `relay`,
  `compress` and `jitterMs` and nothing else; sender exclusion is a wire-lane
  option, on `publishWire` and per entry or per call on `publishWireBatch`,
  and that is where it stays. The `Platform.publish` declaration no longer
  names it.

- `Platform.assertions` from the declarations. The runtime member stays; the
  family's declaration does not name it.

- `ADAPTER-ERR-CLUSTER-CONFIG-NODE` and `ADAPTER-ERR-CLUSTER-CONFIG-ACCEPTOR`:
  the family's catalog declares neither, and an operator whose runbook keys on
  an id only this adapter mints finds nothing on svelte-adapter-uws. Both refusals keep
  their prose as plain console lines and still exit 1.

- `runAppShutdownHook` is no longer exported from the built handler. svelte-adapter-uws
  adapter declares no such name and runs the app's hook inside `shutdown()`,
  which is now what this adapter does too - so the export named a step that is
  no longer separable, and an app reaching for it could not move back. Call
  `shutdown()`; the hook runs as part of it.

- The `PressureThresholds` type is no longer exported. svelte-adapter-uws
  declares no such name and inlines the same shape on `WebSocketOptions`, so
  exporting it here made an app annotated with it unable to move back. The
  option's shape is unchanged; only the exported name is gone. Replace an
  annotation with the inline shape, or read it through
  `WebSocketOptions['pressure']`.

### Fixed

- Every envelope the runtime's publish and send lanes build takes its prefix
  from the envelope prefix cache, as the family's native tier does. The growth
  auditor's `envelopePrefixCache` probe, one of the `resource` values on
  `framework_resource_growth_suspected_total`, now reads the live size; on a
  worker with the auditor enabled it read 0 every time, because the module
  that fills the cache was never called. The bytes on the wire are
  unchanged.

- **A JSON array no longer reaches the app hook as a pre-parsed envelope.**
  `MessageContext.msg` is declared to carry a plain object envelope and to be
  absent for null, an array and a primitive, but the runtime tested
  `parsed === null || typeof parsed !== 'object'` and `typeof [] === 'object'`:
  a frame such as `[{"y":1}]` parsed, matched no control type, and arrived at
  the app hook as `msg`. `createTestServer` and `vite dev` already excluded
  arrays by name, so an app saw one envelope shape in development and another
  in production. The runtime now excludes it the same way; the frame still
  reaches the hook, as raw `data` with no envelope beside it.

- A connection's `messagesOut` and `bytesOut` count direct sends only, as
  the `CloseContext` declaration says: `publish`, `batch`, `publishBatched`,
  `publishWire`, `publishWireBatch` and the relay receive half no longer
  charge every subscriber they reach, so an app reading its close context
  gets the same figures on this adapter as on the family's native tier,
  where the fan-out has no per-connection hook. `send`, `sendWire`,
  `sendWireBatch`, `sendTo`, `adviseReconnect`, the request lane's outbound
  frame, coalesced sends once accepted, every control frame (the welcome,
  acks and wire-id announces among them), the resume gap-fill and its marker
  still count, and so does `publishGame`, which is a per-viewer walk on both
  adapters and charges for the same reason a direct send does. A binary
  frame counts the bytes on the socket, header included, rather than the
  codec payload inside it: this raises what a wire-capable or game-capable
  connection reports by the frame header of each binary frame it took.

- `ws_publish_outcomes_total` classifies every fan-out from the walk that
  delivered it. `publish`, a declined wire frame with no exclusion, and each
  entry of a wire batch on its JSON fast path read the registry's subscriber
  count before their walk, so a registered socket with no facade, a socket
  whose send threw, and a socket closed between the count and the walk were
  reported as reached on those three lanes and as reaching nobody on every
  other. The declined frame with no exclusion now runs the same fan-out
  primitive `publish` runs, on the relay path too, and reports whether a
  send was accepted, as `publish` does. On the wire batch's JSON fast path
  a connection whose transport throws is charged one closed-socket abort per
  entry, as N `publishWire` calls would be.

- The single subscribe lane consults its post-await gates in the order the
  svelte-adapter-uws's single lane uses. The subscription cap answers before the wire
  authorization landing, so a connection that is both full and unauthorized
  hears `RATE_LIMITED` there, and the landing runs after the resume await, so
  a gate armed while the subscribe was parked in its hook or its resume
  refuses the install and closes the resume buffer the lane opened. The batch
  lane's revocation check in front of the resume hook reads the gate fresh
  rather than from its pre-await snapshot, so a gate armed while the batch
  was parked no longer serves the denied topic's replay history in the same
  frame that denies the subscription.

- `publishWireBatch` on the stateful lane resolves the exclusion per entry:
  the call-level `excludeWs` is the default and an entry carrying its own
  overrides it, so the author hears the entry that names someone else. The
  lane skipped the call-level socket for the whole batch.

- `publishGame` charges the SENDER's frozen attribution tenant, never the
  topic resolver's: the client relaying through the game lane is the party
  whose budget the fan-out spends.

- A throwing resume hook is reported as the `resume.hook-failed` operational
  event, and a certificate renewal that does not validate as
  `tls.reload-skipped`; both were console lines. A default-context swap that
  fails mid-apply is `tls.swap-failed` and arms its own one-shot retry, which
  the server's close clears and which fires only for the server that armed
  it. The registry carries `ADAPTER-ERR-TLS-SWAP`, `ADAPTER-ERR-SINK-FAILED`,
  `ADAPTER-ERR-PRESSURE-LISTENER` and `ADAPTER-ERR-EGRESS-EVICTED` for the
  events the runtime already emitted without an entry.

- A closed socket still answers `getUserData()`, on the production facade and
  on the test server's: the userData object outlives the handle, as the
  family's socket keeps it, and a send or request on the closed socket refuses
  at the send. `platform.request` on a peer-closed socket therefore reports
  that the frame could not be sent rather than that it was never sent.

- The `Platform` declaration carries `trace`, `bumpTopicEpoch`, a typed
  `traceContext` and a readonly `requestId`, the way the family declares
  them; `publish` accepts the same `seq` values as the runtime (`bigint` and
  `null` included).

- A custom 101 header named `Connection`, `Upgrade`, `Sec-WebSocket-Accept`,
  `Sec-WebSocket-Extensions` or `Sec-WebSocket-Protocol` is refused by
  `upgradeResponse()` in any letter case; it went out beside the server's own
  line and a conforming client refused the handshake with nothing logged.

- A removed or replaced certificate directory no longer spins the watcher: an
  event naming the watched directory itself triggers an identity check, a
  removed directory closes the watch and reports once, a replaced one reports
  once and gets one final debounced read. The primary keeps the reference so a
  shutdown inside that window still clears the timer.

- The cohort-hook and settled-registry slots on `globalThis` are defined rather
  than assigned, so an accessor on either key can no longer swallow the
  publication.

- A frame that parses to a JSON array, a primitive or `null` reaches the app
  message hook at once, with `msg` set to what parsed.

- The test server charges its wire-id announces to the control budget, and a
  cohort announce the socket refused past its backpressure limit hands the
  shared id back and serves the joiner JSON.

- The test server resolves a batch entry's `seq: true` to its own counter draw
  and `seq: false` to no seq on the stateful lane, as production does.

- A resume flush that closed the connection stops the subscribe landing there
  instead of cohorting and acking a socket the runtime just closed.

- A request body sent without a Content-Type reaches the application on the
  SSR and admin lanes; the runtime reads every non-GET/HEAD body itself, where
  the previous reader handed the app a null body for exactly that request.

- The shutdown cleanup listeners run only after the in-flight requests have
  drained, so a listener that closes a pool cannot pull it out from under a
  request still being served.

- The cluster primary escalates a worker that reported ready and never
  reported its relay reader live, down the same request-exit and respawn
  path as an unresponsive one. The primary hands an unattached worker no
  relay frames, so no spill accumulates and it keeps acking heartbeats while
  missing every cross-worker publish its subscribers are owed. Judged
  against the steady timeout, since a healthy worker attaches in the tick it
  goes ready, and deliberately not tied to the boot deadline.

- The main request edge answers 400 for a target that ARRIVES inside the
  reserved admin prefix while its raw spelling was outside it, whether by
  resolution (`/foo/../__realtime/introspect`) or by percent-encoding
  (`/%5f%5frealtime/introspect`). The admin route matches the target as sent
  while the prerendered lookup and SvelteKit's router resolve and decode it,
  so both spellings skipped the admin lane and reached the app's own routing
  inside the namespace the adapter reserves. Refused rather than rerouted,
  because routing on the resolved path would let a caller reach the admin
  lane through a spelling a fronting proxy's ACL does not read as admin. The
  check runs ahead of the prerendered lookup, which decodes too, and only
  while the admin route is mounted: with no `admin()` export both spellings
  reach the app anyway.

- `If-Range` is evaluated with the strong comparison RFC 9110 requires. Every
  validator the static lane issues is weak by construction, so an `If-Range`
  carrying one now falls through to the full representation instead of
  authorising a splice onto bytes it does not vouch for. A plain `Range` is
  unaffected.

- A closing connection leaves the live set before any other release runs, so
  a throw in the unguarded teardown after it can no longer strand the entry
  in every publish walk and in the auditor's bookkeeping.

- A certificate reload validates every pair before it swaps any. The default
  context was taken the moment its own pair read cleanly, so a renewal that
  rewrote the default fully and left an extra pair's key half-written put the
  new default in front of clients while the failure line said the previous
  certificate was still being served. Nothing is swapped now until the
  default and every extra pair have built, and the failure line is true of
  the whole set.

- The SNI map is rebuilt from every extra certificate's final host list after
  a reload, in pair order, the same rule boot applies. Reconciling pair by
  pair over one shared map deleted a host an earlier pair still carried
  whenever a later pair dropped it, and clients of that host fell through to
  the default certificate with a valid one still loaded.

- Every thread that serves TLS runs one catch-up read once its listen socket
  is bound, so a renewal that landed between the boot read and the bind is
  served instead of waiting for the next event in its directory or, on a
  cluster worker, for the primary's next broadcast. A PKCS#12 bundle is gated
  on a digest of its bytes, so an unchanged bundle is no swap and records no
  generation. A certificate that does not parse is reported as the torn read
  it is rather than as one missing its subjectAltName. The expiry sentinel is
  disarmed with the watchers when the server closes.

- The graceful shutdown sequence runs in the documented order on every path.
  The app's `shutdown` hook runs first, while the listen socket is still bound
  and every WebSocket is still open, so a hook flushing a last frame has
  clients to flush it to; then the listener closes, WebSocket clients get their
  1001, in-flight requests drain, and the `sveltekit:shutdown` listeners run
  LAST, after the drain, so a listener closing a pool sees no request still
  using it. The hook previously ran after the WebSocket drain had already
  kicked every client, and the cleanup listeners ran before the drain.

- One budget bounds the whole sequence. The hook, the WebSocket drain and the
  HTTP drain race the same abort signal, so a hook that spends most of the
  budget leaves the drains only the remainder rather than a fresh allowance;
  a consumer calling the built handler's `shutdown({ timeoutMs })` directly
  gets the same bound derived from its number. The `deadline` handed to the
  hook and the cleanup listeners is a wall-clock epoch, as documented. A
  throw inside the sequence's own machinery no longer skips the close path,
  because the cleanup step it can come from is now the last one. The wait on
  the listener's own close is bounded by the same signal, with a cap when
  there is none: a socket whose upgrade was still inside the app's hook when
  the drain swept the live set is refused rather than opened if its hook
  resolves under a closing server, and a connection still held when that
  bound expires is reported as dropped and ends the shutdown as not clean.

- The dropped-requests line names the budget the operator configured, on the
  signal path as well as the direct one, and reads as svelte-adapter-uws spells it. The
  `sveltekit:shutdown` listener entries in the catalog carry svelte-adapter-uws's
  wording and order.

- A signal taken while the server module is still evaluating leaves the
  rotation before boot can announce readiness. The readiness flip previously
  reached only a signal that arrived after the module had loaded, so a
  `Ready for traffic` line could still follow a stop signal on the longer
  half of the boot window. The single-process path also announces the
  signal it received and the load-balancer delay it is waiting out, as the
  cluster paths already did, and the exit waits for stderr as well as stdout
  to take the final line.

- A resume frame's `lastSeenEpochs` map takes the same grant filter as its
  `lastSeenSeqs` map. The two arrive on one frame keyed the same way and the
  hook reads them together, so a topic dropped from the seqs and left in the
  epochs reached the hook by the other hand, carrying its generation as well as
  its name.

- The boot banner renders an adapter version or protocol revision it could not
  read as `unreadable` rather than `not installed`. Neither is an optional
  sibling: the adapter is what prints the line and the schema ships beside it,
  so a null there means its own packaged metadata was unreadable, and the old
  wording pointed an operator the opposite way.

- The readiness mirror on the shared counters agrees with the lifecycle state
  during boot. It began life reporting a server that was taking traffic while
  the lifecycle said `starting` and `/readyz` correctly refused, so a
  diagnostics surface reading the mirror and a load balancer reading the probe
  disagreed for all of startup - the one window where the socket is
  already bound but the instance must not be routed to.

- `beginDrain()` reports whether it was the call that began the drain. The
  signal handler and `shutdown()` both call it, so a caller that announces the
  drain had no way to avoid saying it twice.

- A throw from the shutdown sequence's own machinery is reported through
  `ADAPTER-ERR-SHUTDOWN-FAILED` with the error attached, and the sequence still
  finishes and exits. It was being caught and printed as an unindexed line, so
  an operator who searched for the documented id found nothing.

- A single-process server no longer shuts down silently. It announces that it
  has begun draining, and ends with whether the stop was clean - `Shutdown
  complete in Xms.`, or a line naming it as not clean when requests were
  dropped or cleanup did not finish. Previously it flipped readiness, ran the
  hooks, drained and exited without printing anything, so the only evidence a
  shutdown had happened was that the process was gone. The clustered paths
  already reported both.

  `SHUTDOWN_TIMEOUT=0` now says so on the way down. An unbounded shutdown is a
  real trade rather than a default, and the operator who chose it should be
  able to see that nothing will cut a wedged hook off.

  A `SIGTERM` that arrives while the server is still booting no longer lets it
  announce `Ready for traffic` on the way out. Readiness moves off `starting`
  when the signal is taken, not when the doomed boot finishes - an instance
  that reports itself ready one tick before it exits is how a rolling deploy
  convinces itself the replacement came up healthy.

- `sveltekit:shutdown` listeners run concurrently and are bounded as a group,
  rather than being awaited one after another. One slow listener no longer
  consumes the budget the rest were meant to share, and a listener that never
  settles no longer denies every later one its turn. Each listener also
  receives a context object - `{ reason, signal, deadline }` - alongside the
  reason it already got.

  A listener that rejects and one that throws synchronously are now reported
  as two different things, because they fail at different points and usually
  for different reasons.

- The dropped-requests line names the budget that was actually configured. It
  was reporting whatever the HTTP drain had left after the WebSocket drain took
  its share - neither the number anyone set nor a whole one.

- The app's WebSocket `shutdown` hook runs on every close path, not only when
  the adapter's own entry drives the shutdown. It is now invoked from
  `shutdown()` itself, so a consumer that imports the built handler and closes
  the server directly gets the hook it was promised; previously that path ran
  no hook at all, and the budget the hook is bounded by was therefore in force
  only for a shutdown the entry started.

  The hook's context also carries `reason` again - the signal name that started
  the shutdown. Without it a hook cannot tell a rolling restart from a
  crash-loop kill, or decide how much of its flush it still has time for. It
  was being dropped between the entry and the hook.

- The app's WebSocket `shutdown` hook runs under the shutdown budget and is
  handed a `signal` and a `deadline` to honour. It was awaited outright with
  nothing but `{ platform }`, so a hook that never settled held the close path
  open for as long as the process lived, and nothing was printed to say why the
  shutdown had stopped making progress.

  The hook is now raced against the budget. When it loses,
  `ADAPTER-ERR-WS-SHUTDOWN-HOOK-UNSETTLED` reports how long it ran and that
  whatever it was flushing did not finish, and the drain proceeds. The hook is
  not interrupted - user code cannot be - but it no longer holds the close path,
  and `signal` is how a hook that wants to give up cleanly can. A hook that
  finishes inside the budget is silent, as before.

- Three failures the runtime already reports are in the error catalog:
  `ADAPTER-ERR-EGRESS-REFUSED`, `ADAPTER-ERR-EGRESS-TENANT-RESOLVER` and
  `ADAPTER-ERR-PRESSURE-RATE-LISTENER`. The lines were being printed with no
  indexed entry behind them, so an operator who pasted one into `docs/errors.md`
  found nothing - which is the one moment the catalog exists for.

- A handler module can be started again after it has been shut down. The drain
  latch and the lifecycle state belong to one lifecycle, but both were
  module-scope and neither was ever cleared, so a second `start()` ran against a
  state left at `closed`. Since draining means "not ready", that boot bound its
  port, answered HTTP, and refused every WebSocket upgrade with 503 - reachable
  and useless for the thing the adapter is for. A third reached `listen()` on a
  server that was never unbound.

  Both are re-armed at the top of a new `start()` rather than by relaxing the
  readiness flip, which stays guarded on `starting` so that a stop signal
  arriving during a boot still wins over it. Within a single lifecycle the drain
  latch is untouched, so two concurrent callers still share one run and live
  sockets get one advisory and one close frame.

- A failed bind says which address failed and why. It printed neither: the emit
  built a record with a `dataClass` the observability schema does not declare,
  so the record was rejected, the rejection was swallowed (telemetry must not
  turn the failure it reports into a crash), and the last line before
  `exit(1)` was a complaint about an invalid record shape. The catalog entry
  could not have rescued it either - its problem prefix was null, which makes
  the registry-built diagnostic unbuildable.

  `ADAPTER-ERR-LISTEN` is now a composed fatal on `runtime.listener`, emitted
  through the registry so the printed line and the catalog entry an operator
  looks the ID up in are the same bytes, and it carries the real `errno`:
  a port conflict reports `EADDRINUSE` against the host and port that failed.
  Its consequence and recovery text describes the two modes this adapter has -
  single-process, and a respawned worker under `CLUSTER_WORKERS`.

- The built config module reports the resolved `PROXY_PROTOCOL` value. It read
  the variable only to refuse `PROXY_PROTOCOL=1` and exported nothing, so the
  one eval-time knob every other one exposes was absent from the config
  surface, and a reader could not tell an adapter that declines the flag from
  one that ignores it. The refusal is unchanged: `PROXY_PROTOCOL=1` is still
  fatal at boot, so the value a built module carries is always `false`.

- The server says when it is ready for traffic. It announced the bind and then
  went quiet, and "Listening" is not the same claim: the socket is bound before
  the app's init hook and before warmup, so an operator reading only that line
  cannot tell a server that is taking requests from one still rendering its
  warmup paths. The line reports elapsed boot time and is printed only by a
  worker that serves traffic.

- `warmSSR`, `runWarmup` and `isWarmupRequest` are re-exported from the runtime
  handler, where the rest of the lifecycle surface already lives.

- The boot banner names this adapter, reports its own version, and is printed
  at all. It read the packaged metadata from `meta/svelte-adapter-uws/` while
  the build writes `meta/svelte-adapter-ws/`, so a production build found
  nothing there and fell back to a repository path a build does not contain -
  announcing itself under the wrong package name and its own version as "not
  installed". Nothing called the formatter either, so no build printed the line.

- The batch-admitted marker is written with a property definition rather than
  an assignment. A plain assignment walks the prototype chain, and every lane
  marks a fresh object literal, so an accessor installed on `Object.prototype`
  intercepted the write: it was handed the private token, and no own property
  was created at all. The second half needed no attacker - with any such
  accessor present, every entry of a batch re-took the decision its batch had
  already made, and the batch delivered a prefix and dropped its tail. The
  property stays own and enumerable, which is what the per-entry copies carry it
  by.

- The `tracing` adapter option is declared. The build validated it, serialized
  it and listed it among the known keys, but the published `AdapterOptions`
  never named it, so configuring the option the documentation describes was a
  type error.

- `websocket.compressCredentialedResponses` is read the way every other option
  is. The SSR lane reached it through a `typeof` guard rather than the plain
  read the rest of the runtime uses; the option worked, but a contract that
  follows option reads from the serialized payload could not see it, which is
  what such a contract exists to do.

- The posture export describes the deployment when CLUSTER_WORKERS is set. It
  is one socket path and the option is a build-time constant, so every worker
  evaluated the same install: each unlinked the previous owner's socket and
  bound its own, leaving only the last to bind reachable while the rest
  listened on orphaned inodes, and the first worker to shut down removed
  whichever socket was live at that moment. A consumer read one
  bind-order-chosen thread's posture and believed it was the server's - worse
  than reading none, since the export exists so an edge-defense daemon can act
  on it, and it would have acted on a quiet worker while a sibling was under
  siege. The primary owns the socket now. Each worker reports its posture
  inward on the same two occasions it used to push locally - every transition
  and every 1 Hz sample - and the primary serves the aggregate: the highest
  posture any worker is in, carrying THAT worker's own `reason` and pressure
  numbers so the line stays internally consistent, plus a `workers` count of
  the threads it summarizes. A worker that exits is dropped rather than
  remembered, because the aggregate is the worst worker and a thread that died
  in siege would otherwise pin the deployment there for as long as the primary
  ran. The 1 Hz cadence is driven by the primary at a fixed rate rather than by
  the workers' samples, which would have made it a function of the worker
  count; when no worker has reported, the cadence stops, which is what the
  contract already means by silence. Single-process deployments are untouched:
  the worker still binds its own socket and its line carries no `workers`
  field. The path travels to the primary with the first report rather than
  through the environment, so the option stays the only place it is configured.

- A publish can no longer talk its way past the cluster sequence authority by
  claiming to be a relayed frame. `publishWire` has an origin side and a relay
  receive side, and one boolean picks between them: the relay side skips the
  clustered sequence-authority rule, skips the seq value check, skips the
  egress decision, skips the publish counter, stamps the number it was handed
  instead of drawing the topic counter, and does not relay onward. That boolean
  was read from two ordinary string properties on the caller's own options
  object, and an application reaches `publishWire` with an options object of its
  own: spelling them let the caller put any number on a topic's sequence, off
  the publish ledger and past an armed egress ceiling. Naming the key with a
  symbol does not settle it on its own, because a caller never has to name a
  key - only to pass an object that answers for every key, which a `Proxy` or an
  inherited getter does. So the marker is not a key at all: it is an argument
  compared by identity against a token the runtime never hands out, and the
  relay decision reads that same token rather than a `relay: false` the internal
  caller had to remember to pass beside it. The forged keys are not refused,
  they are ignored: the call becomes an ordinary origin publish. Off-cluster
  that publishes normally with a locally-stamped sequence. In a multi-worker
  runtime it is then the cluster sequence authority that turns it away, because
  an ordinary publish carrying no `{ seq, relay }` pair is what that
  check refuses - so a clustered app that was relying on the old keys sees a
  throw where it previously saw a publish. `svelte-adapter-ws/testing` carries
  its own copy of this lane and decides the same way; the dev plugin has no
  cross-worker relay to re-enter at all.

- The marker a batch uses to say "this call's egress decision is already taken"
  is compared by identity too. A batch is admitted whole or not at all, so its
  per-entry lanes carry a marker that stops an entry re-deciding; an options
  object that answered for every key satisfied that test and published past a
  ceiling the batch had never been admitted through. Making the value a symbol
  is not enough either, because a `get` trap is handed the key it is asked for
  and can echo it back. The marker's value is now something no caller is ever
  handed, and writing it and reading it go through one pair of helpers, so no
  lane can be left holding an older test.

- A handshake that never becomes a connection returns its upgrade permit. The
  permit was marked as transferred to the connection around the accept call,
  which is sound on svelte-adapter-uws's transport because its accept either opens or
  throws. The `ws` library has a third outcome: for a non-GET, a missing or
  malformed `Sec-WebSocket-Key`, a version other than 8 or 13, a rejected
  `shouldHandle`, an unparseable subprotocol or a bad permessage-deflate offer,
  it answers the peer itself and returns, calling nothing and throwing nothing.
  Each of those took a permit nothing could hand back, so two unauthenticated
  packets per permit walked `upgradeAdmission.maxConnections` down to zero and
  left the server refusing every client until it was restarted. The transfer is
  now marked where the accept actually lands, in both the built runtime and
  `svelte-adapter-ws/testing`.
- A refusal page's headers accumulate on a null-prototype object, so a header
  named `__proto__` can no longer hit `Object.prototype`'s setter and vanish
  with no own property and no error.
- `upgradeAdmission.waitingRoom.template` given a function warns at build time
  instead of being dropped in silence. A function cannot be serialized into the
  build, so the operator was served the built-in page believing theirs was in
  use; the template is an HTML string with `{{token}}` placeholders.
- The waiting-room renderer types the family declares - `WaitingRoomRenderer`
  and the context and result shapes around it - are exported. The harness's own
  type declarations already imported `WaitingRoomRenderer`, so
  `svelte-adapter-ws/testing` did not type-check.

- A `seq` the wire cannot carry is refused before the egress ceiling answers.
  The publish lanes validated the value as a side effect of stamping it, and
  the stamp is the last thing they do, so under an armed ceiling whose window
  had been crossed `publish(topic, event, data, { seq: '5' })` returned `false`
  - the same answer an ordinary shed gives - and raised the TypeError only once
  load dropped. A programming error must not surface on a schedule set by
  traffic. The check now runs first on `publish`, on `publishWire` for a frame
  this worker originates, and at the batch call gate, which also puts it ahead
  of the empty-entries return so an empty batch refuses what a full one
  refuses.

- A batch entry's `seq` is judged through the shared resolver, in the pass that
  runs before anything is stamped, admitted or delivered. Production and the
  in-process harness each restated the table with a number-only check, which
  accepted a positive integer above the wire's safe-integer range and left the
  refusal to the stamping loop - by which point earlier entries of the same
  batch had already been stamped and the egress ceiling had already answered,
  so a batch that never went out whole still moved the topic sequence and put
  frames on the wire. The entry lane now takes bigint, `true` and `null` the
  way the options lane does, and a refusal names the position of the entry that
  carried the bad value.

- `PORT=0` with `CLUSTER_WORKERS` set refuses the boot. Every io worker binds
  the shared port itself, so an ephemeral port hands each worker a different
  kernel-assigned one: the fleet came up green, logged success, and served on
  as many ports as it had workers, none of which anything upstream knew to
  reach. Refused with the other value contradictions, ahead of the platform
  checks, because it holds on every platform.

- The cluster sequence gate takes every spelling the stamp takes. `seq: null`
  and a bigint authority reached the stamp as legal values but were refused by
  the clustered gate, which answered a topology error about relay settings and
  worker counters for a value the publish contract documents as fine. Worse on
  the batch surface: the refusal that stops one `options.seq` from numbering
  many entries only tested the number spelling, so a bigint slipped past it and
  stamped the same sequence onto every entry of the batch. That is not a
  failure a caller can see - it is a batch whose entries all claim one seq,
  which collapses a subscriber's watermark and makes resume discard the rest.
- The relay ring refuses a length prefix at or above 2^31 instead of decoding
  it negative. The unsign was applied to the top byte alone rather than to the
  whole or-chain, so the result came back as a signed integer: a negative
  length is not greater than the frame ceiling and not longer than the bytes in
  hand, so it passed both guards, then drove the parse offset deeply negative
  and span the reader through half a billion empty frames. That is exactly the
  corrupt stream the ceiling exists to refuse.

- A `subscribe` that asks to recover from an offset without carrying a `ref`
  is refused with an `error` frame carrying `RECOVER_REQUIRES_REF`, rather
  than being dropped in silence. Every other refusal on the subscribe path
  answers nothing when the frame carries no ref, which is the documented ack
  policy, but it left a client replaying history unable to tell a served
  resume from a swallowed one, so it carried on from an offset whose gap
  nothing had reported. The refusal runs before the topic checks and the
  authorization hooks, so nothing can eat it first, and the built runtime and
  `svelte-adapter-ws/testing` answer it alike. On the built runtime the
  `subscribe-batch` form refuses the whole frame with a null topic, because
  one ref covers every history request its recover map names.

- Publish `seq` resolution accepts the values svelte-adapter-uws accepts and
  refuses the ones it refuses. `seq: null` means no seq instead of quietly
  drawing the in-memory counter, so a nullable column that arrives empty no
  longer marks the topic authoritative behind the caller's back. A bigint
  stamps as the explicit authority it spells rather than falling through to
  the counter. A string or an object throws instead of degrading resume
  dedup with nothing on the wire to notice by. A value above the
  safe-integer range is refused rather than stamped onto a space that cannot
  keep it distinct from its neighbour, which would strand a client watermark
  that only ever advances on a strict greater-than.

- A cert-directory watcher error after arming (a renewal's symlink swap
  removing the watched directory, EPERM on teardown) no longer crashes the
  cluster primary; the watcher closes itself and the degraded state is
  reported, matching the single-process watch.
- The primary's certificate identity record no longer misapplies
  `SSL_SNI_HOSTS` to the first certificate when extra certificates are
  configured; the override's semicolon groups then name hosts for the extra
  certificates, and with a single certificate the override names its own
  renewal hosts.
- A malformed entry anywhere in a cross-worker batched relay frame now
  refuses the whole batch at the hard tier before anything reaches a
  subscriber, matching the single-frame relay lane.
