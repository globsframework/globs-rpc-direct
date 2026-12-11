# AGENTS.md

This file provides guidance to AI coding agents (Claude Code, Codex, Vibe, …) when working with code in this repository.

> The workspace-level `/home/guiot/dev/globs/AGENTS.md` describes the globsframework ecosystem as a whole
> (Glob/GlobType metamodel, per-repo release cycles, directory ↔ artifactId table). Read it first; this file
> only covers what is specific to this repo.

## What this is

Directory `globs-network`, **artifactId `globs-rpc-direct`**, version 5.2-SNAPSHOT, Java 21.
From the README: *"a basic RPC client/server to exchange Glob. It use a simple direct socket in blocked mode.
It use one thread per connection."* That describes the `rpc.direct` half only — the repo actually ships **two
unrelated stacks** in one jar, sharing nothing but the `BinReader`/`BinWriter` payload encoding:

| Package | Shape | Sockets | Public entry points |
| --- | --- | --- | --- |
| `org.globsframework.network.rpc.direct` | request/response, one `CompletableFuture<Glob>` per call | blocking `Socket`, virtual threads | `GlobsServer.create()`, `RpcGlobClient.create(host, port)` |
| `org.globsframework.network.exchange` | long-lived named streams, fire-and-forget push both ways, optional ack | server blocking, multi-client NIO `Selector` | `GlobsServer.create(host, port)`, `GlobSingleClient.create()`, `GlobMultiClient.create()` |

Only `globs` (core) and `globs-bin-serialisation` are compile dependencies; everything else in the pom is
test scope (junit-jupiter, log4j2, dropwizard metrics, LMAX disruptor, globs-commandline).

## Build and test

```bash
mvn -o -f pom.xml test-compile
mvn -o -f pom.xml test
mvn -o -f pom.xml test -Dtest=MultiClientTest#sendToFirst      # single test method
mvn -o -f pom.xml test -Dtest=MultiClientTest -DNAME=mytest     # -DNAME routes logs to logs/rpc-mytest.log
```

Unlike most repos in the workspace, this one has **no `.github/` workflow and no `settings.xml`**; online
resolution of `org.globsframework:globs:5.5.0` / `globs-bin-serialisation:5.1.0` from
`maven.pkg.github.com/globsframework/*` needs credentials configured in your own `~/.m2/settings.xml`. `-o`
works once `~/.m2` is warm.

Only three JUnit 5 classes run under surefire — 7 tests, ~11 s for the whole `mvn test`, all binding real
localhost sockets:

- `MultiClientTest` (5 tests, ~1.7 s) — the real behavioural suite: multi-server fan-out, server
  restart/reconnect, `SEND_TO_FIRST`, wrong-type and unexpected-response handling.
- `PerfTest` (~7.4 s, the bulk of the run) and `AsyncSimpleServerTest` (~1.1 s) — throughput/latency
  harnesses that run a timed load loop and print histograms to stdout. `AsyncSimpleServerTest` binds
  **hard-coded port 3000**, so it fails if that port is taken and cannot run twice concurrently.

A passing run is noisy: shutdown paths log `Socket closed` / `Error in read` stack traces at ERROR from
`EndPointServer`, `AsyncSimpleClient` and `DirectExposedEndPoint`. Those are expected on teardown — check
the surefire summary, not the log output.

The other test-tree classes (`exchange/Server`, `ClientSend`, `MultiClientSend`, `MultiClientSendReply`,
`MultiClientSendReplyWithDisruptor`, `Dump`, `rpc/direct/Server`, `rpc/direct/Client`) are **`main()`
harnesses, not tests** — run by hand in separate JVMs, options parsed with `globs-commandline` into a nested
`Option` GlobType (`--port`, `--host`, …). `logs/`, `server.pcap`, `server-1.jfr`, `custom.jfc` at the repo
root are captured output from those runs, not source.

Test logging: `src/test/resources/log4j2.xml` writes to console and `logs/rpc-${sys:NAME:-app}.log`. Most
per-frame tracing is behind `log.isDebugEnabled()`; raise the `AsyncRoot` level to `debug` to see the frame
flow when debugging the exchange protocol.

## The exchange wire protocol

Everything in `network.exchange` speaks one framing, in both directions on the same socket. It is defined
implicitly across `ExchangeGlobsServer.MessageReader.run()`, `EndPointServer.read()`,
`GlobSingleClientImpl.read()` and `DataSerialisationUtils` — there is no spec file, so change all of them
together.

**Handshake.** Server writes `int 1` (version). Client writes `int 1` then a UTF-8 client id; the server
reads both and uses the id purely for log correlation.

**Frames.** First field is always a `long streamId`.

- `streamId >= 0` → data frame: `int requestId`, `int dataSize`, then exactly `dataSize` bytes of
  `BinWriter` payload. `DataSerialisationUtils.serializeMessageData` reserves the size slot and back-patches
  it, so frames are self-delimiting; readers set `limit(dataSize)` on the input and must `readToLimit()`
  afterwards, including on the error paths, or the stream desynchronises (the code throws
  `"Bug : stream not read to limit"` when it doesn't).
- `streamId < 0` → control frame carrying the **negated** stream id: `int` command from `CommandId`, then
  per-command args. `NEW(3)`: path (utf8) + `AckOption.opt` (int), client→server. `CLOSE_STREAM(4)`: no args,
  either direction. `CLOSE(1)`: closes the whole connection, client→server. `ACK(2)`: `int requestId`,
  server→client. `ERROR_DESERIALISATION(5)` / `ERROR_APPLICATIVE(6)`: `int requestId` + utf8 message,
  server→client — these complete the caller's ack future exceptionally.

`streamId` is minted per `connect()` on the client and is the routing key on both ends; `requestId` is
per-stream and only used to match acks/errors.

**Ack semantics** (`GlobClient.AckOption`, chosen at `connect()`, sent in the `NEW` frame): the server acks
before reading the payload (`WITH_ACK_BEFORE_READ_DATA`) or after the receiver returns
(`WITH_ACK_AFTER_CLIENT_CALL`); `NO_ACK` returns an already-completed future. `WITH_ACK_BEFORE_CLIENT_CALL`
is decoded by the server but **never acted on** — a stream using it never gets an ack.

**`SendOption`** (`SEND_TO_ALL` / `FIRST` / `ANY` / `ACTIVE`) selects the `ClientShare.sendToXxx`
strategy (a `Sender` method reference held by the single `ExchangeClientToServer`) that fans a message out. It is meaningful **only for `GlobMultiClient`**; `GlobSingleClientImpl` ignores
the parameter entirely.

## Architecture notes that span files

**`GlobMultiClientImpl` is the complex one** (`exchange/impl/multi/`). It multiplexes N servers behind one
`Exchange` and is the only fully non-blocking path:

- Two long-lived tasks on the caller-supplied `Executor`: `flushPendingWrite()` owns the shared write
  `Selector`, and `connectServer()` retries `pendingServerAddresses` every 5s under
  `serverAndConnectionLock`.
- Each `EndPointServer` owns its own read `Selector` and a thread parked in `select()`, feeding
  `NByteBufferSerializationInput` through the `refill(ByteBuffer)` callback — i.e. the reader looks blocking
  but is NIO underneath.
- Writes take the fast path in `EndPointServer.send()` (direct `channel.write`); only a partial write or an
  existing backlog pushes the buffer into `PendingWrite` and arms `OP_WRITE` on the shared selector.
- `Data` and the direct read `ByteBuffer`s are **pooled and manually refcounted** (`ClientShare.getFreeData()`
  / `Data.incWriter()` / `Data.release()`), because one `Data` may be handed to several `EndPointServer`s
  under `SEND_TO_ALL`. Every `getFreeData()` must be balanced; a missed `release()` silently leaks a buffer
  and a spurious one hands a live buffer to another sender.
- Resilience contract: on `connectionOK` the client **replays a `NEW` frame for every live stream** in
  `requests`, so subscriptions survive a server restart transparently; `connectionLost` drops the endpoint
  from `activeServer`, requeues the address (unless closed/unregistered) and wakes `connectServer`, which
  retries at most every 5s. `activeServer` is a copy-on-write array read without the lock on the send path.
- `Exchange.sendTracked` records the `ServerAddress` of each server the frame was written to; its
  `SendToSame` resends only to those, **keyed by address**, so it follows a reconnection of the same server
  (it cannot tell a network blip from a server restart). A target not connected at call time is skipped;
  none connected → immediate `NoServerAvailableException`.

**`ExchangeGlobsServer`** is one blocking thread per connection off the supplied `Executor`, plus a
single-thread acceptor. `GlobsServer.OnData.onData(...)` writes straight to the socket `OutputStream` using a
pooled `ResponseData`, from whatever thread the application calls it on, and **that write is not
synchronized** — concurrent `onData` calls on the same connection can interleave frames. Serialise per
connection on the application side.

**`rpc.direct`** is much smaller. Server (`DirectExposedEndPoint`) accepts on a single thread and runs each
connection on a virtual thread; responses are written under `synchronized (MessageReader.this)` when the
receiver's `CompletableFuture` completes. It uses core's `GlobsCache` scoped by an incrementing `requestId`
and releases the request and response globs after writing — a receiver that retains the `Glob` it was handed,
or the `GlobInstantiator` it was passed, will see it recycled underneath. Client (`AsyncSimpleClient`)
correlates with a monotonic `order` long over a `ConcurrentHashMap`; `RpcGlobClientProxy` lazily opens the
connection and discards it on any failure, so the next `request()` reconnects.

## Constraints to keep in mind when changing things

- **Every field of an exchanged `GlobType` needs a `FieldNumber`** (`globs-bin-serialisation`), e.g.
  `typeBuilder.declareIntegerField("id", FieldNumber.create(1))` — see `exchange/ExchangeData`. The TLV
  format matches fields by number, and both ends must pass compatible types to `connect(...)` / `onPath(...)`;
  a mismatch surfaces as an `ERROR_DESERIALISATION` frame, not an exception at the call site.
- **Outgoing messages are capped at 10 KB.** `ExchangeGlobsServer.DEFAULT_MESSAGE_SIZE`,
  `GlobMultiClientImpl.READ_BUFFER_SIZE`, and the `maxMessageSize` hard-coded in both `GlobMultiClient.create`
  overloads and `GlobSingleClientImpl` are all `10 * 1024` fixed `byte[]`. Reads refill across buffers, but a
  serialised glob larger than the buffer overruns the write side.
- `GlobSingleClientImpl` writes the version int but **not** the client-id string that
  `ExchangeGlobsServer.MessageReader` reads immediately after the version (`EndPointServer` does send it), so
  the single-client handshake is out of step with the current server. It has no JUnit coverage — only the
  `ClientSend` main harness. Verify it end-to-end before relying on or extending it.
- The `Exchange`/`GlobsServer` callbacks (`DataReceiver.receive`, `Receiver.receive`) run **on the socket
  reader thread**. Blocking in them stalls the whole connection; the perf harnesses hand off to a disruptor
  or an executor for exactly this reason.
