# globs-network cookbook

`org.globsframework:globs-network` (artifact `globs-rpc-direct`) — exchange Globs over sockets. The jar ships
**two unrelated stacks** sharing only the `BinReader`/`BinWriter` payload encoding. Read the core cookbook
first. Every snippet is executed by
`src/test/java/org/globsframework/network/rpc/direct/doc/CookbookTest.java`: keep the two in sync.

| Package | Shape | Entry points |
| --- | --- | --- |
| `org.globsframework.network.rpc.direct` | request/response, one `CompletableFuture<Glob>` per call, blocking socket, one thread per connection | `GlobsServer.create()`, `RpcGlobClient` |
| `org.globsframework.network.exchange` | long-lived named streams, push both ways, optional ack; NIO multi-client | `GlobsServer.create(host, port)`, `GlobSingleClient.create()`, `GlobMultiClient.create()` |

## rpc.direct: a server endpoint and a client call

```java
// server
GlobsServer server = GlobsServer.create();
ExposedEndPoint endPoint = server.addEndPoint("localhost", 39217);
endPoint.addReceiver("/echo", (data, globInstantiator) ->
        CompletableFuture.completedFuture(data), Ping.TYPE);

// client
RpcGlobClient client = new RpcGlobClientProxy("localhost", 39217);
Glob response = client.request("/echo", ping, Ping.TYPE).join();

server.shutdown();
```

- `addReceiver(path, receiver, receivedType)` registers a handler: it receives the request Glob and returns a
  `CompletableFuture<Glob>` with the response.
- `client.request(path, data, resultType)` sends one Glob and completes with the response Glob.

## exchange: named streams

`GlobsServer.create(host, port).build()` (NIO, several clients) with `getPort()` when bound to `0`;
clients `GlobSingleClient.create()` / `GlobMultiClient.create()` open named streams (`NEW` frame with a
path) and push Globs fire-and-forget in both directions, with an optional ack per frame. See
`exchange/multi/MultiClientTest` for fan-out, reconnect and `SEND_TO_FIRST` behaviour.

## Pitfalls

- rpc.direct binds a real blocking socket per endpoint: pick a free port (the exchange server reports it via
  `getPort()`; the direct one does not).
- Both stacks serialize payloads with globs-bin-serialisation (`BinWriter`/`BinReader`) **by field number**:
  annotate every exchanged field with `FieldNumber.create(n)` (from
  `org.globsframework.serialisation.model`), or the field is not written. Types must match on both sides —
  same name and field numbers, or a union with `__type__`.
- Shutdown logs `Socket closed` / `Error in read` stack traces at ERROR — expected on teardown.
