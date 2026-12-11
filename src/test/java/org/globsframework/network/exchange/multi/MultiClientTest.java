package org.globsframework.network.exchange.multi;

import org.globsframework.core.metamodel.GlobType;
import org.globsframework.core.metamodel.GlobTypeBuilder;
import org.globsframework.core.metamodel.GlobTypeBuilderFactory;
import org.globsframework.core.metamodel.fields.LongField;
import org.globsframework.core.model.Glob;
import org.globsframework.network.exchange.*;
import org.globsframework.serialisation.BinReaderFactory;
import org.globsframework.serialisation.BinWriterFactory;
import org.globsframework.serialisation.model.FieldNumber;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class MultiClientTest {

    @Test
    public void simpleMulti() throws IOException, InterruptedException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        GlobsServer server1 = GlobsServer.create("localhost", 0).with(executor).build();
        GlobsServer server2 = GlobsServer.create("localhost", 0).with(executor).build();
        GlobsServer server3 = GlobsServer.create("localhost", 0).with(executor).build();

        AtomicInteger count = new AtomicInteger(0);
        GlobsServer.OnClient onClient = new GlobsServer.OnClient() {
            @Override
            public GlobsServer.Receiver onNewClient(GlobsServer.OnData onData) {
                return new ResendReceiver(onData, count);
            }
        };
        server1.onPath("/path", onClient, ExchangeData.TYPE);
        server2.onPath("/path", onClient, ExchangeData.TYPE);
        server3.onPath("/path", onClient, ExchangeData.TYPE);

        final GlobMultiClient globMultiClient = GlobMultiClient.create();
        GlobMultiClient.Endpoint endpoint1 = globMultiClient.add("localhost", server1.getPort());
        GlobMultiClient.Endpoint endpoint2 = globMultiClient.add("localhost", server2.getPort());
        GlobMultiClient.Endpoint endpoint3 = globMultiClient.add("localhost", server3.getPort());
        final CountDataReceiver dataReceiver = new CountDataReceiver();
        final Exchange exchange = globMultiClient.connect("/path", dataReceiver, ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_ALL);

        int serverCount = globMultiClient.waitForActifServer(3, 1000);
        Assertions.assertEquals(3, serverCount);
        exchange.send(ExchangeData.create("d", 1, System.nanoTime())).join();
        long until = System.currentTimeMillis() + 2000;
        while (count.get() < 3 && until > System.currentTimeMillis()) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
            }
        }
        Assertions.assertEquals(3, count.get());
        until = System.currentTimeMillis() + 2000;
        while (dataReceiver.count.get() < 3 && until > System.currentTimeMillis()) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
            }
        }
        Assertions.assertEquals(3, dataReceiver.count.get());

        final CompletableFuture<Void> d = CompletableFuture.runAsync(() -> {
            for (int i = 0; i < 1000; i++) {
                exchange.send(ExchangeData.create("d", i, System.nanoTime())).join();
                try {
                    Thread.sleep(0, 300_000);
                } catch (InterruptedException e) {
                }
            }
        });

        server3.shutdown();
        server2.shutdown();
        Thread.sleep(1000);
        server3 = GlobsServer.create("localhost", 0, executor);
        endpoint3 = globMultiClient.add("localhost", server3.getPort());
        serverCount = globMultiClient.waitForActifServer(2, 1000);
        Assertions.assertEquals(2, serverCount);

        d.join();

        Assertions.assertTrue(count.get() > 1000);
        Assertions.assertTrue(dataReceiver.count.get() > 1000);

        endpoint1.unregister().close();
        endpoint2.unregister().close();
        endpoint3.unregister().close();

        server1.shutdown();
        server2.shutdown();
        server3.shutdown();
        executor.shutdown();
    }

    @Test
    void testRemoveServer() throws IOException, InterruptedException, ExecutionException, TimeoutException {
        GlobsServer server1 = GlobsServer.create("localhost", 0).with(Executors.newCachedThreadPool(new ThreadFactoryImpl("server1"))).build();
        GlobsServer server2 = GlobsServer.create("localhost", 0).with(Executors.newCachedThreadPool(new ThreadFactoryImpl("server2"))).build();
        GlobsServer server3 = GlobsServer.create("localhost", 0).with(Executors.newCachedThreadPool(new ThreadFactoryImpl("server3"))).build();

        AtomicInteger count = new AtomicInteger(0);
        GlobsServer.OnClient onClient = new GlobsServer.OnClient() {
            @Override
            public GlobsServer.Receiver onNewClient(GlobsServer.OnData onData) {
                System.out.println("MultiClientTest.onNewClient");
                return new ResendReceiver(onData, count);
            }
        };
        server1.onPath("/path", onClient, ExchangeData.TYPE);
        server2.onPath("/path", onClient, ExchangeData.TYPE);
        server3.onPath("/path", onClient, ExchangeData.TYPE);

        final GlobMultiClient globMultiClient = GlobMultiClient.create(Executors.newCachedThreadPool(new ThreadFactoryImpl("client")), BinReaderFactory.create(), BinWriterFactory.create());
        GlobMultiClient.Endpoint endpoint1 = globMultiClient.add("localhost", server1.getPort());
        GlobMultiClient.Endpoint endpoint2 = globMultiClient.add("localhost", server2.getPort());
        GlobMultiClient.Endpoint endpoint3 = globMultiClient.add("localhost", server3.getPort());
        final CountDataReceiver dataReceiver = new CountDataReceiver();
        final Exchange exchange = globMultiClient.connect("/path", dataReceiver, ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_FIRST);

        int serverCount = globMultiClient.waitForActifServer(3, 2000);
        Assertions.assertEquals(3, serverCount);
        final CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
            for (int i = 0; i < 10000; i++) {
                try {
                    exchange.send(ExchangeData.create("d", i, System.nanoTime())).get(1, TimeUnit.SECONDS);
                } catch (Exception e) {
                    System.out.println("MultiClientTest.testRemoveServer at " + i);
                    e.printStackTrace();
                    throw new RuntimeException(e);
                }
            }
        });

        Thread.sleep(100);
        final Closeable unregister3 = endpoint3.unregister();
        final Closeable unregister2 = endpoint2.unregister();
        Thread.sleep(100);
        unregister3.close();
        unregister2.close();

        future.get(10, TimeUnit.SECONDS);
        long until = System.currentTimeMillis() + 2000;
        while (count.get() < 10000 && until > System.currentTimeMillis()) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
            }
        }
        until = System.currentTimeMillis() + 2000;
        while (dataReceiver.count.get() < 10000 && until > System.currentTimeMillis()) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
            }
        }
        server1.shutdown();
        server2.shutdown();
        server3.shutdown();
    }

    @Test
    void sendToFirst() throws IOException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        GlobsServer server1 = GlobsServer.create("localhost", 0, executor);
        GlobsServer server2 = GlobsServer.create("localhost", 0, executor);
        GlobsServer server3 = GlobsServer.create("localhost", 0, executor);

        AtomicInteger count = new AtomicInteger(0);
        GlobsServer.OnClient onClient = new GlobsServer.OnClient() {
            @Override
            public GlobsServer.Receiver onNewClient(GlobsServer.OnData onData) {
                return new ResendReceiver(onData, count);
            }
        };
        server1.onPath("/path", onClient, ExchangeData.TYPE);
        server2.onPath("/path", onClient, ExchangeData.TYPE);
        server3.onPath("/path", onClient, ExchangeData.TYPE);

        final GlobMultiClient globMultiClient = GlobMultiClient.create();
        GlobMultiClient.Endpoint endpoint1 = globMultiClient.add("localhost", server1.getPort());
        GlobMultiClient.Endpoint endpoint2 = globMultiClient.add("localhost", server2.getPort());
        GlobMultiClient.Endpoint endpoint3 = globMultiClient.add("localhost", server3.getPort());
        final CountDataReceiver dataReceiver = new CountDataReceiver();
        final Exchange exchange = globMultiClient.connect("/path", dataReceiver, ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_FIRST);

        int serverCount = globMultiClient.waitForActifServer(3, 1000);
        Assertions.assertEquals(3, serverCount);
        exchange.send(ExchangeData.create("d", 1, System.nanoTime())).join();
        long until = System.currentTimeMillis() + 2000;
        while (count.get() < 1 && until > System.currentTimeMillis()) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
            }
        }
        Assertions.assertEquals(1, count.get());
        until = System.currentTimeMillis() + 2000;
        while (dataReceiver.count.get() < 1 && until > System.currentTimeMillis()) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
            }
        }
        Assertions.assertEquals(1, dataReceiver.count.get());
        server1.shutdown();
        server2.shutdown();
        server3.shutdown();
        executor.shutdown();
    }

    @Test
    void UnexpectedType() throws IOException, ExecutionException, InterruptedException, TimeoutException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        GlobsServer server1 = GlobsServer.create("localhost", 0, executor);
        AtomicInteger count = new AtomicInteger(0);
        GlobsServer.OnClient onClient = new GlobsServer.OnClient() {
            @Override
            public GlobsServer.Receiver onNewClient(GlobsServer.OnData onData) {
                return new ResendReceiver(onData, count);
            }
        };
        server1.onPath("/path", onClient, ExchangeData.TYPE);
        final GlobMultiClient globMultiClient = GlobMultiClient.create();
        GlobMultiClient.Endpoint endpoint1 = globMultiClient.add("localhost", server1.getPort());
        final CountDataReceiver dataReceiver = new CountDataReceiver();
        final Exchange exchange = globMultiClient.connect("/path", dataReceiver, ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_ALL);

        int serverCount = globMultiClient.waitForActifServer(1, 1000);
        Assertions.assertEquals(1, serverCount);
        try {
            exchange.send(UnexpectedType.TYPE.instantiate().set(UnexpectedType.id, 1L)).get();
        } catch (ExecutionException e) {
            Assertions.assertTrue(e.getCause().getMessage().startsWith("Error reading data for typeExchange (check declared/expected GlobType) For id unexpected type 8"));
        }

        Assertions.assertEquals(0, count.get());
        Assertions.assertEquals(0, dataReceiver.count.get());

        exchange.send(ExchangeData.create("d", 1, System.nanoTime())).join();

        Assertions.assertEquals(1, count.get());
        Assertions.assertEquals(1, dataReceiver.count.get());
        server1.shutdown();
        executor.shutdown();
    }


    @Test
    void UnexpectedResponse() throws IOException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        GlobsServer server1 = GlobsServer.create("localhost", 0, executor);
        AtomicInteger count = new AtomicInteger(0);
        GlobsServer.OnClient onClient = new GlobsServer.OnClient() {
            @Override
            public GlobsServer.Receiver onNewClient(GlobsServer.OnData onData) {
                return new GlobsServer.Receiver() {
                    @Override
                    public void receive(Glob data) {
                        count.incrementAndGet();
                        if (data.get(ExchangeData.id) == 1L) {
                            onData.onData(UnexpectedType.TYPE.instantiate().set(UnexpectedType.id, 1L));
                        } else {
                            onData.onData(data);
                        }
                    }

                    @Override
                    public void closed() {
                    }
                };
            }
        };
        server1.onPath("/path", onClient, ExchangeData.TYPE);
        final GlobMultiClient globMultiClient = GlobMultiClient.create();
        GlobMultiClient.Endpoint endpoint1 = globMultiClient.add("localhost", server1.getPort());
        final CountDataReceiver dataReceiver = new CountDataReceiver();
        final Exchange exchange = globMultiClient.connect("/path", dataReceiver, ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_ALL);

        int serverCount = globMultiClient.waitForActifServer(1, 1000);
        Assertions.assertEquals(1, serverCount);
        exchange.send(ExchangeData.create("sdf", 1, System.nanoTime())).join();
        exchange.send(ExchangeData.create("sdf", 2, System.nanoTime())).join();
        exchange.send(ExchangeData.create("sdf", 1, System.nanoTime())).join();
        exchange.send(ExchangeData.create("sdf", 2, System.nanoTime())).join();
        Assertions.assertEquals(4, count.get());
        Assertions.assertEquals(2, dataReceiver.count.get());
        server1.shutdown();
        executor.shutdown();
    }

    @Test
    void sendToSameServer() throws IOException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        final List<GlobsServer> servers = new ArrayList<>();
        final List<Set<Integer>> receivedByServer = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final GlobsServer server = GlobsServer.create("localhost", 0, executor);
            final Set<Integer> received = ConcurrentHashMap.newKeySet();
            server.onPath("/path", onData -> new RecordReceiver(received), ExchangeData.TYPE);
            servers.add(server);
            receivedByServer.add(received);
        }
        final GlobMultiClient globMultiClient = GlobMultiClient.create();
        for (GlobsServer server : servers) {
            globMultiClient.add("localhost", server.getPort());
        }
        final Exchange exchange = globMultiClient.connect("/path", new CountDataReceiver(), ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_ANY);
        Assertions.assertEquals(3, globMultiClient.waitForActifServer(3, 1000));

        for (int i = 0; i < 50; i++) {
            final Exchange.Delivery delivery = exchange.sendTracked(ExchangeData.create("first", i, System.nanoTime()));
            Assertions.assertTrue(delivery.ack().join());
            Assertions.assertTrue(delivery.sendToSame().send(ExchangeData.create("second", i + 1000, System.nanoTime())).join());
        }

        int total = 0;
        for (Set<Integer> received : receivedByServer) {
            for (int i = 0; i < 50; i++) {
                Assertions.assertEquals(received.contains(i), received.contains(i + 1000), "payload " + i);
            }
            total += received.size();
        }
        Assertions.assertEquals(100, total);

        globMultiClient.close();
        servers.forEach(GlobsServer::shutdown);
        executor.shutdown();
    }

    @Test
    void sendToSameAllServers() throws IOException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        final List<GlobsServer> servers = new ArrayList<>();
        final List<Set<Integer>> receivedByServer = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final GlobsServer server = GlobsServer.create("localhost", 0, executor);
            final Set<Integer> received = ConcurrentHashMap.newKeySet();
            server.onPath("/path", onData -> new RecordReceiver(received), ExchangeData.TYPE);
            servers.add(server);
            receivedByServer.add(received);
        }
        final GlobMultiClient globMultiClient = GlobMultiClient.create();
        // only the first two take the tracked payload.
        globMultiClient.add("localhost", servers.get(0).getPort());
        globMultiClient.add("localhost", servers.get(1).getPort());
        final Exchange exchange = globMultiClient.connect("/path", new CountDataReceiver(), ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_ALL);
        Assertions.assertEquals(2, globMultiClient.waitForActifServer(2, 1000));

        final Exchange.Delivery delivery = exchange.sendTracked(ExchangeData.create("first", 1, System.nanoTime()));
        Assertions.assertTrue(delivery.ack().join());

        globMultiClient.add("localhost", servers.get(2).getPort());
        Assertions.assertEquals(3, globMultiClient.waitForActifServer(3, 1000));

        Assertions.assertTrue(delivery.sendToSame().send(ExchangeData.create("second", 2, System.nanoTime())).join());
        exchange.send(ExchangeData.create("third", 3, System.nanoTime())).join();

        final long until = System.currentTimeMillis() + 2000;
        while (receivedByServer.stream().mapToInt(Set::size).sum() < 7 && System.currentTimeMillis() < until) {
            Thread.onSpinWait();
        }
        Assertions.assertEquals(Set.of(1, 2, 3), receivedByServer.get(0));
        Assertions.assertEquals(Set.of(1, 2, 3), receivedByServer.get(1));
        Assertions.assertEquals(Set.of(3), receivedByServer.get(2));

        globMultiClient.close();
        servers.forEach(GlobsServer::shutdown);
        executor.shutdown();
    }

    @Test
    void sendToSameFailsWhileDisconnectedAndResumesOnReconnect() throws IOException, InterruptedException {
        final ExecutorService executor = Executors.newCachedThreadPool();
        final Set<Integer> received1 = ConcurrentHashMap.newKeySet();
        final Set<Integer> received2 = ConcurrentHashMap.newKeySet();
        GlobsServer server1 = GlobsServer.create("localhost", 0, executor);
        final GlobsServer server2 = GlobsServer.create("localhost", 0, executor);
        server1.onPath("/path", onData -> new RecordReceiver(received1), ExchangeData.TYPE);
        server2.onPath("/path", onData -> new RecordReceiver(received2), ExchangeData.TYPE);
        final int port1 = server1.getPort();

        final GlobMultiClient globMultiClient = GlobMultiClient.create();
        globMultiClient.add("localhost", port1);
        Assertions.assertEquals(1, globMultiClient.waitForActifServer(1, 1000));
        final Exchange exchange = globMultiClient.connect("/path", new CountDataReceiver(), ExchangeData.TYPE,
                GlobClient.AckOption.WITH_ACK_AFTER_CLIENT_CALL, GlobClient.SendOption.SEND_TO_FIRST);

        final Exchange.Delivery delivery = exchange.sendTracked(ExchangeData.create("first", 1, System.nanoTime()));
        Assertions.assertTrue(delivery.ack().join());
        Assertions.assertEquals(Set.of(1), received1);

        globMultiClient.add("localhost", server2.getPort());
        Assertions.assertEquals(2, globMultiClient.waitForActifServer(2, 1000));

        server1.shutdown();
        final long until = System.currentTimeMillis() + 2000;
        while (globMultiClient.waitForActifServer(2, 0) != 1 && System.currentTimeMillis() < until) {
            Thread.sleep(10);
        }
        Assertions.assertEquals(1, globMultiClient.waitForActifServer(2, 0));

        // server 2 is connected, but it is not the one that took the first payload.
        final CompletionException exception = Assertions.assertThrows(CompletionException.class,
                () -> delivery.sendToSame().send(ExchangeData.create("lost", 2, System.nanoTime())).join());
        Assertions.assertInstanceOf(Exchange.NoServerAvailableException.class, exception.getCause());

        server1 = GlobsServer.create("localhost", port1, executor);
        server1.onPath("/path", onData -> new RecordReceiver(received1), ExchangeData.TYPE);
        Assertions.assertEquals(2, globMultiClient.waitForActifServer(2, 10_000));

        Assertions.assertTrue(delivery.sendToSame().send(ExchangeData.create("second", 3, System.nanoTime())).join());
        Assertions.assertEquals(Set.of(1, 3), received1);
        Assertions.assertEquals(Set.of(), received2);

        globMultiClient.close();
        server1.shutdown();
        server2.shutdown();
        executor.shutdown();
    }

    private static class RecordReceiver implements GlobsServer.Receiver {
        private final Set<Integer> received;

        RecordReceiver(Set<Integer> received) {
            this.received = received;
        }

        @Override
        public void receive(Glob data) {
            received.add(data.get(ExchangeData.id));
        }

        @Override
        public void closed() {
        }
    }

    private static class ResendReceiver implements GlobsServer.Receiver {
        AtomicInteger count;
        private final GlobsServer.OnData onData;

        public ResendReceiver(GlobsServer.OnData onData, AtomicInteger count) {
            this.onData = onData;
            this.count = count;
        }

        @Override
        public void receive(Glob data) {
            count.incrementAndGet();
            onData.onData(data);
        }

        @Override
        public void closed() {

        }
    }

    private static class CountDataReceiver implements GlobClient.DataReceiver {
        AtomicInteger count = new AtomicInteger(0);

        @Override
        public void receive(Glob glob) {
            count.incrementAndGet();
        }

        @Override
        public void close() {
        }
    }

    public static class UnexpectedType {
        public static final GlobType TYPE;

        public static LongField id;

        static {
            final GlobTypeBuilder typeBuilder = GlobTypeBuilderFactory.create("UnexpectedType");
            id = typeBuilder.declareLongField("id", FieldNumber.create(1));
            TYPE = typeBuilder.build();
        }
    }

    private static class ThreadFactoryImpl implements ThreadFactory {
        private final ThreadGroup threadGroup;
        private final AtomicInteger threadNumber = new AtomicInteger(1);

        private ThreadFactoryImpl(String name) {
            threadGroup = new ThreadGroup(name);
        }

        @Override
        public Thread newThread(Runnable r) {
            return new Thread(threadGroup, r, threadGroup.getName() + "-" + threadNumber.incrementAndGet());
        }
    }
}
