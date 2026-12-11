package org.globsframework.network.exchange.impl.multi;

import org.globsframework.core.metamodel.GlobType;
import org.globsframework.network.exchange.Exchange;
import org.globsframework.network.exchange.GlobMultiClient;
import org.globsframework.network.exchange.impl.CommandId;
import org.globsframework.serialisation.BinReaderFactory;
import org.globsframework.serialisation.BinWriterFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class GlobMultiClientImpl implements GlobMultiClient, ClientShare, EndPointServer.RequestAccess {
    private static final Logger log = LoggerFactory.getLogger(GlobMultiClientImpl.class);
    public static final int READ_BUFFER_SIZE = 10 * 1024;
    private final Lock serverAndConnectionLock = new ReentrantLock(); // prevent mixing adding new server and receiving a new request
    private final Condition condition = serverAndConnectionLock.newCondition();
    private final AtomicLong lastStreamId;
    private final Executor executorService;
    private final Map<Long, ClientConnectionInfo> requests = new ConcurrentHashMap<>();
    private final Selector selector;
    private final int maxMessageSize;
    private final BinWriterFactory binWriterFactory;
    private final Map<ServerAddress, EndPointServer> connecting = new ConcurrentHashMap<>();
    private final Map<ServerAddress, Endpoint> serverAddresses = new HashMap<>();
    private final Map<ServerAddress, EndPointServer> actifEndPoints = new HashMap<>();
    private final Set<ServerAddress> pendingServerAddresses = new HashSet<>();
    private final Deque<Data> freeSendableData = new ConcurrentLinkedDeque<>();
    private final Deque<ByteBuffer> freeReadBuffers = new ConcurrentLinkedDeque<>();
    private final BinReaderFactory binReaderFactory;
    private SendData[] activeServer = new SendData[0];
    private volatile ServerAddress activeEndPoint;
    private volatile boolean stop = false;

    public GlobMultiClientImpl(int maxMessageSize, Executor executor, BinReaderFactory binReaderFactory, BinWriterFactory binWriterFactory) throws IOException {
        this.maxMessageSize = maxMessageSize;
        this.binWriterFactory = binWriterFactory;
        lastStreamId = new AtomicLong(0);
        freeSendableData.add(new Data(maxMessageSize, this::release, binWriterFactory));
        freeSendableData.add(new Data(maxMessageSize, this::release, binWriterFactory));
        freeReadBuffers.add(ByteBuffer.allocateDirect(READ_BUFFER_SIZE));
        executorService = executor;
        selector = Selector.open();
        executorService.execute(this::flushPendingWrite);
        executorService.execute(this::connectServer);
        this.binReaderFactory = binReaderFactory;
    }

    private void connectServer() {
        serverAndConnectionLock.lock();
        try {
            while (!stop) {
                while (pendingServerAddresses.isEmpty() && !stop) {
                    condition.await(); // woken by connectionLost / add / close
                }
                Set<ServerAddress> dup = new HashSet<>(pendingServerAddresses);
                pendingServerAddresses.clear();
                for (ServerAddress serverAddress : dup) {
                    tryConnect(serverAddress);
                }
                condition.signalAll();
                // prevent looping too frequently on a pending server not responding : a full 5s, even if signaled
                // meanwhile (a refused connection calls connectionLost, which signals).
                long nanos = TimeUnit.SECONDS.toNanos(5);
                while (!stop && nanos > 0) {
                    nanos = condition.awaitNanos(nanos);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            serverAndConnectionLock.unlock();
        }
    }

    private boolean tryConnect(ServerAddress serverAddress) {
        try {
            if (!connecting.containsKey(serverAddress)) {
                final EndPointServer endPointServer = new EndPointServer(serverAddress, this::addPendingWrite,
                        this, this, executorService, binReaderFactory);
                connecting.put(serverAddress, endPointServer);
            }
            return true;
        } catch (IOException e) {
            pendingServerAddresses.add(serverAddress);
            return false;
        }
    }

    @Override
    public void ack(long streamId, int requestId) {
        final ClientConnectionInfo exchangeClientSide = requests.get(streamId);
        if (exchangeClientSide != null) {
            exchangeClientSide.ackMgt.received(requestId);
        }
    }

    @Override
    public void error(long streamId, int requestId, String errorMessage) {
        final ClientConnectionInfo exchangeClientSide = requests.get(streamId);
        if (exchangeClientSide != null) {
            exchangeClientSide.ackMgt.error(requestId, errorMessage);
        }
    }

    @Override
    public void close(long streamId) { // closed recieved from server
        final ClientConnectionInfo clientConnectionInfo = requests.get(streamId);
        if (clientConnectionInfo != null) {
            clientConnectionInfo.ackMgt().close();
            clientConnectionInfo.dataReceivedInfo().dataReceiver().close();
        }
    }

    @Override
    public DataReceivedInfo dataReceived(long streamId, int requestId) {
        final ClientConnectionInfo clientConnectionInfo = requests.get(streamId);
        if (clientConnectionInfo != null) {
            return clientConnectionInfo.dataReceivedInfo;
        }
        return null;
    }

    public interface AddPendingWrite {
        SetPendingWrite add(SocketChannel channel, PendingWrite pendingWrite);
    }

    interface SetPendingWrite {
        void set();
    }

    record PendingSelection(SocketChannel channel, PendingWrite pendingWrite) {
    }

    synchronized SetPendingWrite addPendingWrite(SocketChannel channel, PendingWrite pendingWrite) {
        try {
            final SelectionKey selectionKey = channel.register(selector, 0, new PendingSelection(channel, pendingWrite));
            return new SetPendingWriteForSelector(selectionKey);
        } catch (ClosedChannelException e) {
            throw new RuntimeException(e);
        }
    }

    void flushPendingWrite() {
        // owned by this single task, reused across endpoints.
        final ByteBuffer[] gatherBuffers = new ByteBuffer[64];
        try {
            while (!stop) {
                final int select = selector.select(1000);
                if (select != 0) {
                    final Set<SelectionKey> selectionKeys = selector.selectedKeys();
                    for (Iterator<SelectionKey> iterator = selectionKeys.iterator(); iterator.hasNext(); ) {
                        SelectionKey selectionKey = iterator.next();
                        if (selectionKey.isWritable()) {
                            final PendingSelection p = (PendingSelection) selectionKey.attachment();
                            final PendingWrite pendingWrite = p.pendingWrite();
                            while (true) {
                                final int toWrite = pendingWrite.gather(gatherBuffers);
                                if (toWrite == 0) {
                                    log.debug("GlobMultiClientImpl.flushPendingWrite no more remaining");
                                    selectionKey.interestOps(0);
                                    break;
                                }
                                try {
                                    // one syscall for the whole backlog instead of one per queued message.
                                    p.channel().write(gatherBuffers, 0, toWrite);
                                } catch (IOException e) {
                                    selectionKey.cancel();
                                    pendingWrite.close();
                                    break;
                                } finally {
                                    Arrays.fill(gatherBuffers, 0, toWrite, null);
                                }
                                if (!pendingWrite.releaseFullyWritten()) {
                                    log.debug("GlobMultiClientImpl.flushPendingWrite has remaining");
                                    break;
                                }
                            }
                        }
                        iterator.remove();
                    }
                }
            }
        } catch (IOException e) {
            if (!stop) {
                log.error("Error in flushPending " + e.getMessage(), e);
            }
        }
    }

    public record ServerAddress(String host, int port) {
    }

    public int waitForActifServer(int count, int timeoutInMSEC) {
        final long endAt = System.currentTimeMillis() + timeoutInMSEC;
        serverAndConnectionLock.lock();
        try {
            while (actifEndPoints.size() < count && System.currentTimeMillis() < endAt) {
                condition.await(Math.max(1, System.currentTimeMillis() - endAt), TimeUnit.MILLISECONDS);
            }
            return actifEndPoints.size();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } finally {
            serverAndConnectionLock.unlock();
        }
    }

    @Override
    public Endpoint add(String host, int port) throws IOException {
        final ServerAddress serverAddress = new ServerAddress(host, port);
        serverAndConnectionLock.lock();
        try {
            if (serverAddresses.containsKey(serverAddress)) {
                return serverAddresses.get(serverAddress);
            } else {
                if (!tryConnect(serverAddress)) {
                    if (pendingServerAddresses.size() == 1) {
                        condition.signalAll();
                    }
                }
                final Endpoint endpoint = new UnregisterEndpoint(serverAddress);
                serverAddresses.put(serverAddress, endpoint);
                return endpoint;
            }
        } finally {
            serverAndConnectionLock.unlock();
        }
    }

    private Data createConnectData(Long longExchangeClientSideEntry, String longExchangeClientSideEntry1, AckOption longExchangeClientSideEntry2) {
        final Data data = getFreeData();
        data.serializedOutput.write(-longExchangeClientSideEntry);
        data.serializedOutput.write(CommandId.NEW.id);
        data.serializedOutput.writeUtf8String(longExchangeClientSideEntry1);
        data.serializedOutput.write(longExchangeClientSideEntry2.opt);
        data.complete(-1, -1);
        data.incWriter();
        return data;
    }

    private Data closeConnectData() {
        final Data data = getFreeData();
        data.serializedOutput.write(-1L); // a frame starts with a long : write(-1) would emit 4 bytes only
        data.serializedOutput.write(CommandId.CLOSE.id);
        data.complete(-1, -1);
        data.incWriter();
        return data;
    }

    record ClientConnectionInfo(DataReceivedInfo dataReceivedInfo, String path, AckOption ackOption, AckMgt ackMgt,
                                AbstractExchangeClientToServer exchangeClientSide) {
    }

    @Override
    public Exchange connect(String path, DataReceiver dataReceiver, GlobType receiveType, AckOption ackOption, SendOption sendOption) {
        serverAndConnectionLock.lock();
        final AbstractExchangeClientToServer exchangeClientSide;
        try {
            final long streamId = lastStreamId.incrementAndGet();
            AckMgt ackMgt = ackOption == AckOption.NO_ACK ? NoAck.instance : new AckMgtImpl();
            final Data data = createConnectData(streamId, path, ackOption);
            for (SendData sendData : activeServer) {
                sendData.send(data);
            }
            data.release();
            DataReceivedInfo dataReceivedInfo = new DataReceivedInfo(dataReceiver, receiveType);
            exchangeClientSide = switch (sendOption) {
                case SEND_TO_ALL -> new ExchangeClientToAllServer(streamId, this, ackMgt);
                case SEND_TO_FIRST -> new ExchangeClientToFirstServer(streamId, this, ackMgt);
                case SEND_TO_ANY -> new ExchangeClientToRandomServer(streamId, this, ackMgt);
                case SEND_TO_ACTIVE -> new ExchangeClientToActifServer(streamId, this, ackMgt);
            };
            requests.put(streamId, new ClientConnectionInfo(dataReceivedInfo, path, ackOption, ackMgt, exchangeClientSide));
        } finally {
            serverAndConnectionLock.unlock();
        }
        return exchangeClientSide;
    }

    @Override
    public void close() {
        stop = true;
        final Data data = closeConnectData();
        for (SendData sendData : activeServer) {
            sendData.send(data);
        }
        try {
            selector.close();
        } catch (IOException e) {
        }
        // snapshot under the lock : connectServer/connectionLost mutate actifEndPoints from another thread.
        final List<EndPointServer> toShutdown = new ArrayList<>();
        serverAndConnectionLock.lock();
        try {
            toShutdown.addAll(connecting.values());
            toShutdown.addAll(actifEndPoints.values());
            condition.signalAll();
        } finally {
            serverAndConnectionLock.unlock();
        }
        for (EndPointServer endPointServer : toShutdown) { // outside the lock : shutdown calls back connectionLost
            try {
                endPointServer.shutdown();
            } catch (Exception e) {
            }
        }
    }

    interface AckMgt {

        void close();

        CompletableFuture<Boolean> newAck(int lSeq);

        void received(int requestId);

        void error(int requestId, String errorMessage);
    }


    private static void addSentTo(List<ServerAddress> sentTo, SendData sendData) {
        if (sentTo != null) {
            sentTo.add(sendData.serverAddress());
        }
    }

    @Override
    public boolean sendToActive(Data data, List<ServerAddress> sentTo) {
        // scan the copy-on-write snapshot : actifEndPoints is a HashMap mutated under serverAndConnectionLock.
        final ServerAddress target = activeEndPoint;
        if (target == null) {
            return false;
        }
        for (SendData endPointServer : activeServer) {
            if (endPointServer.serverAddress().equals(target)) {
                if (endPointServer.send(data)) {
                    addSentTo(sentTo, endPointServer);
                    return true;
                }
                return false;
            }
        }
        return false;
    }

    @Override
    public boolean sendToAll(Data data, List<ServerAddress> sentTo) {
        boolean atLeastOne = false;
        for (SendData endPointServer : activeServer) {
            if (endPointServer.send(data)) {
                addSentTo(sentTo, endPointServer);
                atLeastOne = true;
            }
        }
        return atLeastOne;
    }

    @Override
    public boolean sendToOne(Data data, List<ServerAddress> sentTo) {
        final SendData[] copy = activeServer;
        final int length = copy.length;
        int random = (int) (Math.random() * length);
        for (int i = 0; i < length; i++) {
            final SendData endPointServer = copy[(i + random) % length];
            if (endPointServer.send(data)) {
                addSentTo(sentTo, endPointServer);
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean sendToFirst(Data data, List<ServerAddress> sentTo) {
        for (SendData endPointServeur : activeServer) {
            if (endPointServeur.send(data)) {
                addSentTo(sentTo, endPointServeur);
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean sendTo(Data data, ServerAddress[] targets) {
        final SendData[] copy = activeServer;
        boolean atLeastOne = false;
        for (ServerAddress target : targets) {
            for (SendData endPointServer : copy) {
                if (endPointServer.serverAddress().equals(target)) {
                    atLeastOne |= endPointServer.send(data);
                    break;
                }
            }
        }
        return atLeastOne;
    }

    @Override
    public SendData[] getEndPointServers() {
        return activeServer;
    }

    public Data getFreeData() {
        Data sendableData = freeSendableData.poll();
        if (sendableData == null) {
            sendableData = new Data(maxMessageSize, this::release, binWriterFactory);
        }
        sendableData.reset();
        return sendableData;
    }

    public void release(Data data) {
        freeSendableData.offer(data);
    }

    @Override
    public void releaseClient(long current) {
        requests.remove(current);
    }

    @Override
    public void connectionLost(ServerAddress serverAddress) {
        serverAndConnectionLock.lock();
        try {
            actifEndPoints.remove(serverAddress);
            connecting.remove(serverAddress); // a failed attempt must not block the next tryConnect
            activeServer = actifEndPoints.values().toArray(new EndPointServer[0]);
            if (!stop && serverAddresses.containsKey(serverAddress)) { // not after close() or unregister()
                pendingServerAddresses.add(serverAddress);
                condition.signalAll(); // connectServer may be parked on an empty pending set
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            serverAndConnectionLock.unlock();
        }
    }

    @Override
    public void connectionOK(ServerAddress serverAddress, EndPointServer endPointServer) {
        serverAndConnectionLock.lock();
        try {
            for (Map.Entry<Long, ClientConnectionInfo> longExchangeClientSideEntry : requests.entrySet()) {
                final Data data = createConnectData(longExchangeClientSideEntry.getKey(), longExchangeClientSideEntry.getValue().path,
                        longExchangeClientSideEntry.getValue().ackOption);
                if (!endPointServer.send(data)) {
                    data.release();
                    throw new RuntimeException("Could not send data to " + serverAddress);
                }
                data.release();
            }
            connecting.remove(serverAddress);
            pendingServerAddresses.remove(serverAddress);
            actifEndPoints.put(serverAddress, endPointServer);
            activeServer = actifEndPoints.values().toArray(new EndPointServer[0]);
        } finally {
            serverAndConnectionLock.unlock();
        }
    }

    public ByteBuffer getFreeDirectBuffer() {
        final ByteBuffer poll = freeReadBuffers.poll();
        if (poll != null) {
            return poll;
        }
        return ByteBuffer.allocateDirect(READ_BUFFER_SIZE);
    }

    public void releaseDirectBuffer(ByteBuffer readByteBuffer) {
        freeReadBuffers.offer(readByteBuffer);
    }

    private class SetPendingWriteForSelector implements SetPendingWrite {
        private final SelectionKey selectionKey;

        public SetPendingWriteForSelector(SelectionKey selectionKey) {
            this.selectionKey = selectionKey;
        }

        @Override
        public void set() {
            selectionKey.interestOps(SelectionKey.OP_WRITE);
            selector.wakeup();
        }
    }

    private class UnregisterEndpoint implements Endpoint {
        private final ServerAddress serverAddress;

        public UnregisterEndpoint(ServerAddress serverAddress) {
            this.serverAddress = serverAddress;
        }

        @Override
        public void setActive() {
            activeEndPoint = serverAddress;
        }

        @Override
        public Closeable unregister() {
            serverAndConnectionLock.lock();
            final EndPointServer remove;
            try {
                serverAddresses.remove(serverAddress);
                pendingServerAddresses.remove(serverAddress);
                remove = actifEndPoints.remove(serverAddress);
                activeServer = actifEndPoints.values().toArray(new EndPointServer[0]);
            } finally {
                serverAndConnectionLock.unlock();
            }
            if (remove != null) {
                return remove::shutdown;
            } else {
                return () -> {
                };
            }
        }
    }
}
