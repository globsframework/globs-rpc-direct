package org.globsframework.network.exchange.impl.multi;

import org.globsframework.core.model.Glob;
import org.globsframework.network.exchange.Exchange;
import org.globsframework.network.exchange.impl.CommandId;
import org.globsframework.network.exchange.impl.DataSerialisationUtils;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

final class ExchangeClientToServer implements Exchange {
    private final long streamId;
    private final ClientShare clientShare;
    private final GlobMultiClientImpl.AckMgt ackMgt;
    private final Sender sender;
    private final AtomicInteger nextRequestId = new AtomicInteger(0);

    // How a stream picks its servers (one per SendOption), e.g. ClientShare::sendToAll : see ClientShare.
    @FunctionalInterface
    interface Sender {
        Targets send(ClientShare clientShare, Data data, boolean track);
    }

    private static final SendToSame NOTHING_SENT = glob ->
            CompletableFuture.failedFuture(new NoServerAvailableException("First payload reached no server"));

    ExchangeClientToServer(long streamId, ClientShare clientShare, GlobMultiClientImpl.AckMgt ackMgt, Sender sender) {
        this.streamId = streamId;
        this.clientShare = clientShare;
        this.ackMgt = ackMgt;
        this.sender = sender;
    }

    @Override
    public CompletableFuture<Boolean> send(Glob glob) {
        if (clientShare.getEndPointServers().length == 0) {
            return CompletableFuture.failedFuture(new RuntimeException("No endpoint server"));
        }
        final int requestId = nextRequestId.incrementAndGet();
        final CompletableFuture<Boolean> ack = ackMgt.newAck(requestId); // before the write : the ack may come back first
        final Data data = serialize(glob, requestId);
        final Targets sentTo = sender.send(clientShare, data, false);
        data.release();
        return sentTo != null ? ack : failed(requestId, new RuntimeException("Send failed"));
    }

    @Override
    public Delivery sendTracked(Glob glob) {
        if (clientShare.getEndPointServers().length == 0) {
            return new Delivery(CompletableFuture.failedFuture(new RuntimeException("No endpoint server")), NOTHING_SENT);
        }
        final int requestId = nextRequestId.incrementAndGet();
        final CompletableFuture<Boolean> ack = ackMgt.newAck(requestId);
        final Data data = serialize(glob, requestId);
        final Targets sentTo = sender.send(clientShare, data, true);
        data.release();
        if (sentTo == null) {
            return new Delivery(failed(requestId, new RuntimeException("Send failed")), NOTHING_SENT);
        }
        return new Delivery(ack, next -> sendTo(next, sentTo));
    }

    private CompletableFuture<Boolean> sendTo(Glob glob, Targets targets) {
        final int requestId = nextRequestId.incrementAndGet();
        final CompletableFuture<Boolean> ack = ackMgt.newAck(requestId);
        final Data data = serialize(glob, requestId);
        final boolean sent = targets.sendTo(clientShare, data);
        data.release();
        return sent ? ack : failed(requestId, new NoServerAvailableException("None of " + targets + " is connected"));
    }

    // returns the data with one writer reference held : the caller must release() it.
    private Data serialize(Glob glob, int requestId) {
        final Data data = clientShare.getFreeData();
        DataSerialisationUtils.serializeMessageData(glob, streamId, requestId, data.serializedOutput, data.binWriter);
        data.complete(streamId, requestId);
        data.incWriter();
        return data;
    }

    private CompletableFuture<Boolean> failed(int requestId, RuntimeException exception) {
        ackMgt.error(requestId, exception.getMessage()); // drop the pending ack
        // not the ack future : with NO_ACK it is already completed with true.
        return CompletableFuture.failedFuture(exception);
    }

    @Override
    public void close() {
        clientShare.releaseClient(streamId);
        final Data data = clientShare.getFreeData();
        data.serializedOutput.write(-streamId);
        data.serializedOutput.write(CommandId.CLOSE_STREAM.id);
        data.complete(-1, -1);
        data.incWriter();
        for (SendData endPointServeur : clientShare.getEndPointServers()) {
            endPointServeur.send(data);
        }
        data.release();
        ackMgt.close();
    }
}
