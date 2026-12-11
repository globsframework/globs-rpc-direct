package org.globsframework.network.exchange.impl.multi;

import org.globsframework.core.model.Glob;
import org.globsframework.core.utils.serialization.ByteBufferSerializationOutput;
import org.globsframework.network.exchange.Exchange;
import org.globsframework.network.exchange.impl.CommandId;
import org.globsframework.network.exchange.impl.DataSerialisationUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

abstract class AbstractExchangeClientToServer implements Exchange {
    private final long streamId;
    private final ClientShare clientShare;
    private final GlobMultiClientImpl.AckMgt ackMgt;
    private final AtomicInteger nextRequestId = new AtomicInteger(0);

    public AbstractExchangeClientToServer(long streamId, ClientShare clientShare, GlobMultiClientImpl.AckMgt ackMgt) {
        this.streamId = streamId;
        this.clientShare = clientShare;
        this.ackMgt = ackMgt;
    }

    @Override
    public CompletableFuture<Boolean> send(Glob data) {
        return send(data, null, null);
    }

    @Override
    public Delivery sendTracked(Glob data) {
        final List<GlobMultiClientImpl.ServerAddress> sentTo = new ArrayList<>(2);
        final CompletableFuture<Boolean> ack = send(data, sentTo, null);
        final GlobMultiClientImpl.ServerAddress[] targets = sentTo.toArray(new GlobMultiClientImpl.ServerAddress[0]);
        return new Delivery(ack, glob -> sendToSame(glob, targets));
    }

    private CompletableFuture<Boolean> sendToSame(Glob data, GlobMultiClientImpl.ServerAddress[] targets) {
        if (targets.length == 0) {
            return CompletableFuture.failedFuture(new NoServerAvailableException("First payload reached no server"));
        }
        return send(data, null, targets);
    }

    // targets == null : servers chosen by the stream's SendOption, written to sentTo when not null.
    // targets != null : only the connected servers among targets.
    private CompletableFuture<Boolean> send(Glob data, List<GlobMultiClientImpl.ServerAddress> sentTo,
                                            GlobMultiClientImpl.ServerAddress[] targets) {
        final SendData[] endPointServers = clientShare.getEndPointServers();
        if (endPointServers.length == 0) {
            return CompletableFuture.failedFuture(targets == null ? new RuntimeException("No endpoint server")
                    : noServerAvailable(targets));
        }
        final int requestId = nextRequestId.incrementAndGet();
        final CompletableFuture<Boolean> value = ackMgt.newAck(requestId);
        final Data sendableData = clientShare.getFreeData();
        final ByteBufferSerializationOutput serializedOutput = sendableData.serializedOutput;

        DataSerialisationUtils.serializeMessageData(data, streamId, requestId, serializedOutput, sendableData.binWriter);
        sendableData.complete(streamId, requestId);
        sendableData.incWriter();
        final boolean sent = targets == null ? send(sendableData, sentTo) : clientShare.sendTo(sendableData, targets);
        sendableData.release();
        if (!sent) {
            final RuntimeException exception = targets == null ? new RuntimeException("Send failed") : noServerAvailable(targets);
            ackMgt.error(requestId, exception.getMessage()); // drop the pending ack
            // not value : with NO_ACK it is already completed with true.
            return CompletableFuture.failedFuture(exception);
        }
        return value;
    }

    private static NoServerAvailableException noServerAvailable(GlobMultiClientImpl.ServerAddress[] targets) {
        return new NoServerAvailableException("None of " + Arrays.toString(targets) + " is connected");
    }

    abstract boolean send(Data data, List<GlobMultiClientImpl.ServerAddress> sentTo);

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
