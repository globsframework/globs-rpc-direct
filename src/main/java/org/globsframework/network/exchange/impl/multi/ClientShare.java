package org.globsframework.network.exchange.impl.multi;

import java.nio.ByteBuffer;
import java.util.List;

public interface ClientShare {

    SendData[] getEndPointServers();

    // sentTo : when not null, receives the address of each server the data was written (or queued) to.
    boolean sendToAll(Data data, List<GlobMultiClientImpl.ServerAddress> sentTo);

    boolean sendToOne(Data data, List<GlobMultiClientImpl.ServerAddress> sentTo);

    boolean sendToActive(Data data, List<GlobMultiClientImpl.ServerAddress> sentTo);

    boolean sendToFirst(Data data, List<GlobMultiClientImpl.ServerAddress> sentTo);

    // send to the currently connected servers among targets ; false if none took it.
    boolean sendTo(Data data, GlobMultiClientImpl.ServerAddress[] targets);

    Data getFreeData();

    void release(Data data);

    void releaseClient(long current);

    void connectionLost(GlobMultiClientImpl.ServerAddress serverAddress);

    void connectionOK(GlobMultiClientImpl.ServerAddress serverAddress, EndPointServer endPointServer);

    ByteBuffer getFreeDirectBuffer();

    void releaseDirectBuffer(ByteBuffer readByteBuffer);
}
