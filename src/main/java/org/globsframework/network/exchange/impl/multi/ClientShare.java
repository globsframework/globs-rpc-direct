package org.globsframework.network.exchange.impl.multi;

import java.nio.ByteBuffer;

interface ClientShare {

    SendData[] getEndPointServers();

    // The SendOption strategies. They return null if no server took the data. With track, the result is every
    // server the data was written (or queued) to ; without, it is just one of them (no allocation).
    Targets sendToAll(Data data, boolean track);

    Targets sendToOne(Data data, boolean track);

    Targets sendToActive(Data data, boolean track);

    Targets sendToFirst(Data data, boolean track);

    // send to the server currently connected at this address ; false if none is, or the write failed.
    boolean sendTo(Data data, GlobMultiClientImpl.ServerAddress target);

    Data getFreeData();

    void release(Data data);

    void releaseClient(long current);

    void connectionLost(GlobMultiClientImpl.ServerAddress serverAddress);

    void connectionOK(GlobMultiClientImpl.ServerAddress serverAddress, EndPointServer endPointServer);

    ByteBuffer getFreeDirectBuffer();

    void releaseDirectBuffer(ByteBuffer readByteBuffer);
}
