package org.globsframework.network.exchange.impl.multi;

import java.util.List;

class ExchangeClientToAllServer extends AbstractExchangeClientToServer {
    private final ClientShare clientShare;

    public ExchangeClientToAllServer(long streamId, ClientShare clientShare, GlobMultiClientImpl.AckMgt ackMgt) {
        super(streamId, clientShare, ackMgt);
        this.clientShare = clientShare;
    }

    @Override
    boolean send(Data data, List<GlobMultiClientImpl.ServerAddress> sentTo) {
        return clientShare.sendToAll(data, sentTo);
    }
}
