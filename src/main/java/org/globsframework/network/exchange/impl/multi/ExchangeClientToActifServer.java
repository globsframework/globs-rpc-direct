package org.globsframework.network.exchange.impl.multi;

import java.util.List;

class ExchangeClientToActifServer extends AbstractExchangeClientToServer {
    private final ClientShare clientShare;

    public ExchangeClientToActifServer(long streamId, ClientShare clientShare, GlobMultiClientImpl.AckMgt ackMgt) {
        super(streamId, clientShare, ackMgt);
        this.clientShare = clientShare;
    }

    @Override
    boolean send(Data data, List<GlobMultiClientImpl.ServerAddress> sentTo) {
        return clientShare.sendToActive(data, sentTo);
    }
}
