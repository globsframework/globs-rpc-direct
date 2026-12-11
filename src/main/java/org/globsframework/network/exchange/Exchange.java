package org.globsframework.network.exchange;

import org.globsframework.core.model.Glob;

import java.util.concurrent.CompletableFuture;

public interface Exchange {
    CompletableFuture<Boolean> send(Glob data); // synchronous send. CompletableFuture to handle ack

    Delivery sendTracked(Glob data);

    /**
     * Sends again to the servers that took the first payload of a {@link #sendTracked(Glob)}, whatever the
     * stream's SendOption. Servers are identified by their address: after a network disconnection/reconnection
     * the payload goes to the new connection of the same server. A target that is not connected at call time is
     * skipped; if none of them is, the returned future fails immediately with {@link NoServerAvailableException}.
     * The future completes like {@link #send(Glob)}: with an ack option, on the first ack received.
     * Reusable for any number of sends.
     */
    interface SendToSame {
        CompletableFuture<Boolean> send(Glob data);
    }

    class NoServerAvailableException extends RuntimeException {
        public NoServerAvailableException(String message) {
            super(message);
        }
    }

    record Delivery(CompletableFuture<Boolean> ack, SendToSame sendToSame) {
    }

    void close();
}
