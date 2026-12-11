package org.globsframework.network.exchange.impl.multi;

import java.util.Arrays;

/**
 * The servers a tracked payload was written to, keyed by address so that a resend follows a reconnection.
 * A single server is its {@link GlobMultiClientImpl.ServerAddress} itself : nothing is allocated for the
 * SEND_TO_FIRST / ANY / ACTIVE strategies.
 */
sealed interface Targets permits GlobMultiClientImpl.ServerAddress, Targets.ServerAddresses {

    // false if none of the targets is connected or took the data.
    boolean sendTo(ClientShare clientShare, Data data);

    record ServerAddresses(GlobMultiClientImpl.ServerAddress[] addresses) implements Targets {
        @Override
        public boolean sendTo(ClientShare clientShare, Data data) {
            boolean atLeastOne = false;
            for (GlobMultiClientImpl.ServerAddress address : addresses) {
                atLeastOne |= clientShare.sendTo(data, address);
            }
            return atLeastOne;
        }

        @Override
        public String toString() {
            return Arrays.toString(addresses);
        }
    }
}
