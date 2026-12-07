package org.globsframework.network.rpc.direct.doc;

import org.globsframework.core.metamodel.GlobType;
import org.globsframework.core.metamodel.GlobTypeBuilder;
import org.globsframework.core.metamodel.GlobTypeBuilderFactory;
import org.globsframework.serialisation.model.FieldNumber;
import org.globsframework.core.metamodel.fields.IntegerField;
import org.globsframework.core.metamodel.fields.StringField;
import org.globsframework.core.model.Glob;
import org.globsframework.network.rpc.direct.ExposedEndPoint;
import org.globsframework.network.rpc.direct.GlobsServer;
import org.globsframework.network.rpc.direct.RpcGlobClient;
import org.globsframework.network.rpc.direct.impl.RpcGlobClientProxy;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Executes the snippets and claims of {@code doc/cookbook.md}. When one of them changes, change the
 * other.
 */
public class CookbookTest {

    public static class Ping {
        public static final GlobType TYPE;
        public static final IntegerField ID;
        public static final StringField MESSAGE;

        static {
            GlobTypeBuilder builder = GlobTypeBuilderFactory.create("ping");
            ID = builder.declareIntegerField("id", FieldNumber.create(1));
            MESSAGE = builder.declareStringField("message", FieldNumber.create(2));
            TYPE = builder.build();
        }
    }

    @Test
    public void requestResponseOverASocket() throws Exception {
        int port = 39217;
        GlobsServer server = GlobsServer.create();
        AtomicInteger calls = new AtomicInteger();
        try {
            ExposedEndPoint endPoint = server.addEndPoint("localhost", port);
            endPoint.addReceiver("/echo", (data, globInstantiator) -> {
                calls.incrementAndGet();
                return CompletableFuture.completedFuture(data);
            }, Ping.TYPE);

            RpcGlobClient client = new RpcGlobClientProxy("localhost", port);
            Glob ping = Ping.TYPE.instantiate().set(Ping.ID, 1).set(Ping.MESSAGE, "hello");
            Glob response = client.request("/echo", ping, Ping.TYPE).join();

            assertEquals(1, calls.get());
            assertEquals(1, response.get(Ping.ID).intValue());
            assertEquals("hello", response.get(Ping.MESSAGE));
        } finally {
            server.shutdown();
        }
    }
}
