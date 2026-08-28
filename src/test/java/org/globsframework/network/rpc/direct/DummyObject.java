package org.globsframework.network.rpc.direct;

import org.globsframework.core.metamodel.GlobType;
import org.globsframework.core.metamodel.GlobTypeBuilder;
import org.globsframework.core.metamodel.fields.LongField;
import org.globsframework.core.metamodel.fields.StringField;
import org.globsframework.core.metamodel.impl.DefaultGlobTypeBuilder;
import org.globsframework.serialisation.model.FieldNumber;

class DummyObject {
    public static final GlobType TYPE;

    public static final LongField id;

    public static final StringField name;

    public static final LongField sendAt;

    public static final LongField receivedAt;

    static {
        final GlobTypeBuilder dummyObject = DefaultGlobTypeBuilder.init("DummyObject");
        id = dummyObject.declareLongField("id", FieldNumber.create(1));
        name = dummyObject.declareStringField("name", FieldNumber.create(2));
        sendAt = dummyObject.declareLongField("sendAt", FieldNumber.create(3));
        receivedAt = dummyObject.declareLongField("receivedAt", FieldNumber.create(4));
        TYPE = dummyObject.build();
    }
}
