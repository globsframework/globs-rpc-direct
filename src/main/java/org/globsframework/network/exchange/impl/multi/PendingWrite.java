package org.globsframework.network.exchange.impl.multi;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Deque;

class PendingWrite {
    private static final Logger log = LoggerFactory.getLogger(PendingWrite.class);
    private final Deque<DataWithByteBuffer> pendingWrites = new ArrayDeque<>();

    record DataWithByteBuffer(Data data, ByteBuffer buffer) {}

    /**
     * Fills buffers with what is queued, in order, and returns how many entries were set : they are meant to be
     * given to a gathering SocketChannel.write, so that a backlog leaves in a single syscall instead of one per
     * message. Nothing is dequeued here, releaseFullyWritten() does it once the write returned.
     */
    synchronized int gather(ByteBuffer[] buffers) {
        int count = 0;
        for (DataWithByteBuffer pendingWrite : pendingWrites) {
            if (count == buffers.length) {
                break;
            }
            buffers[count++] = pendingWrite.buffer();
        }
        return count;
    }

    /**
     * Releases every message the last write drained. Returns true when nothing is left, ie the caller may stop
     * asking for OP_WRITE : a remaining head means the socket is full and we have to wait for the next one.
     */
    synchronized boolean releaseFullyWritten() {
        while (!pendingWrites.isEmpty() && !pendingWrites.peek().buffer().hasRemaining()) {
            pendingWrites.pop().data().release();
        }
        return pendingWrites.isEmpty();
    }

    synchronized boolean addWriteIfNeeded(Data data) {
        if (pendingWrites.isEmpty()) {
            return false;
        } else {
            add(data);
            return true;
        }
    }

    /**
     * Gives every queued message back to the pool : they will never be written. Without this, a connection
     * dropped with a backlog leaks one pooled Data per queued message.
     */
    synchronized void close() {
        while (!pendingWrites.isEmpty()) {
            pendingWrites.pop().data().release();
        }
    }

    synchronized public void add(Data data) {
        if (log.isDebugEnabled()) {
            log.debug("add write pending " + data.requestId);
        }
        // a view of what is left to write : the Data byteBuffer is reused by the caller for the other endpoints.
        pendingWrites.add(new DataWithByteBuffer(data, data.byteBuffer.duplicate()));
    }
}
