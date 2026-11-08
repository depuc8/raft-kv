package raftkv.storage;

import com.google.protobuf.ByteString;

/** A state-machine image covering every entry up to {@code index}. */
public record Snapshot(long index, long term, ByteString data) {
    public static final Snapshot EMPTY = new Snapshot(0, 0, ByteString.EMPTY);
}
