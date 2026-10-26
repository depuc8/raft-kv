package raftkv.kv;

import raftkv.proto.Command;
import raftkv.proto.OpType;

/** Small factory helpers for building commands. */
public final class Commands {
    private Commands() {}

    public static Command get(String key) {
        return Command.newBuilder().setOp(OpType.GET).setKey(key).build();
    }

    public static Command put(String key, String value) {
        return Command.newBuilder().setOp(OpType.PUT).setKey(key).setValue(value).build();
    }

    public static Command delete(String key) {
        return Command.newBuilder().setOp(OpType.DELETE).setKey(key).build();
    }

    public static Command cas(String key, String expected, String value) {
        Command.Builder b = Command.newBuilder().setOp(OpType.CAS).setKey(key).setValue(value);
        if (expected == null) {
            b.setExpectAbsent(true);
        } else {
            b.setExpected(expected);
        }
        return b.build();
    }

    public static Command scan(String start, String end, int limit) {
        return Command.newBuilder().setOp(OpType.SCAN).setKey(start).setEndKey(end == null ? "" : end)
                .setLimit(limit).build();
    }

    public static Command noop() {
        return Command.newBuilder().setOp(OpType.NOOP).build();
    }

    public static boolean isRead(Command c) {
        return c.getOp() == OpType.GET || c.getOp() == OpType.SCAN;
    }
}
