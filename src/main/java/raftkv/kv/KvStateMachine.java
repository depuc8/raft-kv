package raftkv.kv;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import raftkv.proto.Command;
import raftkv.proto.CommandResult;
import raftkv.proto.KeyValue;
import raftkv.proto.KvSnapshot;
import raftkv.proto.OpType;
import raftkv.raft.StateMachine;

import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * Sorted key-value map plus a client session table.
 *
 * <p>Exactly-once: each client tags writes with (clientId, seq). The table keeps
 * the last seq and its result per client; a command whose seq is not newer is a
 * retry and returns the cached result without touching the map.
 */
public final class KvStateMachine implements StateMachine {

    private final TreeMap<String, String> data = new TreeMap<>();
    private final SessionTable sessions;
    private final boolean dedupe;
    private long lastAppliedIndex;

    public KvStateMachine() {
        this(true, 0);
    }

    /**
     * @param dedupe       false disables session dedupe (bug injection only)
     * @param sessionTtl   expire sessions idle for this many log entries (0 = never)
     */
    public KvStateMachine(boolean dedupe, long sessionTtl) {
        this.dedupe = dedupe;
        this.sessions = new SessionTable(sessionTtl);
    }

    @Override
    public Object apply(long index, ByteString bytes) {
        Command cmd;
        try {
            cmd = Command.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt command at index " + index, e);
        }
        return apply(index, cmd);
    }

    public CommandResult apply(long index, Command cmd) {
        lastAppliedIndex = Math.max(lastAppliedIndex, index);
        if (cmd.getOp() == OpType.NOOP || cmd.getOp() == OpType.OP_UNSPECIFIED) {
            sessions.expire(index);
            return CommandResult.getDefaultInstance();
        }
        boolean tracked = dedupe && cmd.getClientId() != 0 && cmd.getSeq() > 0;
        if (tracked) {
            CommandResult cached = sessions.lookup(cmd.getClientId(), cmd.getSeq());
            if (cached != null) {
                return cached;
            }
            if (sessions.isStale(cmd.getClientId(), cmd.getSeq())) {
                // An older retry that arrives after the client moved on: never re-execute.
                return CommandResult.newBuilder().setOk(false).build();
            }
        }
        CommandResult result = execute(cmd);
        if (tracked) {
            sessions.record(cmd.getClientId(), cmd.getSeq(), result, index);
        }
        sessions.expire(index);
        return result;
    }

    /** Pure execution against the map; no session logic. */
    private CommandResult execute(Command cmd) {
        String key = cmd.getKey();
        String current = data.get(key);
        CommandResult.Builder r = CommandResult.newBuilder();
        if (current != null) {
            r.setValue(current).setFound(true);
        }
        switch (cmd.getOp()) {
            case GET -> r.setOk(current != null);
            case PUT -> {
                data.put(key, cmd.getValue());
                r.setOk(true);
            }
            case DELETE -> r.setOk(data.remove(key) != null);
            case CAS -> {
                boolean match = cmd.getExpectAbsent()
                        ? current == null
                        : current != null && current.equals(cmd.getExpected());
                if (match) {
                    data.put(key, cmd.getValue());
                }
                r.setOk(match);
            }
            case SCAN -> {
                r.clearValue().clearFound();
                scan(key, cmd.getEndKey(), cmd.getLimit(), r);
                r.setOk(true);
            }
            default -> throw new IllegalArgumentException("unknown op " + cmd.getOp());
        }
        return r.build();
    }

    private void scan(String start, String end, int limit, CommandResult.Builder r) {
        NavigableMap<String, String> range = end.isEmpty()
                ? data.tailMap(start, true)
                : data.subMap(start, true, end, false);
        int n = 0;
        for (Map.Entry<String, String> e : range.entrySet()) {
            if (limit > 0 && n++ >= limit) {
                break;
            }
            r.addEntries(KeyValue.newBuilder().setKey(e.getKey()).setValue(e.getValue()));
        }
    }

    /** Read-only execution used by ReadIndex / lease reads (never touches sessions). */
    public CommandResult read(Command cmd) {
        if (cmd.getOp() != OpType.GET && cmd.getOp() != OpType.SCAN) {
            throw new IllegalArgumentException("not a read: " + cmd.getOp());
        }
        return execute(cmd);
    }

    @Override
    public ByteString takeSnapshot() {
        KvSnapshot.Builder b = KvSnapshot.newBuilder();
        data.forEach((k, v) -> b.addData(KeyValue.newBuilder().setKey(k).setValue(v)));
        sessions.writeTo(b);
        return b.build().toByteString();
    }

    @Override
    public void restoreSnapshot(ByteString snapshot) {
        KvSnapshot s;
        try {
            s = KvSnapshot.parseFrom(snapshot);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt snapshot", e);
        }
        data.clear();
        for (KeyValue kv : s.getDataList()) {
            data.put(kv.getKey(), kv.getValue());
        }
        sessions.readFrom(s);
    }

    public int size() {
        return data.size();
    }

    public String get(String key) {
        return data.get(key);
    }

    public SessionTable sessions() {
        return sessions;
    }

    public long lastAppliedIndex() {
        return lastAppliedIndex;
    }

    /** Copy of the map, for tests that compare replicas. */
    public TreeMap<String, String> dump() {
        return new TreeMap<>(data);
    }
}
