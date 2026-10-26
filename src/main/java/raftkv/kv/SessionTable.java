package raftkv.kv;

import raftkv.proto.CommandResult;
import raftkv.proto.KvSnapshot;
import raftkv.proto.Session;

import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * Per-client last sequence number and result. Part of the replicated state, so
 * every replica makes the same dedupe decision (and the same expiry decision:
 * expiry is driven by log index, never by wall-clock time).
 */
public final class SessionTable {

    private record Entry(long lastSeq, CommandResult result, long lastActiveIndex) {}

    private final TreeMap<Long, Entry> table = new TreeMap<>();
    private final long ttlEntries;

    public SessionTable(long ttlEntries) {
        this.ttlEntries = ttlEntries;
    }

    /** Cached result if {@code seq} is exactly the last applied seq for this client. */
    public CommandResult lookup(long clientId, long seq) {
        Entry e = table.get(clientId);
        return e != null && e.lastSeq == seq ? e.result : null;
    }

    /** True if the client has already moved past {@code seq}. */
    public boolean isStale(long clientId, long seq) {
        Entry e = table.get(clientId);
        return e != null && seq < e.lastSeq;
    }

    public void record(long clientId, long seq, CommandResult result, long index) {
        table.put(clientId, new Entry(seq, result, index));
    }

    /** Drop sessions idle for more than ttl log entries. Deterministic across replicas. */
    public void expire(long currentIndex) {
        if (ttlEntries <= 0) {
            return;
        }
        Iterator<Map.Entry<Long, Entry>> it = table.entrySet().iterator();
        while (it.hasNext()) {
            if (currentIndex - it.next().getValue().lastActiveIndex > ttlEntries) {
                it.remove();
            }
        }
    }

    public int size() {
        return table.size();
    }

    public Long lastSeq(long clientId) {
        Entry e = table.get(clientId);
        return e == null ? null : e.lastSeq;
    }

    void writeTo(KvSnapshot.Builder b) {
        table.forEach((id, e) -> b.addSessions(Session.newBuilder()
                .setClientId(id).setLastSeq(e.lastSeq)
                .setLastResult(e.result).setLastActiveIndex(e.lastActiveIndex)));
    }

    void readFrom(KvSnapshot s) {
        table.clear();
        for (Session x : s.getSessionsList()) {
            table.put(x.getClientId(), new Entry(x.getLastSeq(), x.getLastResult(), x.getLastActiveIndex()));
        }
    }
}
