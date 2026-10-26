package raftkv.kv;

import org.junit.jupiter.api.Test;
import raftkv.proto.Command;
import raftkv.proto.CommandResult;

import static org.junit.jupiter.api.Assertions.*;

class KvStateMachineTest {

    private long idx;

    private CommandResult run(KvStateMachine sm, Command c) {
        return sm.apply(++idx, c);
    }

    @Test
    void putGetDelete() {
        KvStateMachine sm = new KvStateMachine();
        assertFalse(run(sm, Commands.get("a")).getFound());
        run(sm, Commands.put("a", "1"));
        assertEquals("1", run(sm, Commands.get("a")).getValue());
        assertTrue(run(sm, Commands.delete("a")).getOk());
        assertFalse(run(sm, Commands.delete("a")).getOk());
        assertFalse(run(sm, Commands.get("a")).getFound());
    }

    @Test
    void compareAndSet() {
        KvStateMachine sm = new KvStateMachine();
        assertTrue(run(sm, Commands.cas("k", null, "v1")).getOk(), "absent -> v1");
        assertFalse(run(sm, Commands.cas("k", null, "v2")).getOk(), "not absent any more");
        assertFalse(run(sm, Commands.cas("k", "wrong", "v2")).getOk());
        assertTrue(run(sm, Commands.cas("k", "v1", "v2")).getOk());
        assertEquals("v2", sm.get("k"));
    }

    @Test
    void scanIsSortedAndBounded() {
        KvStateMachine sm = new KvStateMachine();
        for (String k : new String[]{"d", "a", "c", "b", "e"}) {
            run(sm, Commands.put(k, k.toUpperCase()));
        }
        var r = run(sm, Commands.scan("b", "e", 0));
        assertEquals(3, r.getEntriesCount());
        assertEquals("b", r.getEntries(0).getKey());
        assertEquals("d", r.getEntries(2).getKey());
        assertEquals(2, run(sm, Commands.scan("a", "", 2)).getEntriesCount());
    }

    @Test
    void retriedWriteAppliesExactlyOnce() {
        KvStateMachine sm = new KvStateMachine();
        run(sm, Commands.put("x", "a"));
        Command cas = Commands.cas("x", "a", "b").toBuilder().setClientId(7).setSeq(1).build();
        CommandResult first = run(sm, cas);
        assertTrue(first.getOk());
        // Someone else changes x back to "a"; the retried CAS must not swap again.
        run(sm, Commands.put("x", "a"));
        CommandResult retry = run(sm, cas);
        assertEquals(first, retry, "retry returns the cached result");
        assertEquals("a", sm.get("x"), "retry did not re-execute");
    }

    @Test
    void staleRetryIsIgnored() {
        KvStateMachine sm = new KvStateMachine();
        Command p1 = Commands.put("x", "1").toBuilder().setClientId(9).setSeq(1).build();
        Command p2 = Commands.put("x", "2").toBuilder().setClientId(9).setSeq(2).build();
        run(sm, p1);
        run(sm, p2);
        run(sm, p1); // delayed duplicate of seq 1
        assertEquals("2", sm.get("x"));
    }

    @Test
    void withoutDedupeRetriesApplyTwice() {
        KvStateMachine sm = new KvStateMachine(false, 0);
        run(sm, Commands.put("x", "a"));
        Command cas = Commands.cas("x", "a", "b").toBuilder().setClientId(7).setSeq(1).build();
        run(sm, cas);
        run(sm, Commands.put("x", "a"));
        run(sm, cas);
        assertEquals("b", sm.get("x"), "bug flag really disables dedupe");
    }

    @Test
    void snapshotRoundTripIncludesSessions() {
        KvStateMachine sm = new KvStateMachine();
        run(sm, Commands.put("a", "1"));
        Command w = Commands.put("b", "2").toBuilder().setClientId(5).setSeq(3).build();
        run(sm, w);
        KvStateMachine copy = new KvStateMachine();
        copy.restoreSnapshot(sm.takeSnapshot());
        assertEquals(sm.dump(), copy.dump());
        assertEquals(3L, copy.sessions().lastSeq(5));
        copy.apply(100, Commands.put("b", "changed"));
        assertEquals(run(sm, w), copy.apply(101, w), "dedupe survives snapshot");
        assertEquals("changed", copy.get("b"));
    }

    @Test
    void sessionsExpireByLogIndex() {
        KvStateMachine sm = new KvStateMachine(true, 10);
        sm.apply(1, Commands.put("a", "1").toBuilder().setClientId(1).setSeq(1).build());
        sm.apply(5, Commands.put("a", "2").toBuilder().setClientId(2).setSeq(1).build());
        assertEquals(2, sm.sessions().size());
        sm.apply(12, Commands.noop());
        assertEquals(1, sm.sessions().size(), "client 1 idle > 10 entries");
        assertNull(sm.sessions().lastSeq(1));
    }
}
