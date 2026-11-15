package raftkv.raft;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import raftkv.kv.KvStateMachine;
import raftkv.proto.AppendEntries;
import raftkv.proto.LogEntry;
import raftkv.proto.RaftMessage;
import raftkv.proto.RequestVote;
import raftkv.proto.RequestVoteReply;
import raftkv.storage.MemoryStorage;
import raftkv.storage.RaftStorage;
import raftkv.transport.Transport;
import raftkv.transport.sim.SimScheduler;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

/** Drives one RaftNode by hand to check the RequestVote rules and term handling. */
class VoteRulesTest {

    SimScheduler sched;
    MemoryStorage mem;
    RaftStorage storage;
    RaftNode node;
    Consumer<RaftMessage> deliver;
    final List<RaftMessage> sent = new ArrayList<>();
    /** votedFor as stored on disk at the moment each message was sent. */
    final List<Integer> votedForAtSend = new ArrayList<>();

    @BeforeEach
    void setUp() {
        sched = new SimScheduler();
        mem = new MemoryStorage();
        storage = mem.open();
        // node 0 has log [t1, t1, t2]
        storage.log().append(List.of(e(1, 1), e(2, 1), e(3, 2)));
        storage.log().sync();
        storage.meta().save(2, -1);
        RaftConfig cfg = new RaftConfig();
        cfg.id = 0;
        cfg.members = List.of(0, 1, 2);
        cfg.preVote = false;
        cfg.checkQuorum = false;
        cfg.electionTimeoutMinMs = 10_000; // keep the node a passive follower
        cfg.electionTimeoutMaxMs = 10_000;
        SimScheduler.Actor actor = sched.newActor("n0");
        Transport t = new Transport() {
            public void start(Consumer<RaftMessage> r) { deliver = r; }
            public void send(RaftMessage m) { sent.add(m); votedForAtSend.add(storage.meta().votedFor()); }
            public void close() {}
        };
        Applier applier = new Applier(sched.newActor("a0"), new KvStateMachine(), storage.snapshots());
        node = new RaftNode(cfg, actor, t, storage, applier);
        node.start();
        sched.runUntil(1);
    }

    static LogEntry e(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).build();
    }

    RaftMessage vote(int from, long term, long lastIndex, long lastTerm) {
        return RaftMessage.newBuilder().setFrom(from).setTo(0).setTerm(term)
                .setRequestVote(RequestVote.newBuilder().setLastLogIndex(lastIndex).setLastLogTerm(lastTerm)).build();
    }

    RequestVoteReply send(RaftMessage m) {
        sent.clear();
        votedForAtSend.clear();
        deliver.accept(m);
        sched.runUntil(sched.now() + 1);
        assertEquals(1, sent.size());
        return sent.get(0).getRequestVoteReply();
    }

    @Test
    void grantsToUpToDateCandidateAndPersistsBeforeReplying() {
        assertTrue(send(vote(1, 3, 3, 2)).getVoteGranted());
        assertEquals(1, votedForAtSend.get(0), "vote on disk before the reply was sent");
        assertEquals(3, storage.meta().term());
    }

    @Test
    void votesAtMostOncePerTerm() {
        assertTrue(send(vote(1, 3, 3, 2)).getVoteGranted());
        assertFalse(send(vote(2, 3, 10, 5)).getVoteGranted(), "already voted for 1 in term 3");
        assertTrue(send(vote(1, 3, 3, 2)).getVoteGranted(), "repeat request from the same candidate is fine");
        assertTrue(send(vote(2, 4, 3, 2)).getVoteGranted(), "new term, new vote");
    }

    @Test
    void rejectsCandidateWithOlderLastTerm() {
        assertFalse(send(vote(1, 3, 100, 1)).getVoteGranted(), "longer log but older last term");
        assertEquals(3, storage.meta().term(), "still adopts the higher term");
        assertEquals(-1, storage.meta().votedFor());
    }

    @Test
    void rejectsCandidateWithShorterLogInSameLastTerm() {
        assertFalse(send(vote(1, 3, 2, 2)).getVoteGranted());
        assertTrue(send(vote(2, 3, 3, 2)).getVoteGranted(), "equal log is up to date");
    }

    @Test
    void rejectsStaleTerm() {
        RequestVoteReply r = send(vote(1, 1, 3, 2));
        assertFalse(r.getVoteGranted());
        assertEquals(2, sent.get(0).getTerm(), "reply carries our newer term");
    }

    @Test
    void voteWithoutLogCheckBugGrantsStaleCandidate() {
        node.config().bugs.voteWithoutLogCheck = true;
        try {
            assertTrue(send(vote(1, 3, 1, 1)).getVoteGranted());
        } finally {
            node.config().bugs.voteWithoutLogCheck = false;
        }
    }

    @Test
    void appendEntriesFromNewTermStepsDownAndPersistsTerm() {
        sent.clear();
        deliver.accept(RaftMessage.newBuilder().setFrom(2).setTo(0).setTerm(7)
                .setAppendEntries(AppendEntries.newBuilder().setPrevLogIndex(3).setPrevLogTerm(2)).build());
        sched.runUntil(sched.now() + 1);
        assertEquals(7, storage.meta().term());
        assertEquals(2, node.status().leaderId());
        assertTrue(sent.get(0).getAppendEntriesReply().getSuccess());
        assertEquals(3, sent.get(0).getAppendEntriesReply().getMatchIndex());
    }

    @Test
    void conflictingSuffixIsTruncatedAndFastBackupReportsTerm() {
        // leader at term 5 says prev (3, t3): our entry 3 has term 2 -> conflict term 2 starting at index 3
        sent.clear();
        deliver.accept(RaftMessage.newBuilder().setFrom(1).setTo(0).setTerm(5)
                .setAppendEntries(AppendEntries.newBuilder().setPrevLogIndex(3).setPrevLogTerm(3)).build());
        sched.runUntil(sched.now() + 1);
        var r = sent.get(0).getAppendEntriesReply();
        assertFalse(r.getSuccess());
        assertEquals(2, r.getConflictTerm());
        assertEquals(3, r.getConflictIndex());
        // leader then sends from index 3 with prev (2, t1): our entry 3 is replaced
        sent.clear();
        deliver.accept(RaftMessage.newBuilder().setFrom(1).setTo(0).setTerm(5)
                .setAppendEntries(AppendEntries.newBuilder().setPrevLogIndex(2).setPrevLogTerm(1)
                        .addEntries(e(3, 4)).addEntries(e(4, 5))).build());
        sched.runUntil(sched.now() + 1);
        assertTrue(sent.get(0).getAppendEntriesReply().getSuccess());
        assertEquals(4, storage.log().lastIndex());
        assertEquals(4, storage.log().term(3));
        // a delayed, shorter AppendEntries must not truncate the newer entry 4
        sent.clear();
        deliver.accept(RaftMessage.newBuilder().setFrom(1).setTo(0).setTerm(5)
                .setAppendEntries(AppendEntries.newBuilder().setPrevLogIndex(2).setPrevLogTerm(1)
                        .addEntries(e(3, 4))).build());
        sched.runUntil(sched.now() + 1);
        assertEquals(4, storage.log().lastIndex());
        assertEquals(3, sent.get(0).getAppendEntriesReply().getMatchIndex(), "matchIndex = prev + entries, not lastIndex");
    }

    @Test
    void followerBehindReportsItsLength() {
        sent.clear();
        deliver.accept(RaftMessage.newBuilder().setFrom(1).setTo(0).setTerm(5)
                .setAppendEntries(AppendEntries.newBuilder().setPrevLogIndex(9).setPrevLogTerm(5)).build());
        sched.runUntil(sched.now() + 1);
        var r = sent.get(0).getAppendEntriesReply();
        assertFalse(r.getSuccess());
        assertEquals(-1, r.getConflictTerm());
        assertEquals(4, r.getConflictIndex());
    }
}
