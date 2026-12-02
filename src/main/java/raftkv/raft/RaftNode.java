package raftkv.raft;

import com.google.protobuf.ByteString;
import raftkv.proto.AppendEntries;
import raftkv.proto.AppendEntriesReply;
import raftkv.proto.InstallSnapshot;
import raftkv.proto.InstallSnapshotReply;
import raftkv.proto.LogEntry;
import raftkv.proto.RaftMessage;
import raftkv.proto.RequestVote;
import raftkv.proto.RequestVoteReply;
import raftkv.proto.TimeoutNow;
import raftkv.storage.LogStore;
import raftkv.storage.MetaStore;
import raftkv.storage.RaftStorage;
import raftkv.storage.Snapshot;
import raftkv.storage.SnapshotStore;
import raftkv.transport.Transport;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.LongConsumer;

/**
 * The Raft consensus core (Figure 2 of the Raft paper, plus pre-vote,
 * check-quorum, ReadIndex and leadership transfer from Ongaro's thesis).
 *
 * <p>Threading: every field is owned by one {@link EventLoop}. Public methods
 * may be called from any thread; they post to the loop. Incoming messages and
 * timer ticks are loop tasks too, so there are no locks in this class, and
 * none are held across disk writes or sends.
 *
 * <p>Committed entries are handed to an {@link Applier}, which applies them on
 * its own thread.
 */
public final class RaftNode {

    public enum Role { FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER }

    /** Result of {@link #propose}: either accepted at (index, term) or rejected with a leader hint. */
    public record Proposal(boolean accepted, long index, long term, int leaderHint) {
        static Proposal rejected(int hint) {
            return new Proposal(false, -1, -1, hint);
        }
    }

    public interface ProposalCallback {
        void done(Proposal p);
    }

    /** Observes role changes (on the Raft loop). Used by the KV layer and the test harness. */
    public interface Listener {
        default void onRoleChange(int nodeId, Role role, long term, int leaderId) {}
    }

    /** Point-in-time view safe to read from any thread. */
    public record Status(int id, Role role, long term, int leaderId, long commitIndex, long lastIndex,
                         long snapshotIndex, long lastApplied) {}

    private static final int NONE = -1;

    private final RaftConfig cfg;
    private final int id;
    private final EventLoop loop;
    private final Transport transport;
    private final MetaStore meta;
    private final LogStore log;
    private final SnapshotStore snapshots;
    private final Applier applier;
    private final Random rnd;
    private final List<Integer> peers = new ArrayList<>();
    private final List<Listener> listeners = new ArrayList<>();

    // ---- persistent (mirrored in MetaStore / LogStore) ----
    private long currentTerm;
    private int votedFor = NONE;

    // ---- volatile ----
    private Role role = Role.FOLLOWER;
    private int leaderId = NONE;
    private long commitIndex;
    private long lastSentToApplier;
    private long lastApplied;
    private long electionDeadline;
    private long lastLeaderContact = Long.MIN_VALUE / 2;
    private final Set<Integer> votes = new HashSet<>();
    private boolean stopped;
    private boolean started;
    private boolean snapshotInProgress;

    // ---- leader ----
    private final Map<Integer, Long> nextIndex = new HashMap<>();
    private final Map<Integer, Long> matchIndex = new HashMap<>();
    private final Map<Integer, Long> lastAck = new HashMap<>();
    private final Map<Integer, Long> snapshotSentAt = new HashMap<>();
    private long nextHeartbeat;
    private long syncedIndex;
    private boolean dirty;
    private long noopIndex;
    private final ArrayDeque<PendingProposal> proposalQueue = new ArrayDeque<>();
    private boolean flushScheduled;
    private int transferTarget = NONE;
    private long transferDeadline;

    // ---- ReadIndex ----
    private long readRound;
    private final Map<Integer, Long> ackedRound = new HashMap<>();
    private final List<PendingRead> pendingReads = new ArrayList<>();
    private final List<LongConsumer> readsAwaitingNoop = new ArrayList<>();

    private record PendingProposal(ByteString data, ProposalCallback cb) {}

    private record PendingRead(long round, long index, LongConsumer cb) {}

    private volatile Status status;

    public RaftNode(RaftConfig cfg, EventLoop loop, Transport transport, RaftStorage storage, Applier applier) {
        this.cfg = cfg;
        this.id = cfg.id;
        this.loop = loop;
        this.transport = transport;
        this.meta = storage.meta();
        this.log = storage.log();
        this.snapshots = storage.snapshots();
        this.applier = applier;
        this.rnd = new Random(cfg.seed);
        for (int m : cfg.members) {
            if (m != id) {
                peers.add(m);
            }
        }
        publishStatus();
    }

    public void addListener(Listener l) {
        listeners.add(l);
    }

    // =====================================================================
    // Lifecycle
    // =====================================================================

    /** Recover from storage and begin participating. */
    public void start() {
        loop.execute(this::recover);
    }

    private void recover() {
        currentTerm = meta.term();
        votedFor = meta.votedFor();
        Snapshot snap = snapshots.load();
        if (snap.index() > log.snapshotIndex()) {
            // crashed between saving a snapshot and compacting the log
            log.compact(snap.index(), snap.term());
        }
        if (snap.index() > 0) {
            applier.install(snap);
        }
        commitIndex = log.snapshotIndex();
        lastSentToApplier = log.snapshotIndex();
        lastApplied = log.snapshotIndex();
        syncedIndex = log.lastIndex();
        applier.attach(this);
        transport.start(m -> loop.execute(() -> onMessage(m)));
        started = true;
        resetElectionTimer();
        publishStatus();
        loop.schedule(cfg.tickMs, this::tick);
    }

    /** Stop timers and ignore further events (the process is going away). */
    public void stop() {
        loop.execute(() -> {
            stopped = true;
            failPendingReads();
        });
    }

    public Status status() {
        return status;
    }

    public int id() {
        return id;
    }

    public RaftConfig config() {
        return cfg;
    }

    // =====================================================================
    // Client entry points (any thread)
    // =====================================================================

    /** Append {@code data} to the log if this node is the leader. */
    public void propose(ByteString data, ProposalCallback cb) {
        loop.execute(() -> {
            if (stopped || !started || role != Role.LEADER || transferTarget != NONE) {
                cb.done(Proposal.rejected(leaderId));
                return;
            }
            if (!cfg.groupCommit) {
                appendAsLeader(data, cb);
                flush();
                return;
            }
            proposalQueue.add(new PendingProposal(data, cb));
            if (proposalQueue.size() >= cfg.maxBatch) {
                flush();
            } else if (!flushScheduled) {
                flushScheduled = true;
                loop.execute(this::flush);
            }
        });
    }

    /**
     * ReadIndex (thesis §6.4): calls {@code cb} with an index such that applying
     * the log up to it and then reading gives a linearizable result, or with -1
     * if this node is not (or stops being) the leader.
     */
    public void readIndex(LongConsumer cb) {
        loop.execute(() -> {
            if (stopped || role != Role.LEADER) {
                cb.accept(-1);
                return;
            }
            if (commitIndex < noopIndex) {
                // must commit an entry of our own term first, so commitIndex is current
                readsAwaitingNoop.add(cb);
                return;
            }
            startRead(cb);
        });
    }

    /** Hand leadership to {@code target} (thesis §3.10). */
    public void transferLeadership(int target) {
        loop.execute(() -> {
            if (role != Role.LEADER || target == id || !peers.contains(target)) {
                return;
            }
            transferTarget = target;
            transferDeadline = loop.nowMillis() + cfg.electionTimeoutMaxMs;
            maybeSendTimeoutNow();
            sendAppend(target);
        });
    }

    // =====================================================================
    // Timers
    // =====================================================================

    private void tick() {
        if (stopped) {
            return;
        }
        long now = loop.nowMillis();
        if (role == Role.LEADER) {
            if (now >= nextHeartbeat) {
                broadcastAppend();
            }
            if (cfg.checkQuorum && !hasRecentQuorum(now)) {
                becomeFollower(currentTerm, NONE); // a minority leader steps down
                resetElectionTimer();
            }
            if (transferTarget != NONE && now > transferDeadline) {
                transferTarget = NONE;
            }
        } else if (now >= electionDeadline) {
            onElectionTimeout();
        }
        loop.schedule(cfg.tickMs, this::tick);
    }

    private void resetElectionTimer() {
        long span = cfg.electionTimeoutMaxMs - cfg.electionTimeoutMinMs;
        electionDeadline = loop.nowMillis() + cfg.electionTimeoutMinMs + (span > 0 ? rnd.nextLong(span + 1) : 0);
    }

    private boolean hasRecentQuorum(long now) {
        int alive = 1;
        for (int p : peers) {
            if (now - lastAck.getOrDefault(p, Long.MIN_VALUE / 2) <= cfg.electionTimeoutMaxMs) {
                alive++;
            }
        }
        return alive >= cfg.majority();
    }

    // =====================================================================
    // Elections
    // =====================================================================

    private void onElectionTimeout() {
        if (cfg.preVote) {
            startPreVote();
        } else {
            startElection(false);
        }
    }

    private void startPreVote() {
        role = Role.PRE_CANDIDATE;
        leaderId = NONE;
        votes.clear();
        votes.add(id);
        resetElectionTimer();
        notifyRole();
        if (votes.size() >= cfg.majority()) {
            startElection(false);
            return;
        }
        for (int p : peers) {
            transport.send(msg(p, currentTerm + 1).setRequestVote(RequestVote.newBuilder()
                    .setLastLogIndex(log.lastIndex()).setLastLogTerm(log.lastTerm()).setPreVote(true)).build());
        }
    }

    private void startElection(boolean transfer) {
        role = Role.CANDIDATE;
        leaderId = NONE;
        currentTerm++;
        votedFor = id;
        persistMeta();
        votes.clear();
        votes.add(id);
        resetElectionTimer();
        notifyRole();
        if (votes.size() >= cfg.majority()) {
            becomeLeader();
            return;
        }
        for (int p : peers) {
            transport.send(msg(p, currentTerm).setRequestVote(RequestVote.newBuilder()
                    .setLastLogIndex(log.lastIndex()).setLastLogTerm(log.lastTerm())
                    .setLeadershipTransfer(transfer)).build());
        }
    }

    private void becomeFollower(long term, int leader) {
        boolean changed = role != Role.FOLLOWER || term != currentTerm || leader != leaderId;
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = NONE;
            persistMeta();
        }
        Role old = role;
        role = Role.FOLLOWER;
        leaderId = leader;
        if (old == Role.LEADER) {
            transferTarget = NONE;
            failPendingProposals();
            failPendingReads();
        }
        if (changed) {
            notifyRole();
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        transferTarget = NONE;
        long now = loop.nowMillis();
        for (int p : peers) {
            nextIndex.put(p, log.lastIndex() + 1);
            matchIndex.put(p, 0L);
            lastAck.put(p, now); // grace period for check-quorum
            ackedRound.put(p, 0L);
            snapshotSentAt.remove(p);
        }
        // A no-op from our term lets us commit (and learn the commit point of) earlier entries.
        appendAsLeader(ByteString.EMPTY, null); // empty data = no-op
        noopIndex = log.lastIndex();
        notifyRole();
        flush();
    }

    private boolean candidateUpToDate(long lastLogTerm, long lastLogIndex) {
        if (cfg.bugs.voteWithoutLogCheck) {
            return true;
        }
        long myTerm = log.lastTerm();
        return lastLogTerm > myTerm || (lastLogTerm == myTerm && lastLogIndex >= log.lastIndex());
    }

    private void handleRequestVote(RaftMessage m) {
        RequestVote rv = m.getRequestVote();
        if (rv.getPreVote()) {
            // Grant without changing any state. Refuse if we still hear from a live leader.
            boolean heardFromLeader = loop.nowMillis() - lastLeaderContact < cfg.electionTimeoutMinMs;
            boolean grant = m.getTerm() > currentTerm && candidateUpToDate(rv.getLastLogTerm(), rv.getLastLogIndex())
                    && !(heardFromLeader && role == Role.FOLLOWER) && role != Role.LEADER;
            transport.send(msg(m.getFrom(), grant ? m.getTerm() : currentTerm)
                    .setRequestVoteReply(RequestVoteReply.newBuilder().setVoteGranted(grant).setPreVote(true)).build());
            return;
        }
        boolean grant = false;
        if (m.getTerm() == currentTerm && (votedFor == NONE || votedFor == m.getFrom())
                && candidateUpToDate(rv.getLastLogTerm(), rv.getLastLogIndex())) {
            grant = true;
            if (votedFor != m.getFrom()) {
                votedFor = m.getFrom();
                persistMeta(); // durable before the reply leaves
            }
            resetElectionTimer();
        }
        transport.send(msg(m.getFrom(), currentTerm)
                .setRequestVoteReply(RequestVoteReply.newBuilder().setVoteGranted(grant)).build());
    }

    private void handleRequestVoteReply(RaftMessage m) {
        RequestVoteReply r = m.getRequestVoteReply();
        if (r.getPreVote()) {
            if (role == Role.PRE_CANDIDATE && r.getVoteGranted() && m.getTerm() == currentTerm + 1) {
                votes.add(m.getFrom());
                if (votes.size() >= cfg.majority()) {
                    startElection(false);
                }
            }
            return;
        }
        if (role == Role.CANDIDATE && m.getTerm() == currentTerm && r.getVoteGranted()) {
            votes.add(m.getFrom());
            if (votes.size() >= cfg.majority()) {
                becomeLeader();
            }
        }
    }

    // =====================================================================
    // Message dispatch
    // =====================================================================

    private void onMessage(RaftMessage m) {
        if (stopped || !started) {
            return;
        }
        if (m.getTerm() > currentTerm) {
            boolean preVoteTraffic = m.hasRequestVote() && m.getRequestVote().getPreVote()
                    || m.hasRequestVoteReply() && m.getRequestVoteReply().getPreVote() && m.getRequestVoteReply().getVoteGranted();
            if (!preVoteTraffic) {
                if (m.hasRequestVote() && cfg.checkQuorum && !m.getRequestVote().getLeadershipTransfer()
                        && (role == Role.LEADER
                        || loop.nowMillis() - lastLeaderContact < cfg.electionTimeoutMinMs)) {
                    // Leader stickiness (thesis §4.2.3): a node that still hears from a leader ignores
                    // disruptive candidates instead of bumping its term.
                    return;
                }
                boolean fromLeader = m.hasAppendEntries() || m.hasInstallSnapshot() || m.hasTimeoutNow();
                becomeFollower(m.getTerm(), fromLeader ? m.getFrom() : NONE);
            }
        } else if (m.getTerm() < currentTerm) {
            // Stale sender. Answer requests so it learns the new term; drop stale replies.
            if (m.hasAppendEntries()) {
                transport.send(msg(m.getFrom(), currentTerm).setAppendEntriesReply(AppendEntriesReply.newBuilder()
                        .setSuccess(false).setConflictTerm(-1).setConflictIndex(0)).build());
            } else if (m.hasRequestVote()) {
                transport.send(msg(m.getFrom(), currentTerm).setRequestVoteReply(RequestVoteReply.newBuilder()
                        .setVoteGranted(false).setPreVote(m.getRequestVote().getPreVote())).build());
            } else if (m.hasInstallSnapshot()) {
                transport.send(msg(m.getFrom(), currentTerm)
                        .setInstallSnapshotReply(InstallSnapshotReply.getDefaultInstance()).build());
            }
            return;
        }
        switch (m.getBodyCase()) {
            case REQUEST_VOTE -> handleRequestVote(m);
            case REQUEST_VOTE_REPLY -> handleRequestVoteReply(m);
            case APPEND_ENTRIES -> handleAppendEntries(m);
            case APPEND_ENTRIES_REPLY -> handleAppendEntriesReply(m);
            case INSTALL_SNAPSHOT -> handleInstallSnapshot(m);
            case INSTALL_SNAPSHOT_REPLY -> handleInstallSnapshotReply(m);
            case TIMEOUT_NOW -> handleTimeoutNow(m);
            default -> { }
        }
        publishStatus();
    }

    // =====================================================================
    // Log replication: leader side
    // =====================================================================

    private void appendAsLeader(ByteString data, ProposalCallback cb) {
        LogEntry e = LogEntry.newBuilder().setTerm(currentTerm).setIndex(log.lastIndex() + 1).setData(data).build();
        log.append(List.of(e));
        dirty = true;
        if (cb != null) {
            cb.done(new Proposal(true, e.getIndex(), e.getTerm(), id));
        }
    }

    /** Group commit: append every queued proposal, fsync once, then replicate. */
    private void flush() {
        flushScheduled = false;
        if (role != Role.LEADER) {
            failPendingProposals();
            return;
        }
        while (!proposalQueue.isEmpty()) {
            PendingProposal p = proposalQueue.poll();
            appendAsLeader(p.data, p.cb);
        }
        // Replicate before our own fsync so the followers' disk writes overlap ours (thesis §10.2.1).
        // We count ourselves toward a majority only up to syncedIndex, i.e. after the fsync.
        broadcastAppend();
        if (dirty) {
            syncLog();
            advanceCommit();
        }
    }

    private void broadcastAppend() {
        nextHeartbeat = loop.nowMillis() + cfg.heartbeatIntervalMs;
        for (int p : peers) {
            sendAppend(p);
        }
    }

    private void sendAppend(int peer) {
        long next = nextIndex.get(peer);
        if (next <= log.snapshotIndex()) {
            sendSnapshot(peer);
            return;
        }
        long prev = next - 1;
        long last = log.lastIndex();
        List<LogEntry> entries = next <= last
                ? log.entries(next, last, cfg.maxEntriesPerAppend, cfg.maxBytesPerAppend)
                : List.of();
        transport.send(msg(peer, currentTerm).setAppendEntries(AppendEntries.newBuilder()
                .setPrevLogIndex(prev).setPrevLogTerm(log.term(prev))
                .addAllEntries(entries)
                .setLeaderCommit(commitIndex)
                .setReadRound(readRound)).build());
        if (!entries.isEmpty()) {
            // optimistic pipelining; a rejection moves nextIndex back
            nextIndex.put(peer, entries.get(entries.size() - 1).getIndex() + 1);
        }
    }

    private void sendSnapshot(int peer) {
        long now = loop.nowMillis();
        Long sentAt = snapshotSentAt.get(peer);
        if (sentAt != null && now - sentAt < cfg.electionTimeoutMaxMs) {
            return; // one in flight; don't resend a large image every heartbeat
        }
        Snapshot s = snapshots.load();
        if (s.index() < log.snapshotIndex()) {
            return; // the snapshot store is catching up; try again later
        }
        snapshotSentAt.put(peer, now);
        transport.send(msg(peer, currentTerm).setInstallSnapshot(InstallSnapshot.newBuilder()
                .setLastIncludedIndex(s.index()).setLastIncludedTerm(s.term()).setData(s.data())).build());
    }

    private void handleAppendEntriesReply(RaftMessage m) {
        if (role != Role.LEADER) {
            return;
        }
        int p = m.getFrom();
        AppendEntriesReply r = m.getAppendEntriesReply();
        lastAck.put(p, loop.nowMillis());
        if (r.getReadRound() > ackedRound.getOrDefault(p, 0L)) {
            ackedRound.put(p, r.getReadRound());
            checkPendingReads();
        }
        if (r.getSuccess()) {
            if (r.getMatchIndex() > matchIndex.get(p)) {
                matchIndex.put(p, r.getMatchIndex());
                advanceCommit();
            }
            if (nextIndex.get(p) <= matchIndex.get(p)) {
                nextIndex.put(p, matchIndex.get(p) + 1);
            }
            if (transferTarget == p) {
                maybeSendTimeoutNow();
            }
            if (nextIndex.get(p) <= log.lastIndex()) {
                sendAppend(p); // more to send
            }
            return;
        }
        // Fast backup: skip a whole conflicting term per round trip.
        long next;
        if (r.getConflictTerm() < 0) {
            next = r.getConflictIndex();
        } else {
            long lastOfTerm = lastIndexOfTerm(r.getConflictTerm());
            next = lastOfTerm > 0 ? lastOfTerm + 1 : r.getConflictIndex();
        }
        next = Math.max(next, matchIndex.get(p) + 1);
        next = Math.max(1, Math.min(next, log.lastIndex() + 1));
        nextIndex.put(p, next);
        sendAppend(p);
    }

    /** Last index in our log holding {@code term}, or 0. */
    private long lastIndexOfTerm(long term) {
        for (long i = log.lastIndex(); i > log.snapshotIndex(); i--) {
            long t = log.term(i);
            if (t == term) {
                return i;
            }
            if (t < term) {
                break;
            }
        }
        return 0;
    }

    /**
     * Commit rule (Figure 2 / Figure 8): advance commitIndex to N only if a
     * majority stores N and entry N is from the current term. Earlier entries
     * then commit indirectly.
     */
    private void advanceCommit() {
        if (role != Role.LEADER) {
            return;
        }
        long top = Math.min(log.lastIndex(), syncedIndex);
        for (long n = top; n > commitIndex; n--) {
            if (!cfg.bugs.commitOldTermByCount && log.term(n) != currentTerm) {
                break; // entries below are older terms too
            }
            int count = 1;
            for (int p : peers) {
                if (matchIndex.get(p) >= n) {
                    count++;
                }
            }
            if (count >= cfg.majority()) {
                setCommitIndex(n);
                break;
            }
        }
    }

    private void setCommitIndex(long n) {
        if (n <= commitIndex) {
            return;
        }
        commitIndex = n;
        if (role == Role.LEADER && commitIndex >= noopIndex && !readsAwaitingNoop.isEmpty()) {
            List<LongConsumer> waiting = new ArrayList<>(readsAwaitingNoop);
            readsAwaitingNoop.clear();
            waiting.forEach(this::startRead);
        }
        sendCommittedToApplier();
        publishStatus();
    }

    private void sendCommittedToApplier() {
        while (lastSentToApplier < commitIndex) {
            long from = Math.max(lastSentToApplier + 1, log.firstIndex());
            List<LogEntry> batch = log.entries(from, commitIndex, 1024, 64L << 20);
            if (batch.isEmpty()) {
                break;
            }
            applier.apply(batch);
            lastSentToApplier = batch.get(batch.size() - 1).getIndex();
        }
    }

    // =====================================================================
    // Log replication: follower side
    // =====================================================================

    private void handleAppendEntries(RaftMessage m) {
        AppendEntries ae = m.getAppendEntries();
        if (role != Role.FOLLOWER || leaderId != m.getFrom()) {
            becomeFollower(currentTerm, m.getFrom());
        }
        lastLeaderContact = loop.nowMillis();
        resetElectionTimer();

        long prev = ae.getPrevLogIndex();
        List<LogEntry> entries = ae.getEntriesList();
        AppendEntriesReply.Builder reply = AppendEntriesReply.newBuilder().setReadRound(ae.getReadRound());

        // Entries at or below our snapshot are committed and already match: skip them.
        if (prev < log.snapshotIndex()) {
            int skip = (int) Math.min(entries.size(), log.snapshotIndex() - prev);
            entries = entries.subList(skip, entries.size());
            prev = log.snapshotIndex();
            if (entries.isEmpty()) {
                transport.send(msg(m.getFrom(), currentTerm).setAppendEntriesReply(
                        reply.setSuccess(true).setMatchIndex(log.snapshotIndex())).build());
                return;
            }
        } else if (prev > log.lastIndex()) {
            transport.send(msg(m.getFrom(), currentTerm).setAppendEntriesReply(
                    reply.setSuccess(false).setConflictTerm(-1).setConflictIndex(log.lastIndex() + 1)).build());
            return;
        } else if (log.term(prev) != ae.getPrevLogTerm()) {
            long ct = log.term(prev);
            long first = prev;
            while (first - 1 > log.snapshotIndex() && log.term(first - 1) == ct) {
                first--;
            }
            transport.send(msg(m.getFrom(), currentTerm).setAppendEntriesReply(
                    reply.setSuccess(false).setConflictTerm(ct).setConflictIndex(first)).build());
            return;
        }

        // Append any new entries, truncating only on a real conflict (never on a stale, shorter message).
        boolean changed = false;
        for (int i = 0; i < entries.size(); i++) {
            LogEntry e = entries.get(i);
            if (e.getIndex() <= log.lastIndex()) {
                if (log.term(e.getIndex()) == e.getTerm()) {
                    continue;
                }
                if (e.getIndex() <= commitIndex) {
                    throw new IllegalStateException("node " + id + ": leader " + m.getFrom()
                            + " conflicts with committed entry " + e.getIndex());
                }
                log.truncateFrom(e.getIndex());
            }
            log.append(entries.subList(i, entries.size()));
            changed = true;
            break;
        }
        if (changed) {
            syncLog(); // durable before we acknowledge
        }
        long lastNew = prev + entries.size();
        if (ae.getLeaderCommit() > commitIndex) {
            setCommitIndex(Math.min(ae.getLeaderCommit(), lastNew));
        }
        transport.send(msg(m.getFrom(), currentTerm).setAppendEntriesReply(
                reply.setSuccess(true).setMatchIndex(lastNew)).build());
    }

    private void handleInstallSnapshot(RaftMessage m) {
        InstallSnapshot is = m.getInstallSnapshot();
        if (role != Role.FOLLOWER || leaderId != m.getFrom()) {
            becomeFollower(currentTerm, m.getFrom());
        }
        lastLeaderContact = loop.nowMillis();
        resetElectionTimer();
        long idx = is.getLastIncludedIndex();
        if (idx > commitIndex) {
            Snapshot s = new Snapshot(idx, is.getLastIncludedTerm(), is.getData());
            snapshots.save(s);                       // durable first
            log.compact(idx, is.getLastIncludedTerm()); // keeps a matching suffix, else drops everything
            syncedIndex = log.lastIndex();
            commitIndex = idx;
            lastSentToApplier = idx;
            applier.install(s);
            publishStatus();
        }
        transport.send(msg(m.getFrom(), currentTerm).setInstallSnapshotReply(
                InstallSnapshotReply.newBuilder().setLastIncludedIndex(idx)).build());
    }

    private void handleInstallSnapshotReply(RaftMessage m) {
        if (role != Role.LEADER) {
            return;
        }
        int p = m.getFrom();
        lastAck.put(p, loop.nowMillis());
        snapshotSentAt.remove(p);
        long idx = m.getInstallSnapshotReply().getLastIncludedIndex();
        if (idx > matchIndex.get(p)) {
            matchIndex.put(p, idx);
            advanceCommit();
        }
        nextIndex.put(p, Math.max(nextIndex.get(p), matchIndex.get(p) + 1));
        sendAppend(p);
    }

    // =====================================================================
    // Leadership transfer
    // =====================================================================

    private void maybeSendTimeoutNow() {
        if (transferTarget != NONE && matchIndex.get(transferTarget) >= log.lastIndex()) {
            transport.send(msg(transferTarget, currentTerm).setTimeoutNow(TimeoutNow.getDefaultInstance()).build());
        }
    }

    private void handleTimeoutNow(RaftMessage m) {
        if (role != Role.LEADER) {
            startElection(true);
        }
    }

    // =====================================================================
    // ReadIndex
    // =====================================================================

    private void startRead(LongConsumer cb) {
        if (role != Role.LEADER) {
            cb.accept(-1);
            return;
        }
        long index = commitIndex;
        if (peers.isEmpty()) {
            cb.accept(index);
            return;
        }
        readRound++;
        pendingReads.add(new PendingRead(readRound, index, cb));
        broadcastAppend(); // the heartbeat round confirms we are still leader
    }

    private void checkPendingReads() {
        Iterator<PendingRead> it = pendingReads.iterator();
        while (it.hasNext()) {
            PendingRead r = it.next();
            int acks = 1;
            for (int p : peers) {
                if (ackedRound.getOrDefault(p, 0L) >= r.round) {
                    acks++;
                }
            }
            if (acks >= cfg.majority()) {
                it.remove();
                r.cb.accept(r.index);
            }
        }
    }

    private void failPendingReads() {
        List<PendingRead> rs = new ArrayList<>(pendingReads);
        pendingReads.clear();
        rs.forEach(r -> r.cb.accept(-1));
        List<LongConsumer> ws = new ArrayList<>(readsAwaitingNoop);
        readsAwaitingNoop.clear();
        ws.forEach(w -> w.accept(-1));
    }

    private void failPendingProposals() {
        while (!proposalQueue.isEmpty()) {
            proposalQueue.poll().cb.done(Proposal.rejected(leaderId));
        }
    }

    // =====================================================================
    // Applier callbacks (posted from the applier thread)
    // =====================================================================

    void onApplied(long index) {
        loop.execute(() -> {
            lastApplied = Math.max(lastApplied, index);
            if (!stopped && !snapshotInProgress && cfg.snapshotThresholdBytes > 0
                    && log.sizeBytes() >= cfg.snapshotThresholdBytes && lastApplied > log.snapshotIndex()) {
                snapshotInProgress = true;
                applier.snapshot();
            }
            publishStatus();
        });
    }

    void onSnapshotSaved(long index, long term) {
        loop.execute(() -> {
            snapshotInProgress = false;
            if (index > log.snapshotIndex() && index <= log.lastIndex() && log.term(index) == term) {
                log.compact(index, term);
            }
            publishStatus();
        });
    }

    // =====================================================================
    // Helpers
    // =====================================================================

    private void syncLog() {
        if (!cfg.bugs.skipFsync) {
            log.sync();
        }
        syncedIndex = log.lastIndex();
        dirty = false;
    }

    private void persistMeta() {
        meta.save(currentTerm, votedFor);
    }

    private RaftMessage.Builder msg(int to, long term) {
        return RaftMessage.newBuilder().setFrom(id).setTo(to).setTerm(term);
    }

    private void notifyRole() {
        publishStatus();
        for (Listener l : listeners) {
            l.onRoleChange(id, role, currentTerm, leaderId);
        }
    }

    private void publishStatus() {
        status = new Status(id, role, currentTerm, leaderId, commitIndex,
                log == null ? 0 : log.lastIndex(), log == null ? 0 : log.snapshotIndex(), lastApplied);
    }

    // ---- test/inspection access (call on the loop or after it stopped) ----

    public LogStore logStore() {
        return log;
    }

    public long commitIndexUnsafe() {
        return commitIndex;
    }
}
