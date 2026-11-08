package raftkv.raft;

import java.util.List;

/** Tunables for one Raft node. Public fields with sensible defaults; set before start. */
public final class RaftConfig {
    /** This node's id. */
    public int id;
    /** Ids of all voting members, including this node. */
    public List<Integer> members = List.of();

    public long electionTimeoutMinMs = 150;
    public long electionTimeoutMaxMs = 300;
    public long heartbeatIntervalMs = 50;
    /** Granularity of the node's timer. */
    public long tickMs = 10;

    /** Max entries per AppendEntries (1 disables batching). */
    public int maxEntriesPerAppend = 64;
    public long maxBytesPerAppend = 1 << 20;
    /** Group commit: one fsync covers every proposal queued since the last one. */
    public boolean groupCommit = true;
    /** Max proposals per fsync batch when group commit is on. */
    public int maxBatch = 64;

    /** Take a snapshot once the log holds this many bytes (0 disables snapshots). */
    public long snapshotThresholdBytes = 4 << 20;

    /** Pre-vote phase before real elections (thesis §9.6). */
    public boolean preVote = true;
    /** Leader steps down without hearing from a majority for an election timeout. */
    public boolean checkQuorum = true;

    /** Seed for this node's election-timeout randomness. */
    public long seed = System.nanoTime();

    public Bugs bugs = Bugs.none();

    public int majority() {
        return members.size() / 2 + 1;
    }

    public RaftConfig copy() {
        RaftConfig c = new RaftConfig();
        c.id = id;
        c.members = members;
        c.electionTimeoutMinMs = electionTimeoutMinMs;
        c.electionTimeoutMaxMs = electionTimeoutMaxMs;
        c.heartbeatIntervalMs = heartbeatIntervalMs;
        c.tickMs = tickMs;
        c.maxEntriesPerAppend = maxEntriesPerAppend;
        c.maxBytesPerAppend = maxBytesPerAppend;
        c.groupCommit = groupCommit;
        c.maxBatch = maxBatch;
        c.snapshotThresholdBytes = snapshotThresholdBytes;
        c.preVote = preVote;
        c.checkQuorum = checkQuorum;
        c.seed = seed;
        c.bugs = bugs;
        return c;
    }
}
