package raftkv.raft;

/**
 * Deliberate bugs, switched on only by tests, to prove that the fault-injection
 * harness and the linearizability checker catch real mistakes.
 */
public final class Bugs {
    /** Commit entries from earlier terms by counting replicas (breaks the Figure 8 rule). */
    public boolean commitOldTermByCount;
    /** Leader answers reads from its own memory without confirming leadership. */
    public boolean staleLocalReads;
    /** Grant votes without the "candidate log at least as up to date" check. */
    public boolean voteWithoutLogCheck;
    /** State machine skips session dedupe, so retried writes can apply twice. */
    public boolean noDedupe;
    /** fsync is skipped: entries are acknowledged before they are durable. */
    public boolean skipFsync;

    public static Bugs none() {
        return new Bugs();
    }

    public boolean any() {
        return commitOldTermByCount || staleLocalReads || voteWithoutLogCheck || noDedupe || skipFsync;
    }

    @Override
    public String toString() {
        StringBuilder b = new StringBuilder();
        if (commitOldTermByCount) b.append("commitOldTermByCount ");
        if (staleLocalReads) b.append("staleLocalReads ");
        if (voteWithoutLogCheck) b.append("voteWithoutLogCheck ");
        if (noDedupe) b.append("noDedupe ");
        if (skipFsync) b.append("skipFsync ");
        return b.isEmpty() ? "none" : b.toString().trim();
    }
}
