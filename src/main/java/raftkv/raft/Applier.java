package raftkv.raft;

import raftkv.proto.LogEntry;
import raftkv.storage.Snapshot;
import raftkv.storage.SnapshotStore;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Applies committed entries to the {@link StateMachine} in log order on its own
 * event loop (a dedicated thread in a real node), so slow application never
 * stalls heartbeats. Also takes and installs snapshots, and runs reads once
 * the state machine has caught up to a given index.
 */
public final class Applier {

    /** Told about each applied entry (on the applier loop). */
    public interface Listener {
        void onApplied(LogEntry entry, Object result);

        default void onSnapshotInstalled(long index) {}
    }

    private final EventLoop loop;
    private final StateMachine sm;
    private final SnapshotStore snapshots;
    private final List<Listener> listeners = new ArrayList<>();
    private volatile RaftNode core;

    private long lastApplied;
    private long lastAppliedTerm;
    private final List<Waiter> waiters = new ArrayList<>();

    private record Waiter(long index, Runnable task) {}

    public Applier(EventLoop loop, StateMachine sm, SnapshotStore snapshots) {
        this.loop = loop;
        this.sm = sm;
        this.snapshots = snapshots;
    }

    public void addListener(Listener l) {
        listeners.add(l);
    }

    void attach(RaftNode node) {
        this.core = node;
    }

    public EventLoop loop() {
        return loop;
    }

    public StateMachine stateMachine() {
        return sm;
    }

    /** Apply a batch of committed entries (in order). */
    void apply(List<LogEntry> entries) {
        loop.execute(() -> {
            for (LogEntry e : entries) {
                if (e.getIndex() <= lastApplied) {
                    continue; // already covered by a snapshot
                }
                if (e.getIndex() != lastApplied + 1) {
                    throw new IllegalStateException("apply gap: " + e.getIndex() + " after " + lastApplied);
                }
                Object result = sm.apply(e.getIndex(), e.getData());
                lastApplied = e.getIndex();
                lastAppliedTerm = e.getTerm();
                for (Listener l : listeners) {
                    l.onApplied(e, result);
                }
            }
            runWaiters();
            RaftNode c = core;
            if (c != null) {
                c.onApplied(lastApplied);
            }
        });
    }

    /** Replace the state machine with a snapshot (startup, or InstallSnapshot from the leader). */
    void install(Snapshot s) {
        loop.execute(() -> {
            if (s.index() <= lastApplied) {
                return;
            }
            sm.restoreSnapshot(s.data());
            lastApplied = s.index();
            lastAppliedTerm = s.term();
            for (Listener l : listeners) {
                l.onSnapshotInstalled(s.index());
            }
            runWaiters();
        });
    }

    /** Serialize the state machine, save it durably, then let the core trim its log. */
    void snapshot() {
        loop.execute(() -> {
            if (lastApplied <= snapshots.load().index()) {
                core.onSnapshotSaved(snapshots.load().index(), snapshots.load().term());
                return;
            }
            Snapshot s = new Snapshot(lastApplied, lastAppliedTerm, sm.takeSnapshot());
            snapshots.save(s);
            core.onSnapshotSaved(s.index(), s.term());
        });
    }

    /** Run {@code task} on the applier loop once everything up to {@code index} is applied. */
    public void runWhenApplied(long index, Runnable task) {
        loop.execute(() -> {
            if (lastApplied >= index) {
                task.run();
            } else {
                waiters.add(new Waiter(index, task));
            }
        });
    }

    /** Run {@code task} on the applier loop (e.g. an unchecked local read). */
    public void runNow(Runnable task) {
        loop.execute(task);
    }

    private void runWaiters() {
        if (waiters.isEmpty()) {
            return;
        }
        Iterator<Waiter> it = waiters.iterator();
        List<Runnable> ready = new ArrayList<>();
        while (it.hasNext()) {
            Waiter w = it.next();
            if (w.index <= lastApplied) {
                it.remove();
                ready.add(w.task);
            }
        }
        ready.forEach(Runnable::run);
    }

    /** Only valid on the applier loop. */
    public long lastApplied() {
        return lastApplied;
    }
}
