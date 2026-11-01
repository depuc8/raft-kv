package raftkv.transport.sim;

import raftkv.raft.EventLoop;

import java.util.PriorityQueue;
import java.util.function.BooleanSupplier;

/**
 * Discrete-event scheduler in virtual time. Everything in a simulated cluster
 * (every node's event loop and applier, the network, clients, the nemesis)
 * runs as events on this one queue, on the calling thread. Ties are broken by
 * insertion order, so a run is a pure function of its seed.
 */
public final class SimScheduler {

    private record Event(long time, long seq, Actor owner, Runnable task) implements Comparable<Event> {
        @Override
        public int compareTo(Event o) {
            int c = Long.compare(time, o.time);
            return c != 0 ? c : Long.compare(seq, o.seq);
        }
    }

    private final PriorityQueue<Event> queue = new PriorityQueue<>();
    private long now;
    private long seq;
    private long executed;

    public long now() {
        return now;
    }

    public long eventsExecuted() {
        return executed;
    }

    /** A schedulable identity whose pending events vanish when it is killed (a crashed process). */
    public Actor newActor(String name) {
        return new Actor(name);
    }

    /** Schedule a task not owned by any actor (network, harness, nemesis). */
    public EventLoop.Cancellable at(long delay, Runnable task) {
        return enqueue(null, delay, task);
    }

    private EventLoop.Cancellable enqueue(Actor owner, long delay, Runnable task) {
        if (delay < 0) {
            throw new IllegalArgumentException("negative delay");
        }
        Event e = new Event(now + delay, seq++, owner, task);
        queue.add(e);
        return () -> queue.remove(e);
    }

    /** Run events up to and including virtual time {@code until}. */
    public void runUntil(long until) {
        runWhile(() -> true, until);
    }

    /**
     * Run while {@code cond} holds and the next event is at or before {@code until}.
     * @return true if it stopped because the condition became false
     */
    public boolean runWhile(BooleanSupplier cond, long until) {
        while (cond.getAsBoolean()) {
            Event e = queue.peek();
            if (e == null || e.time > until) {
                now = Math.max(now, until);
                return !cond.getAsBoolean();
            }
            queue.poll();
            now = e.time;
            if (e.owner != null && !e.owner.alive) {
                continue;
            }
            executed++;
            e.task.run();
        }
        return true;
    }

    public final class Actor implements EventLoop {
        private final String name;
        private boolean alive = true;
        private boolean running;

        private Actor(String name) {
            this.name = name;
        }

        @Override
        public long nowMillis() {
            return now;
        }

        @Override
        public void execute(Runnable task) {
            if (alive) {
                enqueue(this, 0, wrap(task));
            }
        }

        @Override
        public Cancellable schedule(long delayMillis, Runnable task) {
            if (!alive) {
                return () -> {};
            }
            return enqueue(this, delayMillis, wrap(task));
        }

        private Runnable wrap(Runnable task) {
            return () -> {
                running = true;
                try {
                    task.run();
                } finally {
                    running = false;
                }
            };
        }

        @Override
        public boolean inLoop() {
            return running;
        }

        /** Crash: drop all pending and future events of this actor. */
        public void kill() {
            alive = false;
        }

        public boolean alive() {
            return alive;
        }

        @Override
        public String toString() {
            return name;
        }
    }
}
