package raftkv.raft;

/**
 * Where a component's code runs. All Raft state is owned by one event loop:
 * RPC handlers and timers post tasks to it instead of taking locks.
 *
 * <p>Two implementations: {@link ThreadEventLoop} (one real thread, wall-clock
 * time) and the simulator's virtual-time loop, which makes whole-cluster runs
 * reproducible from a seed.
 */
public interface EventLoop {

    /** Milliseconds on this loop's clock (wall clock or virtual). */
    long nowMillis();

    /** Run {@code task} on the loop, after already-queued tasks. */
    void execute(Runnable task);

    /** Run {@code task} on the loop after {@code delayMillis}. */
    Cancellable schedule(long delayMillis, Runnable task);

    /** True if the caller is running on this loop. */
    boolean inLoop();

    interface Cancellable {
        void cancel();
    }
}
