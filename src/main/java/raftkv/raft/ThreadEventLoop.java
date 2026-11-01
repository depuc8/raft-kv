package raftkv.raft;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** An {@link EventLoop} backed by one dedicated platform thread. */
public final class ThreadEventLoop implements EventLoop, AutoCloseable {
    private final ScheduledExecutorService exec;
    private volatile Thread thread;
    private final long startNanos = System.nanoTime();

    public ThreadEventLoop(String name) {
        exec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(() -> {
                thread = Thread.currentThread();
                r.run();
            }, name);
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public long nowMillis() {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    @Override
    public void execute(Runnable task) {
        if (!exec.isShutdown()) {
            exec.execute(guard(task));
        }
    }

    @Override
    public Cancellable schedule(long delayMillis, Runnable task) {
        if (exec.isShutdown()) {
            return () -> {};
        }
        ScheduledFuture<?> f = exec.schedule(guard(task), delayMillis, TimeUnit.MILLISECONDS);
        return () -> f.cancel(false);
    }

    @Override
    public boolean inLoop() {
        return Thread.currentThread() == thread;
    }

    private static Runnable guard(Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (Throwable t) {
                System.err.println("event loop task failed: " + t);
                t.printStackTrace();
            }
        };
    }

    @Override
    public void close() {
        exec.shutdownNow();
    }
}
