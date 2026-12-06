package raftkv.bench;

import org.HdrHistogram.Histogram;
import raftkv.client.KvClient;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Closed-loop load generator: {@code clients} threads, each with its own
 * session and exactly one request in flight, so the number of outstanding
 * requests is fixed. Latency goes into HdrHistogram (microseconds).
 */
public final class LoadGen {

    public enum Workload { WRITE, READ, MIXED }

    public record Result(int clients, long ops, long errors, double seconds, Histogram histogram,
                         long[] completionNanos) {
        public double throughput() {
            return ops / seconds;
        }

        public double p(double percentile) {
            return histogram.getValueAtPercentile(percentile) / 1000.0;
        }

        public double maxMs() {
            return histogram.getMaxValue() / 1000.0;
        }

        @Override
        public String toString() {
            return String.format("clients=%d ops=%d tput=%.0f/s p50=%.2fms p99=%.2fms p99.9=%.2fms max=%.1fms errors=%d",
                    clients, ops, throughput(), p(50), p(99), p(99.9), maxMs(), errors);
        }
    }

    public static Result run(List<String> members, int clients, Workload workload, boolean readIndex,
                             int valueSize, int keySpace, Duration warmup, Duration measure, boolean timeline)
            throws InterruptedException {
        List<Histogram> hists = new ArrayList<>();
        List<long[]> stamps = new ArrayList<>();
        long[] errors = new long[clients];
        long[] counts = new long[clients];
        AtomicBoolean stop = new AtomicBoolean();
        CountDownLatch done = new CountDownLatch(clients);
        long start = System.nanoTime();
        long measureFrom = start + warmup.toNanos();
        long end = measureFrom + measure.toNanos();
        String value = "v".repeat(valueSize);
        List<Thread> threads = new ArrayList<>();
        int stampCap = timeline ? 2_000_000 / clients + 1000 : 0;
        for (int c = 0; c < clients; c++) {
            Histogram h = new Histogram(60_000_000L, 3);
            hists.add(h);
            long[] st = new long[stampCap];
            stamps.add(st);
            int id = c;
            Thread t = Thread.ofPlatform().name("load-" + c).daemon().start(() -> {
                Random rnd = new Random(id);
                int n = 0;
                try (KvClient kv = new KvClient(members, Duration.ofMillis(2500), Duration.ofSeconds(30))) {
                    kv.useReadIndex(readIndex);
                    if (workload == Workload.READ) {
                        kv.put("key" + id, value);
                    }
                    while (!stop.get()) {
                        long t0 = System.nanoTime();
                        if (t0 >= end) {
                            break;
                        }
                        String key = "key" + rnd.nextInt(keySpace);
                        try {
                            boolean read = workload == Workload.READ || (workload == Workload.MIXED && rnd.nextBoolean());
                            if (read) {
                                kv.get(key);
                            } else {
                                kv.put(key, value);
                            }
                        } catch (RuntimeException e) {
                            errors[id]++;
                            continue;
                        }
                        long t1 = System.nanoTime();
                        if (t0 >= measureFrom) {
                            h.recordValue(Math.max(1, (t1 - t0) / 1000));
                            counts[id]++;
                            if (timeline && n < st.length) {
                                st[n++] = t1; // absolute System.nanoTime()
                            }
                        }
                    }
                } finally {
                    done.countDown();
                }
            });
            threads.add(t);
        }
        done.await();
        Histogram all = new Histogram(60_000_000L, 3);
        hists.forEach(all::add);
        long ops = 0, errs = 0;
        for (int c = 0; c < clients; c++) {
            ops += counts[c];
            errs += errors[c];
        }
        long[] merged = new long[0];
        if (timeline) {
            merged = stamps.stream().flatMapToLong(a -> java.util.Arrays.stream(a).filter(x -> x > 0)).sorted().toArray();
        }
        return new Result(clients, ops, errs, measure.toNanos() / 1e9, all, merged);
    }
}
