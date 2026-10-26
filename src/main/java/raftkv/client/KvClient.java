package raftkv.client;

import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import raftkv.kv.Commands;
import raftkv.proto.Command;
import raftkv.proto.CommandResult;
import raftkv.proto.KeyValue;
import raftkv.proto.KvRequest;
import raftkv.proto.KvResponse;
import raftkv.proto.KvServiceGrpc;
import raftkv.proto.Status;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Blocking client. Finds the leader (following NOT_LEADER hints), retries on
 * failure, and tags every command with (clientId, seq) so a retried write is
 * applied exactly once. One outstanding operation per client instance.
 */
public final class KvClient implements AutoCloseable {

    public static final class TimeoutException extends RuntimeException {
        public TimeoutException(String msg) {
            super(msg);
        }
    }

    private final List<ManagedChannel> channels = new ArrayList<>();
    private final List<KvServiceGrpc.KvServiceBlockingStub> stubs = new ArrayList<>();
    private final long clientId;
    private final AtomicLong seq = new AtomicLong();
    private final Duration attemptTimeout;
    private final Duration opTimeout;
    private volatile int leader;
    private volatile boolean readIndex;

    public KvClient(List<String> addresses) {
        this(addresses, Duration.ofMillis(1000), Duration.ofSeconds(10));
    }

    public KvClient(List<String> addresses, Duration attemptTimeout, Duration opTimeout) {
        for (String a : addresses) {
            ManagedChannel ch = NettyChannelBuilder.forTarget(a).usePlaintext().build();
            channels.add(ch);
            stubs.add(KvServiceGrpc.newBlockingStub(ch));
        }
        long id;
        do {
            id = new SecureRandom().nextLong() & Long.MAX_VALUE;
        } while (id == 0);
        this.clientId = id;
        this.attemptTimeout = attemptTimeout;
        this.opTimeout = opTimeout;
    }

    /** Let reads use ReadIndex instead of going through the log. */
    public KvClient useReadIndex(boolean on) {
        this.readIndex = on;
        return this;
    }

    public long clientId() {
        return clientId;
    }

    public int leaderGuess() {
        return leader;
    }

    public Optional<String> get(String key) {
        CommandResult r = execute(Commands.get(key));
        return r.getFound() ? Optional.of(r.getValue()) : Optional.empty();
    }

    public void put(String key, String value) {
        execute(Commands.put(key, value));
    }

    /** @return true if the key existed */
    public boolean delete(String key) {
        return execute(Commands.delete(key)).getOk();
    }

    /** Set key to {@code value} iff its current value equals {@code expected} (null = absent). */
    public boolean compareAndSet(String key, String expected, String value) {
        return execute(Commands.cas(key, expected, value)).getOk();
    }

    public List<KeyValue> scan(String start, String end, int limit) {
        return execute(Commands.scan(start, end, limit)).getEntriesList();
    }

    public CommandResult execute(Command command) {
        Command tagged = command.toBuilder().setClientId(clientId).setSeq(seq.incrementAndGet()).build();
        KvRequest req = KvRequest.newBuilder().setCommand(tagged).setAllowReadIndex(readIndex).build();
        long deadline = System.nanoTime() + opTimeout.toNanos();
        int target = leader;
        int attempts = 0;
        while (System.nanoTime() < deadline) {
            attempts++;
            try {
                KvResponse resp = stubs.get(target)
                        .withDeadlineAfter(attemptTimeout.toMillis(), TimeUnit.MILLISECONDS)
                        .execute(req);
                if (resp.getStatus() == Status.OK) {
                    leader = target;
                    return resp.getResult();
                }
                if (resp.getStatus() == Status.NOT_LEADER && resp.getLeaderHint() >= 0
                        && resp.getLeaderHint() < stubs.size() && resp.getLeaderHint() != target) {
                    target = resp.getLeaderHint();
                    continue;
                }
            } catch (StatusRuntimeException e) {
                // unreachable or timed out: fall through and try the next node
            }
            target = (target + 1) % stubs.size();
            if (attempts % stubs.size() == 0) {
                sleepQuietly(20);
            }
        }
        throw new TimeoutException("operation timed out after " + attempts + " attempts: " + command.getOp());
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        for (ManagedChannel ch : channels) {
            ch.shutdownNow();
        }
    }
}
