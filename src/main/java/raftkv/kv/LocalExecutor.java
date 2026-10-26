package raftkv.kv;

import raftkv.proto.KvRequest;
import raftkv.proto.KvResponse;
import raftkv.proto.Status;

import java.util.concurrent.CompletableFuture;

/** Single-node, non-replicated executor: applies commands under a lock. */
public final class LocalExecutor implements CommandExecutor {
    private final KvStateMachine sm = new KvStateMachine();
    private long index;

    @Override
    public synchronized CompletableFuture<KvResponse> execute(KvRequest request) {
        var result = sm.apply(++index, request.getCommand());
        return CompletableFuture.completedFuture(
                KvResponse.newBuilder().setStatus(Status.OK).setResult(result).setLeaderHint(0).build());
    }
}
