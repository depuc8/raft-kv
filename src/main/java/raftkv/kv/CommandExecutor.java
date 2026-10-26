package raftkv.kv;

import raftkv.proto.KvRequest;
import raftkv.proto.KvResponse;

import java.util.concurrent.CompletableFuture;

/**
 * Executes a client request somewhere: directly against a local map (single
 * node, milestone 0) or by replicating it through Raft.
 */
public interface CommandExecutor {
    CompletableFuture<KvResponse> execute(KvRequest request);
}
