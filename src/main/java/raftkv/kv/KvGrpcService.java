package raftkv.kv;

import io.grpc.stub.StreamObserver;
import raftkv.proto.KvRequest;
import raftkv.proto.KvResponse;
import raftkv.proto.KvServiceGrpc;
import raftkv.proto.Status;

/** gRPC front end: hands every request to a {@link CommandExecutor}. */
public final class KvGrpcService extends KvServiceGrpc.KvServiceImplBase {
    private final CommandExecutor executor;

    public KvGrpcService(CommandExecutor executor) {
        this.executor = executor;
    }

    @Override
    public void execute(KvRequest request, StreamObserver<KvResponse> out) {
        executor.execute(request).whenComplete((resp, err) -> {
            if (err != null) {
                resp = KvResponse.newBuilder().setStatus(Status.ERROR).setLeaderHint(-1)
                        .setError(String.valueOf(err.getMessage())).build();
            }
            out.onNext(resp);
            out.onCompleted();
        });
    }
}
