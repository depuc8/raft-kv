package raftkv.server;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import raftkv.kv.KvGrpcService;
import raftkv.kv.LocalExecutor;

import java.io.IOException;

/** Milestone 0: one non-replicated node serving the KV API over gRPC. */
public final class SingleNodeServer implements AutoCloseable {
    private final Server server;

    public SingleNodeServer(int port) throws IOException {
        server = NettyServerBuilder.forPort(port)
                .addService(new KvGrpcService(new LocalExecutor()))
                .build()
                .start();
    }

    public int port() {
        return server.getPort();
    }

    @Override
    public void close() {
        server.shutdownNow();
    }

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 7000;
        SingleNodeServer s = new SingleNodeServer(port);
        System.out.println("single-node kv listening on " + s.port());
        s.server.awaitTermination();
    }
}
