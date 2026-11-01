package raftkv.transport;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import org.junit.jupiter.api.Test;
import raftkv.proto.RaftMessage;
import raftkv.proto.RequestVote;

import java.net.ServerSocket;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class GrpcTransportTest {

    static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Test
    void messagesFlowBothWays() throws Exception {
        int p0 = freePort(), p1 = freePort();
        Map<Integer, String> peers = Map.of(0, "localhost:" + p0, 1, "localhost:" + p1);
        GrpcTransport t0 = new GrpcTransport(0, peers, 1000);
        GrpcTransport t1 = new GrpcTransport(1, peers, 1000);
        Server s0 = NettyServerBuilder.forPort(p0).addService(t0.service()).build().start();
        Server s1 = NettyServerBuilder.forPort(p1).addService(t1.service()).build().start();
        try {
            var in0 = new LinkedBlockingQueue<RaftMessage>();
            var in1 = new LinkedBlockingQueue<RaftMessage>();
            t0.start(in0::add);
            t1.start(in1::add);
            t0.send(RaftMessage.newBuilder().setFrom(0).setTo(1).setTerm(3)
                    .setRequestVote(RequestVote.newBuilder().setLastLogIndex(9)).build());
            RaftMessage m = in1.poll(5, TimeUnit.SECONDS);
            assertNotNull(m);
            assertEquals(9, m.getRequestVote().getLastLogIndex());
            t1.send(m.toBuilder().setFrom(1).setTo(0).build());
            assertNotNull(in0.poll(5, TimeUnit.SECONDS));
        } finally {
            t0.close();
            t1.close();
            s0.shutdownNow();
            s1.shutdownNow();
        }
    }
}
