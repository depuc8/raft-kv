package raftkv.kv;

import org.junit.jupiter.api.Test;
import raftkv.client.KvClient;
import raftkv.server.SingleNodeServer;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class SingleNodeServerTest {

    @Test
    void clientDoesAllFourOperationsOverGrpc() throws Exception {
        try (SingleNodeServer server = new SingleNodeServer(0);
             KvClient c = new KvClient(List.of("localhost:" + server.port()))) {
            assertEquals(Optional.empty(), c.get("k"));
            c.put("k", "v1");
            assertEquals(Optional.of("v1"), c.get("k"));
            assertFalse(c.compareAndSet("k", "nope", "v2"));
            assertTrue(c.compareAndSet("k", "v1", "v2"));
            assertEquals(Optional.of("v2"), c.get("k"));
            assertTrue(c.delete("k"));
            assertEquals(Optional.empty(), c.get("k"));
            c.put("a", "1");
            c.put("b", "2");
            assertEquals(2, c.scan("", "", 0).size());
        }
    }
}
