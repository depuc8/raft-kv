package raftkv.server;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Runs an n-node cluster inside one JVM on localhost:7000.. for trying things out. */
public final class LocalClusterMain {
    public static void main(String[] args) throws Exception {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 3;
        List<String> members = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            members.add("127.0.0.1:" + (7000 + i));
        }
        List<RaftServer> servers = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            RaftServer.Options o = new RaftServer.Options();
            o.id = i;
            o.members = members;
            o.dataDir = Path.of("data", "n" + i);
            servers.add(new RaftServer(o));
        }
        Runtime.getRuntime().addShutdownHook(new Thread(() -> servers.forEach(RaftServer::close)));
        System.out.println(n + "-node cluster on " + members + " (data in ./data). Ctrl-C to stop.");
        while (true) {
            Thread.sleep(2000);
            StringBuilder b = new StringBuilder();
            for (RaftServer s : servers) {
                var st = s.status();
                b.append(String.format("n%d:%s/t%d/c%d  ", st.id(), st.role().name().charAt(0), st.term(), st.commitIndex()));
            }
            System.out.println(b);
        }
    }
}
