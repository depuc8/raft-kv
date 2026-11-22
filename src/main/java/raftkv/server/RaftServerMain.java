package raftkv.server;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

/**
 * Starts one replica.
 *
 * <pre>
 * java -jar raft-kv-all.jar --id 0 --members host0:7000,host1:7000,host2:7000 --data /data/n0
 *      [--no-fsync] [--no-read-index] [--batch 64] [--no-group-commit] [--snapshot-bytes N]
 *      [--election-ms 150-300] [--heartbeat-ms 50] [--port 7000]
 * </pre>
 */
public final class RaftServerMain {

    public static void main(String[] args) throws Exception {
        RaftServer.Options o = parse(args);
        RaftServer s = new RaftServer(o);
        System.out.printf("node %d serving on %s (data %s, fsync=%s, batch=%d)%n",
                o.id, o.members.get(o.id), o.dataDir, o.fsync, o.raft.maxEntriesPerAppend);
        Runtime.getRuntime().addShutdownHook(new Thread(s::close));
        s.awaitTermination();
    }

    static RaftServer.Options parse(String[] args) {
        RaftServer.Options o = new RaftServer.Options();
        o.dataDir = null;
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            switch (a) {
                case "--id" -> o.id = Integer.parseInt(args[++i]);
                case "--members" -> o.members = List.of(args[++i].split(","));
                case "--data" -> o.dataDir = Path.of(args[++i]);
                case "--port" -> o.bindPort = Integer.parseInt(args[++i]);
                case "--no-fsync" -> o.fsync = false;
                case "--no-read-index" -> o.readIndex = false;
                case "--no-group-commit" -> o.raft.groupCommit = false;
                case "--batch" -> {
                    int b = Integer.parseInt(args[++i]);
                    o.raft.maxEntriesPerAppend = b;
                    o.raft.maxBatch = b;
                    o.raft.groupCommit = b > 1;
                }
                case "--snapshot-bytes" -> o.raft.snapshotThresholdBytes = Long.parseLong(args[++i]);
                case "--election-ms" -> {
                    String[] r = args[++i].split("-");
                    o.raft.electionTimeoutMinMs = Long.parseLong(r[0]);
                    o.raft.electionTimeoutMaxMs = Long.parseLong(r[1]);
                }
                case "--heartbeat-ms" -> o.raft.heartbeatIntervalMs = Long.parseLong(args[++i]);
                case "--timeout-ms" -> o.requestTimeoutMs = Long.parseLong(args[++i]);
                default -> throw new IllegalArgumentException("unknown option " + a + " in " + Arrays.toString(args));
            }
        }
        if (o.members.isEmpty()) {
            throw new IllegalArgumentException("--members is required");
        }
        if (o.dataDir == null) {
            o.dataDir = Path.of("data", "n" + o.id);
        }
        return o;
    }
}
