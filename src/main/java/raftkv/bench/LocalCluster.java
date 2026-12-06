package raftkv.bench;

import raftkv.client.KvClient;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/** Starts each replica as its own JVM process on localhost, for benchmarks. */
public final class LocalCluster implements AutoCloseable {

    private final int n;
    private final List<String> members = new ArrayList<>();
    private final List<String> extraArgs;
    private final Path dataRoot;
    private final Process[] procs;
    private final String classpath;
    private final List<String> jvmArgs;

    public LocalCluster(int n, int basePort, Path dataRoot, List<String> serverArgs, List<String> jvmArgs)
            throws IOException {
        this.n = n;
        this.dataRoot = dataRoot;
        this.extraArgs = serverArgs;
        this.jvmArgs = jvmArgs;
        this.procs = new Process[n];
        this.classpath = System.getProperty("java.class.path");
        for (int i = 0; i < n; i++) {
            members.add("127.0.0.1:" + (basePort + i));
        }
        deleteRecursively(dataRoot);
        for (int i = 0; i < n; i++) {
            start(i);
        }
    }

    public void start(int i) throws IOException {
        List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        cmd.add("-Xmx1g");
        cmd.addAll(jvmArgs);
        cmd.add("-cp");
        cmd.add(classpath);
        cmd.add("raftkv.server.RaftServerMain");
        cmd.addAll(List.of("--id", String.valueOf(i), "--members", String.join(",", members),
                "--data", dataRoot.resolve("n" + i).toString()));
        cmd.addAll(extraArgs);
        Path logFile = dataRoot.resolve("n" + i + ".log");
        Files.createDirectories(dataRoot);
        procs[i] = new ProcessBuilder(cmd).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile())).start();
    }

    /** SIGKILL: no shutdown hooks, no flushing. */
    public void kill(int i) {
        if (procs[i] != null) {
            procs[i].destroyForcibly();
            try {
                procs[i].waitFor();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            procs[i] = null;
        }
    }

    public List<String> members() {
        return members;
    }

    public long pid(int i) {
        return procs[i].pid();
    }

    /** Block until a write succeeds; returns the leader the client ended up at. */
    public int awaitReady(Duration timeout) {
        try (KvClient c = new KvClient(members, Duration.ofMillis(300), timeout)) {
            c.put("__ready", "1");
            return c.leaderGuess();
        }
    }

    @Override
    public void close() {
        for (int i = 0; i < n; i++) {
            kill(i);
        }
        deleteRecursively(dataRoot);
    }

    static void deleteRecursively(Path p) {
        if (!Files.exists(p)) {
            return;
        }
        try (Stream<Path> s = Files.walk(p)) {
            s.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
        } catch (IOException ignored) {
            // best effort
        }
    }
}
