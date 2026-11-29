package raftkv.harness;

import raftkv.proto.Command;
import raftkv.proto.CommandResult;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Client-observed history of one run: for each operation its invocation and
 * response times, input and output. Times come from one logical clock that
 * ticks on every invocation and response, so real-time order is exact.
 * Operations that never got an answer are recorded as unknown.
 */
public final class History {

    public static final class Op {
        final int client;
        final Command cmd;
        final long call;
        long ret = -1;
        boolean unknown;
        CommandResult result;

        Op(int client, Command cmd, long call) {
            this.client = client;
            this.cmd = cmd;
            this.call = call;
        }

        public boolean completed() {
            return ret >= 0;
        }

        public boolean unknown() {
            return unknown;
        }
    }

    private final List<Op> ops = new ArrayList<>();
    private long clock;

    public Op invoke(int client, Command cmd) {
        Op op = new Op(client, cmd, ++clock);
        ops.add(op);
        return op;
    }

    public void complete(Op op, CommandResult result) {
        op.ret = ++clock;
        op.result = result;
    }

    public void timeout(Op op) {
        op.ret = ++clock;
        op.unknown = true;
    }

    public List<Op> ops() {
        return ops;
    }

    public long countUnknown() {
        return ops.stream().filter(o -> o.unknown).count();
    }

    public void write(Path file, long seed, String bugs) {
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
            try (Writer w = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
                w.write("{\"seed\":" + seed + ",\"bugs\":" + str(bugs) + ",\"ops\":[\n");
                boolean first = true;
                long end = clock + 1;
                for (Op o : ops) {
                    if (!o.completed()) {
                        // never answered (run aborted or client stopped): outcome unknown
                        o.ret = end;
                        o.unknown = true;
                    }
                    if (!first) {
                        w.write(",\n");
                    }
                    first = false;
                    Command c = o.cmd;
                    StringBuilder b = new StringBuilder(160);
                    b.append("{\"client\":").append(o.client)
                            .append(",\"op\":").append(str(c.getOp().name().toLowerCase()))
                            .append(",\"key\":").append(str(c.getKey()))
                            .append(",\"value\":").append(str(c.getValue()))
                            .append(",\"expected\":").append(str(c.getExpected()))
                            .append(",\"expectAbsent\":").append(c.getExpectAbsent())
                            .append(",\"call\":").append(o.call)
                            .append(",\"return\":").append(o.ret)
                            .append(",\"unknown\":").append(o.unknown);
                    if (o.result != null) {
                        b.append(",\"ok\":").append(o.result.getOk())
                                .append(",\"found\":").append(o.result.getFound())
                                .append(",\"result\":").append(str(o.result.getValue()));
                    }
                    b.append('}');
                    w.write(b.toString());
                }
                w.write("\n]}\n");
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String str(String s) {
        StringBuilder b = new StringBuilder(s.length() + 2).append('"');
        for (char ch : s.toCharArray()) {
            switch (ch) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                default -> {
                    if (ch < 0x20) {
                        b.append(String.format("\\u%04x", (int) ch));
                    } else {
                        b.append(ch);
                    }
                }
            }
        }
        return b.append('"').toString();
    }
}
