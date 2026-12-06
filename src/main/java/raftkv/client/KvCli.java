package raftkv.client;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

/**
 * Command-line client.
 *
 * <pre>
 * KvCli [--members h:p,h:p,...] get KEY | put KEY VALUE | delete KEY | cas KEY EXPECTED|- NEW | scan START [END] [LIMIT]
 * </pre>
 */
public final class KvCli {
    public static void main(String[] args) {
        List<String> members = List.of("127.0.0.1:7000", "127.0.0.1:7001", "127.0.0.1:7002");
        String env = System.getenv("RAFTKV_MEMBERS");
        if (env != null && !env.isBlank()) {
            members = List.of(env.split(","));
        }
        int i = 0;
        if (args.length > 1 && args[0].equals("--members")) {
            members = List.of(args[1].split(","));
            i = 2;
        }
        String[] a = Arrays.copyOfRange(args, i, args.length);
        if (a.length == 0) {
            usage();
        }
        try (KvClient c = new KvClient(members, Duration.ofMillis(500), Duration.ofSeconds(10))) {
            switch (a[0]) {
                case "get" -> System.out.println(c.get(a[1]).orElse("(absent)"));
                case "put" -> {
                    c.put(a[1], a[2]);
                    System.out.println("OK");
                }
                case "delete" -> System.out.println(c.delete(a[1]) ? "deleted" : "(absent)");
                case "cas" -> System.out.println(c.compareAndSet(a[1], a[2].equals("-") ? null : a[2], a[3]) ? "swapped" : "no match");
                case "scan" -> c.scan(a[1], a.length > 2 ? a[2] : "", a.length > 3 ? Integer.parseInt(a[3]) : 0)
                        .forEach(kv -> System.out.println(kv.getKey() + " = " + kv.getValue()));
                default -> usage();
            }
        }
    }

    private static void usage() {
        System.err.println("usage: KvCli [--members h:p,...] get K | put K V | delete K | cas K EXPECTED|- NEW | scan START [END] [LIMIT]");
        System.exit(2);
    }
}
