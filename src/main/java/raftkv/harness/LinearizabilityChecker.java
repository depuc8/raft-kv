package raftkv.harness;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Runs the Porcupine-based Go checker ({@code checker/}) over history files. */
public final class LinearizabilityChecker {

    public record Report(int exitCode, List<Long> illegalSeeds, List<Long> inconclusiveSeeds, String output) {
        public boolean allLinearizable() {
            return exitCode == 0;
        }
    }

    private static final Pattern ILLEGAL = Pattern.compile("^ILLEGAL seed=(-?\\d+)");
    private static final Pattern TIMEOUT = Pattern.compile("^TIMEOUT seed=(-?\\d+)");

    private final Path binary;

    private LinearizabilityChecker(Path binary) {
        this.binary = binary;
    }

    /**
     * Locate the checker binary, building it with {@code go build} if needed.
     * Returns null if neither the binary nor a Go toolchain is available.
     */
    public static LinearizabilityChecker locate(Path projectDir) {
        Path dir = projectDir.resolve("checker");
        Path bin = dir.resolve("porcupine-checker");
        if (Files.isExecutable(bin)) {
            return new LinearizabilityChecker(bin);
        }
        try {
            Process p = new ProcessBuilder("go", "build", "-o", "porcupine-checker", ".")
                    .directory(dir.toFile()).redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (p.waitFor() != 0) {
                System.err.println("checker build failed:\n" + out);
                return null;
            }
            return new LinearizabilityChecker(bin);
        } catch (IOException e) {
            return null; // no go toolchain
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    public Report check(List<Path> histories, Path vizDir) {
        List<String> cmd = new ArrayList<>(List.of(binary.toString(), "-q", "-timeout", "120s"));
        if (vizDir != null) {
            cmd.add("-viz");
            cmd.add(vizDir.toString());
        }
        histories.forEach(h -> cmd.add(h.toString()));
        try {
            Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            List<Long> illegal = new ArrayList<>();
            List<Long> timeouts = new ArrayList<>();
            StringBuilder out = new StringBuilder();
            try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    out.append(line).append('\n');
                    Matcher m = ILLEGAL.matcher(line);
                    if (m.find()) illegal.add(Long.parseLong(m.group(1)));
                    m = TIMEOUT.matcher(line);
                    if (m.find()) timeouts.add(Long.parseLong(m.group(1)));
                }
            }
            return new Report(p.waitFor(), illegal, timeouts, out.toString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
