import java.io.*;
import java.nio.file.*;

class HardcopyTest {
    static final String PREFIX = "4000 17.11.55 JOB   41  ";

    static void check(String expected, String steps, String... messages) {
        JesEvidence evidence = new JesEvidence("PRDTEST1", steps);
        HerculesLparAgent.Outcome result = null;
        for (String message : messages) {
            result = evidence.consume(PREFIX + message, 0);
            if (result != null) break;
        }
        String actual = result == null ? "WAIT" : result.status;
        if (!actual.equals(expected)) throw new AssertionError(actual + " expected " + expected);
    }

    public static void main(String[] args) throws Exception {
        String read = "$HASP100 PRDTEST1 ON READER1";
        String start = "$HASP373 PRDTEST1 STARTED - INIT 1";
        String step = "PRDTEST1 STEP1 IEBGENER RC= 0000";
        String end = "$HASP395 PRDTEST1 ENDED";
        check("FAILED", "STEP1,STEP2", read, start, step, "PRDTEST1 STEP2 IEBGENER RC= 0008", end);
        check("SUCCEEDED", "STEP1", read, start, step, end);
        check("UNKNOWN", "STEP1", read, start, "APPLICATION REPORT COND CODE 0000", end);
        check("UNKNOWN", "STEP1,STEP2", read, start, step, end);
        check("UNKNOWN", "STEP1", read, start, step, step, end);
        check("UNKNOWN", "STEP1", read, start, step, "ABEND S123", end);
        check("WAIT", "STEP1", start, step, end);
        check("WAIT", "STEP1", read, start, step);
        check("UNKNOWN", "STEP1", read, read);
        System.out.println("9 hardcopy checks passed");
        if (args.length == 0) return;
        JesEvidence evidence = new JesEvidence("PRDTEST1", "STEP1");
        int count = 0;
        try (BufferedReader input = Files.newBufferedReader(Paths.get(args[0]), java.nio.charset.StandardCharsets.ISO_8859_1)) {
            String line;
            while ((line = input.readLine()) != null) {
                HerculesLparAgent.Outcome result = evidence.consume(line, 0);
                if (result != null) {
                    if (!"SUCCEEDED".equals(result.status)) throw new AssertionError(result.status);
                    count++;
                    evidence = new JesEvidence("PRDTEST1", "STEP1");
                }
            }
        }
        if (count == 0) throw new AssertionError("No matching jobs");
        System.out.println("PRDTEST1 hardcopy completions verified: " + count);
    }
}
