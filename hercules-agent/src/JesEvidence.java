import java.util.*;
import java.util.regex.*;

/** TK5 hardcopy records only. Application printer output is never return-code evidence. */
final class JesEvidence {
    private static final Pattern RECORD = Pattern.compile(
            "^\\d{4}\\s+\\d{1,2}\\.\\d{2}\\.\\d{2}\\s+JOB\\s+(\\d{1,7})\\s+(.+)$");
    private static final Pattern STEP = Pattern.compile(
            "([A-Z@#$0-9]+)\\s+([A-Z@#$0-9]+)\\s+\\S+\\s+RC=\\s*(\\d{1,4})");
    private static final Pattern EXEC = Pattern.compile(
            "^//([A-Z@#$][A-Z@#$0-9]{0,7})?\\s+EXEC\\b.*", Pattern.CASE_INSENSITIVE);

    static String steps(String deck) {
        Set<String> steps = new LinkedHashSet<>();
        for (String line : deck.split("\\r?\\n")) {
            Matcher m = EXEC.matcher(line);
            if (m.matches() && (m.group(1) == null || !steps.add(m.group(1).toUpperCase(Locale.ROOT))))
                throw new IllegalArgumentException("Expected unique named EXEC steps");
        }
        if (steps.isEmpty()) throw new IllegalArgumentException("No named EXEC step");
        return String.join(",", steps);
    }

    final String submittedNumber;
    final String name;
    final String expected;
    final Set<String> seen = new LinkedHashSet<>();
    String number;
    boolean started;
    int max = -1;

    JesEvidence(String name, String expected) {
        this(name, expected, "");
    }

    JesEvidence(String name, String expected, String jobId) {
        // Older journal entries used an attempt UUID before JES assigned an ID.
        submittedNumber = jobId.matches("JOB[0-9]{1,7}") ? Integer.toString(Integer.parseInt(jobId.substring(3))) : null;
        this.name = name;
        this.expected = expected;
    }

    // null means the job is still being observed. An inconsistency ends monitoring as UNKNOWN.
    HerculesLparAgent.Outcome consume(String line, int allowed) {
        Matcher record = RECORD.matcher(line.trim().toUpperCase(Locale.ROOT));
        if (!record.matches()) return null;
        String id = Integer.toString(Integer.parseInt(record.group(1)));
        if (submittedNumber != null && !submittedNumber.equals(id)) return null;
        String message = record.group(2).trim().replaceAll("\\s+", " ");
        if (message.startsWith("$HASP100 " + name + " ON READER")
                || (submittedNumber != null && message.startsWith("$HASP100 " + name + " ON "))) {
            if (number != null) return unknown();
            number = id;
            return null;
        }
        if (!id.equals(number)) return null;
        if (message.startsWith("$HASP373 " + name + " STARTED")) {
            if (started) return unknown();
            started = true;
            return null;
        }
        if (message.contains("ABEND") || message.contains("JCL ERROR") || message.contains("NOT RUN"))
            return unknown();
        if (!started) return null;
        if (message.equals("$HASP395 " + name + " ENDED")) {
            if (max < 0 || !String.join(",", seen).equals(expected)) return unknown();
            boolean ok = max <= allowed;
            return new HerculesLparAgent.Outcome(ok ? "SUCCEEDED" : "FAILED",
                    String.format(Locale.ROOT, "CC %04d", max), ok ? "" : "MAINFRAME_RC_NONZERO",
                    max, "JES JOB" + number);
        }
        Matcher step = STEP.matcher(message);
        if (step.matches() && name.equals(step.group(1))) {
            if (!seen.add(step.group(2))) return unknown();
            max = Math.max(max, Integer.parseInt(step.group(3)));
        } else if (message.startsWith(name + " ") && message.contains("RC=")) return unknown();
        return null;
    }

    static HerculesLparAgent.Outcome unknown() {
        return new HerculesLparAgent.Outcome("UNKNOWN", "NO_RC", "MISSING_EVIDENCE", null,
                "Missing or ambiguous JES evidence");
    }
}
