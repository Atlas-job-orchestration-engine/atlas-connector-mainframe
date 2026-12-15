package com.example.jclcli.spool;

import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class SpoolParser {

    private static final Pattern START_JOB_PATTERN = Pattern.compile(
            "\\*\\*\\*\\*[A-Z0-9]?\\s+START\\s+JOB\\s+(\\d+)\\s+([A-Z0-9#@$]+)(?:\\s+(.*?))?\\s*$");

    private static final Pattern END_JOB_PATTERN = Pattern.compile(
            "\\*\\*\\*\\*[A-Z0-9]?\\s+END\\s+JOB\\s+(\\d+)\\s+([A-Z0-9#@$]+)\\b");

    private static final Pattern COND_CODE_PATTERN = Pattern.compile(
            "COND\\s+CODE\\s+(\\d{4})", Pattern.CASE_INSENSITIVE);

    private static final Pattern ABEND_CODE_PATTERN = Pattern.compile(
            "(?:ABEND=|SYSTEM\\s+COMPLETION\\s+CODE=|USER\\s+COMPLETION\\s+CODE=)([SU]?[0-9A-F]{3,4})",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern HTML_TAG_PATTERN = Pattern.compile("<[^>]+>");

    private SpoolParser() {
    }

    public record SpoolOutcome(
            JobLifecycleState state,
            boolean success,
            String retcode,
            String failureCode,
            String summary
    ) {
    }

    public record JobSlice(
            String jobNumber,
            String jobId,
            String jobName,
            int startLine,
            int endLine,
            boolean completed,
            String content
    ) {
    }

    public static String formatJesJobId(String numericJobNumber) {
        if (numericJobNumber == null || numericJobNumber.isBlank()) {
            return null;
        }
        try {
            int num = Integer.parseInt(numericJobNumber.trim());
            return String.format("JOB%05d", num);
        } catch (NumberFormatException ex) {
            return numericJobNumber.trim().toUpperCase(Locale.ROOT);
        }
    }

    public static List<JobStatusResult> listJobsFromPrinterLines(
            String lparId,
            String backend,
            List<String> lines,
            String prefixFilter) {
        List<JobStatusResult> results = new ArrayList<>();
        String filterUpper = prefixFilter == null ? "" : prefixFilter.trim().toUpperCase(Locale.ROOT);
        Instant now = Instant.now();

        for (int i = 0; i < lines.size(); i++) {
            Matcher start = START_JOB_PATTERN.matcher(lines.get(i));
            if (!start.find()) {
                continue;
            }
            String num = start.group(1).trim();
            String jobName = start.group(2).trim().toUpperCase(Locale.ROOT);
            if (!filterUpper.isEmpty() && !"*".equals(filterUpper) && !jobName.startsWith(filterUpper)) {
                continue;
            }
            String jobId = formatJesJobId(num);
            JobSlice slice = extractJobSlice(lines, jobName, jobId, i);
            SpoolOutcome outcome = slice.completed()
                    ? analyzeSpoolOutput(slice.content(), 0)
                    : new SpoolOutcome(JobLifecycleState.ACTIVE, false, null, null, "Spool output in progress");

            results.add(new JobStatusResult(
                    lparId,
                    backend,
                    null,
                    jobName,
                    jobId,
                    outcome.state(),
                    outcome.retcode(),
                    outcome.success(),
                    outcome.failureCode(),
                    null,
                    now,
                    outcome.summary(),
                    null));
        }
        return results;
    }

    public static JobSlice findLatestJobSlice(
            List<String> allLines,
            String jobName,
            String jobId,
            int minLineIndex) {
        String targetName = jobName == null ? "" : jobName.trim().toUpperCase(Locale.ROOT);
        String targetNum = extractDigits(jobId);

        int foundStart = -1;
        String foundNum = null;
        String foundName = null;

        int startFrom = Math.max(0, minLineIndex);
        for (int i = startFrom; i < allLines.size(); i++) {
            Matcher m = START_JOB_PATTERN.matcher(allLines.get(i));
            if (!m.find()) {
                continue;
            }
            String num = m.group(1).trim();
            String name = m.group(2).trim().toUpperCase(Locale.ROOT);

            boolean nameMatches = targetName.isEmpty() || name.equals(targetName);
            boolean idMatches = targetNum.isEmpty() || num.equals(targetNum) || formatJesJobId(num).equals(jobId);
            if (nameMatches && idMatches) {
                foundStart = i;
                foundNum = num;
                foundName = name;
            }
        }

        if (foundStart == -1) {
            return null;
        }
        return extractJobSlice(allLines, foundName, formatJesJobId(foundNum), foundStart);
    }

    private static JobSlice extractJobSlice(
            List<String> allLines,
            String jobName,
            String jobId,
            int startIndex) {
        String num = extractDigits(jobId);
        int endIndex = allLines.size() - 1;
        boolean completed = false;

        for (int i = startIndex + 1; i < allLines.size(); i++) {
            String line = allLines.get(i);
            Matcher end = END_JOB_PATTERN.matcher(line);
            if (end.find()) {
                String endNum = end.group(1).trim();
                String endName = end.group(2).trim().toUpperCase(Locale.ROOT);
                if (endName.equals(jobName) && (num.isEmpty() || endNum.equals(num))) {
                    endIndex = i;
                    completed = true;
                    break;
                }
            }
            // Stop before a completely different job's START banner if END was missing
            Matcher nextStart = START_JOB_PATTERN.matcher(line);
            if (nextStart.find()) {
                endIndex = i - 1;
                break;
            }
        }

        String content = String.join("\n", allLines.subList(startIndex, endIndex + 1));
        return new JobSlice(num, jobId, jobName, startIndex, endIndex, completed, content);
    }

    public static SpoolOutcome analyzeSpoolOutput(String spoolText, int maxAllowedRc) {
        if (spoolText == null || spoolText.isBlank()) {
            return new SpoolOutcome(JobLifecycleState.UNKNOWN, false, null, null, "No spool output available");
        }
        String upper = spoolText.toUpperCase(Locale.ROOT);

        if (upper.contains("JOB FAILED - JCL ERROR")
                || upper.contains("JCL ERROR")
                || upper.contains("IEF453I")) {
            return new SpoolOutcome(
                    JobLifecycleState.FAILED, false, "JCL ERROR", "JCL_ERROR",
                    "Job failed with JCL error");
        }

        Matcher abendMatcher = ABEND_CODE_PATTERN.matcher(upper);
        if (abendMatcher.find()) {
            String code = abendMatcher.group(1);
            return new SpoolOutcome(
                    JobLifecycleState.FAILED, false, "ABEND " + code, "ABEND",
                    "Job abended with " + code);
        }
        if (upper.contains("IEF450I")) {
            return new SpoolOutcome(
                    JobLifecycleState.FAILED, false, "ABEND", "ABEND",
                    "Job terminated with abnormal completion (IEF450I)");
        }

        int maxRc = -1;
        Matcher condMatcher = COND_CODE_PATTERN.matcher(upper);
        while (condMatcher.find()) {
            int rc = Integer.parseInt(condMatcher.group(1));
            if (rc > maxRc) {
                maxRc = rc;
            }
        }

        if (maxRc >= 0) {
            String rcStr = String.format("CC %04d", maxRc);
            if (maxRc > maxAllowedRc) {
                return new SpoolOutcome(
                        JobLifecycleState.FAILED, false, rcStr, "MAINFRAME_RC_NONZERO",
                        "Highest step condition code " + rcStr + " exceeded allowed " + maxAllowedRc);
            }
            return new SpoolOutcome(
                    JobLifecycleState.SUCCEEDED, true, rcStr, null,
                    "Completed with " + rcStr);
        }

        return new SpoolOutcome(
                JobLifecycleState.SUCCEEDED, true, "COMPLETED", null,
                "Job END marker observed in spool");
    }

    public static JobLifecycleState inferStateFromConsoleText(String consoleText, String jobName) {
        if (consoleText == null || consoleText.isBlank()) {
            return JobLifecycleState.UNKNOWN;
        }
        String target = jobName == null ? "" : jobName.trim().toUpperCase(Locale.ROOT);
        for (String rawLine : consoleText.split("\n")) {
            String upper = rawLine.toUpperCase(Locale.ROOT);
            if (!target.isEmpty() && !upper.contains(target)) {
                continue;
            }
            if (upper.contains("EXECUTING") || upper.contains("ACTIVE")) {
                return JobLifecycleState.ACTIVE;
            }
            if (upper.contains("AWAITING EXECUTION") || upper.contains("ON READER") || upper.contains("INPUT")) {
                return JobLifecycleState.INPUT;
            }
            if (upper.contains("AWAITING OUTPUT") || upper.contains("ON OUTPUT")
                    || upper.contains("AWAITING PRINT") || upper.contains("PRINT")) {
                return JobLifecycleState.OUTPUT;
            }
        }
        return JobLifecycleState.UNKNOWN;
    }

    public static String stripHtml(String raw) {
        if (raw == null) {
            return "";
        }
        String text = raw
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&amp;", "&")
                .replace("&quot;", "\"")
                .replace("&#39;", "'")
                .replace("<br>", "\n")
                .replace("<BR>", "\n");
        return HTML_TAG_PATTERN.matcher(text).replaceAll("").trim();
    }

    private static String extractDigits(String value) {
        if (value == null) {
            return "";
        }
        String digits = value.replaceAll("\\D+", "");
        if (digits.isEmpty()) {
            return "";
        }
        // Normalize leading zeros so JOB00123 matches 123
        try {
            return String.valueOf(Integer.parseInt(digits));
        } catch (NumberFormatException ex) {
            return digits;
        }
    }
}
