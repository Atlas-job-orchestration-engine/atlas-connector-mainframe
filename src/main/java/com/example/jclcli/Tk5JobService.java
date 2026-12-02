// Tk5JobService.java
package com.example.jclcli;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
public class Tk5JobService {

    private static final Pattern START_JOB_PATTERN = Pattern.compile(
            "\\*\\*\\*\\*[A-Z0-9]?\\s+START\\s+JOB\\s+(\\d+)\\s+([A-Z0-9#@$]+)\\s+(.*?)\\s+PRINTER1");

    private final String host;
    private final int port;
    private final Path jclDir;
    private final Path prtFile;

    public Tk5JobService(
            @Value("${tk5.reader.host}") String host,
            @Value("${tk5.reader.port}") int port,
            @Value("${tk5.jcl-dir}") String jclDir,
            @Value("${tk5.prt-file}") String prtFile) {
        this.host = host;
        this.port = port;
        this.jclDir = Path.of(jclDir);
        this.prtFile = Path.of(prtFile);
    }

    public String createAndSubmitJob(String rawJobName, String message) throws IOException {
        String jobName = sanitizeJobName(rawJobName);
        String cleanMsg = sanitizeLine80(message);

        List<String> lines = List.of(
                padOrTruncate80("//" + jobName + " JOB (001),'TK5 CLI',CLASS=A,MSGCLASS=X,MSGLEVEL=(1,1)"),
                padOrTruncate80("//STEP1    EXEC PGM=IEBGENER"),
                padOrTruncate80("//SYSIN    DD DUMMY"),
                padOrTruncate80("//SYSPRINT DD SYSOUT=*"),
                padOrTruncate80("//SYSUT2   DD SYSOUT=A"),
                padOrTruncate80("//SYSUT1   DD *"),
                padOrTruncate80(cleanMsg),
                padOrTruncate80("/*"));

        Files.createDirectories(jclDir);
        Path jclFile = jclDir.resolve(jobName.toLowerCase() + ".jcl");
        String content = String.join("\n", lines) + "\n";
        Files.writeString(jclFile, content, StandardCharsets.US_ASCII,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        try (Socket socket = new Socket(host, port);
                OutputStream out = socket.getOutputStream()) {
            out.write(content.getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }

        return jobName;
    }

    public String submitAndWaitForCompletion(String rawJobName, String message,
            long timeoutMs, long pollIntervalMs)
            throws IOException, InterruptedException {
        int startLine = Files.exists(prtFile)
                ? Files.readAllLines(prtFile, StandardCharsets.ISO_8859_1).size()
                : 0;

        String jobName = createAndSubmitJob(rawJobName, message);
        long deadline = System.currentTimeMillis() + timeoutMs;

        while (System.currentTimeMillis() < deadline) {
            if (Files.exists(prtFile)) {
                List<String> allLines = Files.readAllLines(prtFile, StandardCharsets.ISO_8859_1);
                for (int i = startLine; i < allLines.size(); i++) {
                    String line = allLines.get(i);
                    if (line.contains("END   JOB") && line.contains(jobName)) {
                        return fetchLatestJobOutput(jobName);
                    }
                }
            }
            Thread.sleep(pollIntervalMs);
        }

        throw new IOException("Timed out after " + timeoutMs + "ms waiting for END JOB " + jobName + " in " + prtFile);
    }

    public List<String> listAllJobs() throws IOException {
        if (!Files.exists(prtFile)) {
            return List.of("Printer file not found: " + prtFile);
        }

        List<String> allLines = Files.readAllLines(prtFile, StandardCharsets.ISO_8859_1);
        List<String> jobs = new ArrayList<>();
        String lastSeenKey = "";

        for (String line : allLines) {
            if (!line.contains("START  JOB")) {
                continue;
            }
            Matcher matcher = START_JOB_PATTERN.matcher(line);
            if (matcher.find()) {
                String jobNum = matcher.group(1).trim();
                String jobName = matcher.group(2).trim();
                String details = matcher.group(3).trim().replaceAll("\\s{2,}", " | ");
                String key = jobNum + ":" + jobName;
                if (!key.equals(lastSeenKey)) {
                    jobs.add(String.format("JOB %-5s | %-8s | %s", jobNum, jobName, details));
                    lastSeenKey = key;
                }
            } else {
                String trimmed = line.trim();
                if (!trimmed.equals(lastSeenKey)) {
                    jobs.add(trimmed);
                    lastSeenKey = trimmed;
                }
            }
        }

        if (jobs.isEmpty()) {
            return List.of("No jobs found in " + prtFile);
        }
        return jobs;
    }

    public String fetchLatestJobOutput(String rawJobName) throws IOException {
        if (!Files.exists(prtFile)) {
            return "Printer file not found: " + prtFile;
        }
        String jobName = sanitizeJobName(rawJobName);
        List<String> allLines = Files.readAllLines(prtFile, StandardCharsets.ISO_8859_1);

        int lastStart = -1;
        for (int i = 0; i < allLines.size(); i++) {
            String line = allLines.get(i);
            if (line.contains("START  JOB") && line.contains(jobName)) {
                lastStart = i;
            }
        }

        if (lastStart == -1) {
            return "No spooled output found yet for job '" + jobName + "' in " + prtFile
                    + " (wait a moment if JES2 is still executing).";
        }

        int endIdx = allLines.size() - 1;
        for (int i = lastStart + 1; i < allLines.size(); i++) {
            String line = allLines.get(i);
            if (line.contains("END   JOB") && line.contains(jobName)) {
                endIdx = i;
                break;
            }
        }

        List<String> slice = new ArrayList<>(allLines.subList(lastStart, endIdx + 1));
        return String.join("\n", slice);
    }

    private String sanitizeJobName(String raw) {
        String cleaned = raw == null ? "" : raw.toUpperCase().replaceAll("[^A-Z0-9]", "");
        if (cleaned.isEmpty()) {
            cleaned = "CLIJOB1";
        }
        if (!Character.isLetter(cleaned.charAt(0)) && cleaned.charAt(0) != '#' && cleaned.charAt(0) != '$') {
            cleaned = "J" + cleaned;
        }
        return cleaned.length() > 8 ? cleaned.substring(0, 8) : cleaned;
    }

    private String sanitizeLine80(String input) {
        if (input == null) {
            return "";
        }
        String upper = input.toUpperCase().replace('\t', ' ');
        return upper.length() > 80 ? upper.substring(0, 80) : upper;
    }

    private String padOrTruncate80(String line) {
        return line.length() > 80 ? line.substring(0, 80) : line;
    }
}
