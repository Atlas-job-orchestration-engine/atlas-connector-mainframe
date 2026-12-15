package com.example.jclcli.jcl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class JclFormatter {

    private static final Pattern JOB_CARD_PATTERN =
            Pattern.compile("^//([A-Z0-9#@$]{1,8})\\s+JOB\\b", Pattern.CASE_INSENSITIVE);

    private JclFormatter() {
    }

    public static String sanitizeJobName(String raw) {
        String cleaned = raw == null ? "" : raw.toUpperCase().replaceAll("[^A-Z0-9#@$]", "");
        if (cleaned.isEmpty()) {
            cleaned = "MFJOB001";
        }
        char first = cleaned.charAt(0);
        if (!Character.isLetter(first) && first != '#' && first != '$' && first != '@') {
            cleaned = "J" + cleaned;
        }
        return cleaned.length() > 8 ? cleaned.substring(0, 8) : cleaned;
    }

    public static String extractJobName(String jcl) {
        if (jcl == null || jcl.isBlank()) {
            return null;
        }
        String[] lines = jcl.replace("\r\n", "\n").replace('\r', '\n').split("\n");
        for (String line : lines) {
            Matcher matcher = JOB_CARD_PATTERN.matcher(line.trim());
            if (matcher.find()) {
                return matcher.group(1).toUpperCase();
            }
        }
        return null;
    }

    public static String ensureJobCard(String rawJcl, String fallbackJobName) {
        String existing = extractJobName(rawJcl);
        if (existing != null) {
            return rawJcl;
        }
        String jobName = sanitizeJobName(fallbackJobName);
        return "//" + jobName + " JOB (001),'ATLAS LPAR',CLASS=A,MSGCLASS=A,MSGLEVEL=(1,1)\n" + rawJcl;
    }

    public static String renderTemplate(String template, Map<String, String> params) {
        if (template == null) {
            return "";
        }
        String rendered = template;
        if (params != null) {
            for (Map.Entry<String, String> entry : params.entrySet()) {
                String key = entry.getKey();
                String val = entry.getValue() == null ? "" : entry.getValue();
                rendered = rendered.replace("${" + key + "}", val);
                rendered = rendered.replace("${" + key.toUpperCase() + "}", val);
            }
        }
        return rendered;
    }

    public static String format80ColumnDeck(String rawJcl) {
        String normalized = rawJcl == null ? "" : rawJcl.replace("\r\n", "\n").replace('\r', '\n');
        String[] split = normalized.split("\n", -1);
        List<String> lines = new ArrayList<>(split.length);
        for (int i = 0; i < split.length; i++) {
            // Skip a single trailing empty element produced by trailing newline
            if (i == split.length - 1 && split[i].isEmpty()) {
                continue;
            }
            String clean = split[i].replace('\t', ' ');
            lines.add(clean.length() > 80 ? clean.substring(0, 80) : clean);
        }
        if (lines.isEmpty()) {
            throw new IllegalArgumentException("JCL payload is empty");
        }
        return String.join("\n", lines) + "\n";
    }

    public static String buildMessageJcl(String rawJobName, String message) {
        String jobName = sanitizeJobName(rawJobName);
        String cleanMsg = sanitizeLine80(message);
        List<String> lines = List.of(
                "//" + jobName + " JOB (001),'TK5 LPAR',CLASS=A,MSGCLASS=A,MSGLEVEL=(1,1)",
                "//STEP1    EXEC PGM=IEBGENER",
                "//SYSIN    DD DUMMY",
                "//SYSPRINT DD SYSOUT=*",
                "//SYSUT2   DD SYSOUT=A",
                "//SYSUT1   DD *",
                cleanMsg,
                "/*");
        return format80ColumnDeck(String.join("\n", lines));
    }

    public static String sanitizeLine80(String input) {
        if (input == null) {
            return "";
        }
        String upper = input.toUpperCase().replace('\t', ' ').replace("\r", "").replace("\n", " ");
        return upper.length() > 80 ? upper.substring(0, 80) : upper;
    }
}
