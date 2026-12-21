import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Only fully qualified MVS library members may reach a native submit operation. */
final class JclMember {
    private static final String NAME = "[A-Z@#$][A-Z0-9@#$]{0,7}";
    private static final Pattern MEMBER = Pattern.compile(
            "(" + NAME + "(?:\\." + NAME + ")*)\\(" + NAME + "\\)", Pattern.CASE_INSENSITIVE);
    private static final Pattern JOB = Pattern.compile(
            "^//(" + NAME + ") +JOB\\b", Pattern.MULTILINE | Pattern.CASE_INSENSITIVE);

    static String normalize(String raw) {
        String value = raw;
        if (value.startsWith("//'") && value.endsWith("'") && value.length() > 4)
            value = value.substring(3, value.length() - 1);
        else if (value.startsWith("'") && value.endsWith("'") && value.length() > 2)
            value = value.substring(1, value.length() - 1);
        Matcher match = MEMBER.matcher(value);
        if (!match.matches() || match.group(1).length() > 44)
            throw new IllegalArgumentException("Expected DSN(MEMBER)");
        return value.toUpperCase(Locale.ROOT);
    }

    static String reference(String dsn) {
        return "//'" + normalize(dsn) + "'";
    }

    static String jobName(String text) {
        Matcher card = JOB.matcher(text);
        if (!card.find()) throw new IllegalArgumentException("Missing JOB statement");
        String name = card.group(1);
        if (card.find()) throw new IllegalArgumentException("Multiple jobs in member");
        return name.toUpperCase(Locale.ROOT);
    }
}
