import java.io.IOException;
import java.nio.file.*;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import com.fasterxml.jackson.databind.JsonNode;

/** Offline only. Keep the original claim and receipt available for replay checks. */
public final class ArchiveHistory {
    static int archive(Journal journal, long cutoff) throws IOException {
        int count = 0;
        try (DirectoryStream<Path> claims = Files.newDirectoryStream(journal.root, "*.claim")) {
            for (Path claim : claims) {
                String key = claim.getFileName().toString().replace(".claim", "");
                if (!UUID.fromString(key).toString().equals(key)) throw new IOException("Invalid claim name");
                Path folder = journal.history(key);
                Path terminal = journal.root.resolve(key + ".2.sent");
                if (Files.notExists(terminal)) terminal = folder.resolve(key + ".2.sent");
                if (Files.notExists(terminal) || Files.getLastModifiedTime(terminal).toMillis() > cutoff) continue;
                if (!Files.notExists(journal.root.resolve(key+".1.pending"))
                        || !Files.notExists(journal.root.resolve(key+".2.pending"))) continue;
                JsonNode event = Journal.parse(journal.read(terminal).get("payload").asText());
                if (!key.equals(Journal.id(event)) || !"NATIVE_TERMINAL".equals(event.path("observationKind").asText()))
                    continue;
                Files.createDirectories(folder);
                Journal.syncDirectory(folder.getParent());
                journal.syncDirectory();
                // Remove the acceptance from the restart scan before moving the terminal marker.
                // Claim moves last so an interrupted archive can be resumed.
                for (String suffix : new String[]{".accepted", ".1.sent", ".2.sent", ".claim"}) {
                    Path from = journal.root.resolve(key + suffix);
                    Path to = folder.resolve(key + suffix);
                    if (Files.notExists(from) && Files.exists(to)) continue;
                    if (!Files.exists(from) || !Files.notExists(to)) throw new IOException("Check " + from);
                    Files.move(from, to, StandardCopyOption.ATOMIC_MOVE);
                    Journal.syncDirectory(folder);
                    journal.syncDirectory();
                }
                count++;
            }
        }
        return count;
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 1 || Integer.parseInt(args[0]) < 1)
            throw new IllegalArgumentException("Specify minimum age in days (at least 1)");
        long cutoff = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(Integer.parseInt(args[0]));
        System.out.println("Archived attempts: " + archive(new Journal(), cutoff));
    }
}
