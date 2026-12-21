import java.nio.file.*;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import com.fasterxml.jackson.databind.node.ObjectNode;

class JournalTest {
    public static void main(String[] args) throws Exception {
        Journal j = new Journal();
        if (Files.list(j.root).anyMatch(p -> !p.endsWith("lock"))) throw new AssertionError("Use empty test state");
        ObjectNode event = Journal.JSON.createObjectNode().put("tenantId","t").put("attemptId","a");
        String id = Journal.id(event);
        ObjectNode original = event.deepCopy().put("submissionDeadlineAt", "2099-01-01T00:00:00Z");
        if (j.claim(original) != 0) throw new AssertionError("First delivery");
        j.accept(original.deepCopy(), "DEMO", id, java.time.Instant.now(), 0);
        j.enqueue("t:r", event.put("observationSequence",1).toString(), 1);
        j.enqueue("t:r", event.put("observationSequence",2).put("observationKind","NATIVE_TERMINAL").toString(), 2);
        Path bad = j.root.resolve("bad.1.pending");
        Files.write(bad, new byte[]{'{'});
        MockProducer<String,String> kafka = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
        if (j.deliver(kafka,"test")) throw new AssertionError("Did not detect corruption");
        j.deliver(kafka,"test");
        if (kafka.history().size()!=2 || !Files.exists(bad) || !Files.exists(j.root.resolve(id+".2.sent")))
            throw new AssertionError("Healthy work stalled or bad record lost");
        for (int i=0;i<2;i++) {
            if (Journal.parse(kafka.history().get(i).value()).get("observationSequence").asInt()!=i+1)
                throw new AssertionError("Out of order");
        }
        if (ArchiveHistory.archive(j, Long.MAX_VALUE)!=1 || ArchiveHistory.archive(j,Long.MAX_VALUE)!=0
                || !j.hasClaim(id) || j.claim(original)!=202 || j.claim(original.put("changed", true))!=409)
            throw new AssertionError("Archive lost attempt identity");
        System.out.println("Journal delivery isolation and ordering passed");
    }
}
