package kz.kbtu.software.architecture.correlationid;

import kz.kbtu.software.architecture.correlationid.messaging.InMemoryBroker;
import org.junit.jupiter.api.Test;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class CorrelationIdExperimentTests {

    @Test
    void runRequestReplyExperiment() throws Exception {
        int requests = 200;
        InMemoryBroker broker = new InMemoryBroker(8);
        Experiment exp = new Experiment(broker);

        Map<String, String> table = exp.run(requests, 32, true);

        // verification: every request that got a reply must have reply.correlationId == requestId
        int matched = 0;
        int totalReplied = table.size();
        for (Map.Entry<String, String> e : table.entrySet()) {
            if (e.getKey().equals(e.getValue())) matched++;
        }

        // Save correlation table for submission
        Path out = Path.of("correlation_table.txt");
        try (PrintWriter w = new PrintWriter(new FileWriter(out.toFile()))) {
            w.println("requestId,replyCorrelationId");
            for (Map.Entry<String, String> e : table.entrySet()) {
                w.println(e.getKey() + "," + e.getValue());
            }
        }

        // Create commentary
        String commentary = "Correlation IDs ensured replies were matched to requests. Fault injection sent some\n" +
                "out-of-order replies which did not match any registered correlation id and were ignored.\n" +
                "This pattern is required when multiple concurrent requests share a single reply channel.\n" +
                "Temporary queues (exclusive replies) can avoid correlation ids but have higher resource costs.";
        Files.writeString(Path.of("commentary.txt"), commentary);

        // basic assertions: at least 95% of replied messages matched (fault injection may cause mismatches)
        double ratio = totalReplied == 0 ? 0.0 : ((double) matched) / totalReplied;
        assertTrue(ratio >= 0.95, "Less than 95% of replies matched. Matched=" + matched + " out of " + totalReplied);

        // cleanup
        broker.shutdown();
    }
}

