package kz.kbtu.software.architecture.correlationid;

import kz.kbtu.software.architecture.correlationid.messaging.InMemoryBroker;
import org.junit.jupiter.api.Test;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class CorrelationIdExperimentTests {

    @Test
    void runRequestReplyExperiment() throws Exception {
        int requests = 200;
        InMemoryBroker broker = new InMemoryBroker(8);
        Experiment experiment = new Experiment(broker);

        Map<String, String> table = experiment.run(requests, 32, true);

        int matched = 0;
        int totalReplied = table.size();
        for (Map.Entry<String, String> e : table.entrySet()) {
            if (e.getKey().equals(e.getValue())) matched++;
        }

        Path output = Path.of("correlation_table.txt");
        try (PrintWriter printWriter = new PrintWriter(new FileWriter(output.toFile()))) {
            printWriter.println("requestId,replyCorrelationId");
            for (Map.Entry<String, String> stringEntry : table.entrySet()) {
                printWriter.println(stringEntry.getKey() + "," + stringEntry.getValue());
            }
        }

        double ratio = totalReplied == 0 ? 0.0 : ((double) matched) / totalReplied;
        assertTrue(ratio >= 0.95, "Less than 95% of replies matched. Matched=" + matched + " output of " + totalReplied);

        broker.shutdown();
    }
}
