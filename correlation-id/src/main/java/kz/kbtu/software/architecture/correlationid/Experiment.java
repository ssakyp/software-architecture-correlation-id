package kz.kbtu.software.architecture.correlationid;

import kz.kbtu.software.architecture.correlationid.messaging.InMemoryBroker;
import kz.kbtu.software.architecture.correlationid.messaging.Message;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;

/**
 * Runs the request-reply experiment: sends parallel requests and verifies replies match by correlation id.
 */
public class Experiment {
    private final InMemoryBroker broker;

    public Experiment(InMemoryBroker broker) {
        this.broker = broker;
    }

    public Map<String, String> run(int requests, int parallelism, boolean injectFault) throws InterruptedException {
        ConcurrentMap<String, String> correlationTable = new ConcurrentHashMap<>();
        CountDownLatch latch = new CountDownLatch(requests);
        ExecutorService sendPool = Executors.newFixedThreadPool(parallelism);

        for (int i = 0; i < requests; i++) {
            sendPool.submit(() -> {
                String reqId = UUID.randomUUID().toString();
                Message req = new Message(reqId, null, "payload");

                broker.sendRequest(req, (reply) -> {
                    // verify reply correlation id equals original request id
                    correlationTable.put(reqId, reply.getCorrelationId());
                    latch.countDown();
                });

                // optional fault injection: after queuing all, we may send out-of-order replies manually
            });
        }

        // fault injection: if requested, after a short delay send some out-of-order replies
        if (injectFault) {
            // schedule a task to send mismatched replies for 5% of requests
            sendPool.submit(() -> {
                try {
                    TimeUnit.MILLISECONDS.sleep(50);
                    // craft an out-of-order reply for a random previous id
                    // We'll take a snapshot of keys in correlationTable (may be empty yet)
                    // but we can also generate a fake correlation id and deliver it
                    for (int j = 0; j < Math.max(1, requests / 20); j++) {
                        String fakeCorrelation = UUID.randomUUID().toString();
                        Message fakeReply = new Message(UUID.randomUUID().toString(), fakeCorrelation, "faulty");
                        broker.sendReplyOutOfOrder(fakeReply);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        // wait for replies (with timeout to avoid hanging)
        boolean all = latch.await(30, TimeUnit.SECONDS);
        sendPool.shutdownNow();
        if (!all) {
            // fill missing with nulls
            // No-op: some entries missing indicate failures
        }
        return correlationTable;
    }
}

