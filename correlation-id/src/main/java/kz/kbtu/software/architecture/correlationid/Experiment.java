package kz.kbtu.software.architecture.correlationid;

import kz.kbtu.software.architecture.correlationid.messaging.InMemoryBroker;
import kz.kbtu.software.architecture.correlationid.messaging.Message;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;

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
                Message payload = new Message(reqId, null, "payload");

                broker.sendRequest(payload, (reply) -> {
                    correlationTable.put(reqId, reply.getCorrelationId());
                    latch.countDown();
                });
            });
        }

        if (injectFault) {
            sendPool.submit(() -> {
                try {
                    TimeUnit.MILLISECONDS.sleep(50);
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

        boolean all = latch.await(30, TimeUnit.SECONDS);
        sendPool.shutdownNow();
        return correlationTable;
    }
}
