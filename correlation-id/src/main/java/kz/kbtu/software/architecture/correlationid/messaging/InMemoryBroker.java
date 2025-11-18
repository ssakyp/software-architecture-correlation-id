package kz.kbtu.software.architecture.correlationid.messaging;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.function.Consumer;

public class InMemoryBroker {
    private final ExecutorService consumerPool;
    private final BlockingQueue<Message> requestQueue = new LinkedBlockingQueue<>();
    private final Map<String, Consumer<Message>> replyHandlers = new ConcurrentHashMap<>();

    public InMemoryBroker(int consumerThreads) {
        this.consumerPool = Executors.newFixedThreadPool(consumerThreads);
        startConsumers();
    }

    private void startConsumers() {
        consumerPool.submit(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    Message req = requestQueue.take();
                    consumerPool.submit(() -> processRequestAndReply(req));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private void processRequestAndReply(Message req) {
        try {
            long sleep = ThreadLocalRandom.current().nextLong(1, 20);
            TimeUnit.MILLISECONDS.sleep(sleep);
            Message reply = new Message(UUID.randomUUID().toString(), req.getId(), "reply-to:" + req.getPayload());
            Consumer<Message> handler = replyHandlers.get(req.getId());
            if (handler != null) {
                handler.accept(reply);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void sendRequest(Message request, Consumer<Message> replyHandler) {
        replyHandlers.put(request.getId(), replyHandler);
        requestQueue.add(request);
    }

    public void sendRequestWithoutHandler(Message request) {
        requestQueue.add(request);
    }

    public void sendReplyOutOfOrder(Message reply) {
        Consumer<Message> handler = replyHandlers.get(reply.getCorrelationId());
        if (handler != null) handler.accept(reply);
    }

    public void shutdown() {
        consumerPool.shutdownNow();
    }
}
