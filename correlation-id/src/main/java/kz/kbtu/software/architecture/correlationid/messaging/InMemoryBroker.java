package kz.kbtu.software.architecture.correlationid.messaging;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.function.Consumer;

/**
 * Minimal in-memory broker that supports sending requests and delivering replies to response handlers.
 * It's intentionally simple: producers submit requests, a worker (consumer) processes and emits replies.
 */
public class InMemoryBroker {
    private final ExecutorService consumerPool;
    private final BlockingQueue<Message> requestQueue = new LinkedBlockingQueue<>();
    private final Map<String, Consumer<Message>> replyHandlers = new ConcurrentHashMap<>();

    public InMemoryBroker(int consumerThreads) {
        this.consumerPool = Executors.newFixedThreadPool(consumerThreads);
        startConsumers();
    }

    private void startConsumers() {
        // start a single dispatcher thread that pulls requests and processes them asynchronously
        consumerPool.submit(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    Message req = requestQueue.take();
                    // simulate processing time, then send a reply
                    consumerPool.submit(() -> processRequestAndReply(req));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private void processRequestAndReply(Message req) {
        try {
            // simulate variable processing time
            long sleep = ThreadLocalRandom.current().nextLong(1, 20);
            TimeUnit.MILLISECONDS.sleep(sleep);
            // create reply message: new id, correlationId = original request id
            Message reply = new Message(UUID.randomUUID().toString(), req.getId(), "reply-to:" + req.getPayload());
            // deliver reply to registered handler by correlation id
            Consumer<Message> handler = replyHandlers.get(req.getId());
            if (handler != null) {
                handler.accept(reply);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void sendRequest(Message request, Consumer<Message> replyHandler) {
        // register reply handler before queuing request to avoid races
        replyHandlers.put(request.getId(), replyHandler);
        requestQueue.add(request);
    }

    public void sendRequestWithoutHandler(Message request) {
        requestQueue.add(request);
    }

    public void sendReplyOutOfOrder(Message reply) {
        // direct deliver ignoring correlation registration (used for fault injection)
        Consumer<Message> handler = replyHandlers.get(reply.getCorrelationId());
        if (handler != null) handler.accept(reply);
    }

    public void shutdown() {
        consumerPool.shutdownNow();
    }
}

