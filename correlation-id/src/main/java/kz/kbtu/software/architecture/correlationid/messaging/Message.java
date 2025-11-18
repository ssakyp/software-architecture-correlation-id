package kz.kbtu.software.architecture.correlationid.messaging;

/**
 * Simple immutable message used in the in-memory request-reply experiment.
 */
public class Message {
    private final String id; // message id (for replies this is a reply id)
    private final String correlationId; // correlation id referencing original request
    private final String payload;

    public Message(String id, String correlationId, String payload) {
        this.id = id;
        this.correlationId = correlationId;
        this.payload = payload;
    }

    public String getId() {
        return id;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public String getPayload() {
        return payload;
    }

    @Override
    public String toString() {
        return "Message{id='" + id + "', correlationId='" + correlationId + "', payload='" + payload + "'}";
    }
}

