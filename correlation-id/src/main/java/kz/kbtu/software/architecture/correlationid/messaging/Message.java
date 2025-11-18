package kz.kbtu.software.architecture.correlationid.messaging;

public class Message {
    private final String id;
    private final String correlationId;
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
