package com.zyl.rabbitmq.event;

import org.springframework.context.ApplicationEvent;

import java.time.Instant;

/**
 * Event published when a consumer is detected as stuck (no activity for too long).
 */
public class ConsumerStuckEvent extends ApplicationEvent {

    private final String listenerId;
    private final String consumerTag;
    private final String queueNames;
    private final long stuckDurationMs;
    private final Instant lastActivity;
    private final Instant detectedAt;

    public ConsumerStuckEvent(Object source, String listenerId, String consumerTag,
                               String queueNames, long stuckDurationMs, Instant lastActivity) {
        super(source);
        this.listenerId = listenerId;
        this.consumerTag = consumerTag;
        this.queueNames = queueNames;
        this.stuckDurationMs = stuckDurationMs;
        this.lastActivity = lastActivity;
        this.detectedAt = Instant.now();
    }

    public String getListenerId() {
        return listenerId;
    }

    public String getConsumerTag() {
        return consumerTag;
    }

    public String getQueueNames() {
        return queueNames;
    }

    public long getStuckDurationMs() {
        return stuckDurationMs;
    }

    public Instant getLastActivity() {
        return lastActivity;
    }

    public Instant getDetectedAt() {
        return detectedAt;
    }

    @Override
    public String toString() {
        return "ConsumerStuckEvent{" +
                "listenerId='" + listenerId + '\'' +
                ", consumerTag='" + consumerTag + '\'' +
                ", queueNames='" + queueNames + '\'' +
                ", stuckDurationMs=" + stuckDurationMs +
                ", lastActivity=" + lastActivity +
                '}';
    }
}
