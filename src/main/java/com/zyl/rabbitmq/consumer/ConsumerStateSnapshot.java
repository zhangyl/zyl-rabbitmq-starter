package com.zyl.rabbitmq.consumer;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Immutable snapshot of a consumer's health state.
 * Used by {@link ConsumerHealthTracker} and {@link com.zyl.rabbitmq.consumer.StuckConsumerDetector}.
 */
public class ConsumerStateSnapshot {

    private final String listenerId;
    private final String consumerTag;
    private final String queueNames;
    private final String connectionName;
    private final long lastActivityTimestamp;
    private final long messageCount;
    private final long errorCount;
    private final int stuckCount;
    private final boolean active;
    private final double avgProcessingTimeMs;

    private ConsumerStateSnapshot(Builder builder) {
        this.listenerId = builder.listenerId;
        this.consumerTag = builder.consumerTag;
        this.queueNames = builder.queueNames;
        this.connectionName = builder.connectionName;
        this.lastActivityTimestamp = builder.lastActivityTimestamp;
        this.messageCount = builder.messageCount;
        this.errorCount = builder.errorCount;
        this.stuckCount = builder.stuckCount;
        this.active = builder.active;
        this.avgProcessingTimeMs = builder.avgProcessingTimeMs;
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

    public String getConnectionName() {
        return connectionName;
    }

    public long getLastActivityTimestamp() {
        return lastActivityTimestamp;
    }

    public Instant getLastActivityInstant() {
        return Instant.ofEpochMilli(lastActivityTimestamp);
    }

    public long getMessageCount() {
        return messageCount;
    }

    public long getErrorCount() {
        return errorCount;
    }

    public int getStuckCount() {
        return stuckCount;
    }

    public boolean isActive() {
        return active;
    }

    public double getAvgProcessingTimeMs() {
        return avgProcessingTimeMs;
    }

    public long getIdleDurationMs() {
        return System.currentTimeMillis() - lastActivityTimestamp;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public String toString() {
        return "ConsumerStateSnapshot{" +
                "listenerId='" + listenerId + '\'' +
                ", consumerTag='" + consumerTag + '\'' +
                ", queueNames='" + queueNames + '\'' +
                ", lastActivity=" + getLastActivityInstant() +
                ", msgCount=" + messageCount +
                ", errCount=" + errorCount +
                ", stuckCount=" + stuckCount +
                ", active=" + active +
                '}';
    }

    public static class Builder {
        private String listenerId;
        private String consumerTag;
        private String queueNames;
        private String connectionName;
        private long lastActivityTimestamp = System.currentTimeMillis();
        private long messageCount;
        private long errorCount;
        private int stuckCount;
        private boolean active = true;
        private double avgProcessingTimeMs;

        public Builder listenerId(String listenerId) {
            this.listenerId = listenerId;
            return this;
        }

        public Builder consumerTag(String consumerTag) {
            this.consumerTag = consumerTag;
            return this;
        }

        public Builder queueNames(String queueNames) {
            this.queueNames = queueNames;
            return this;
        }

        public Builder connectionName(String connectionName) {
            this.connectionName = connectionName;
            return this;
        }

        public Builder lastActivityTimestamp(long lastActivityTimestamp) {
            this.lastActivityTimestamp = lastActivityTimestamp;
            return this;
        }

        public Builder messageCount(long messageCount) {
            this.messageCount = messageCount;
            return this;
        }

        public Builder errorCount(long errorCount) {
            this.errorCount = errorCount;
            return this;
        }

        public Builder stuckCount(int stuckCount) {
            this.stuckCount = stuckCount;
            return this;
        }

        public Builder active(boolean active) {
            this.active = active;
            return this;
        }

        public Builder avgProcessingTimeMs(double avgProcessingTimeMs) {
            this.avgProcessingTimeMs = avgProcessingTimeMs;
            return this;
        }

        public ConsumerStateSnapshot build() {
            return new ConsumerStateSnapshot(this);
        }
    }
}
