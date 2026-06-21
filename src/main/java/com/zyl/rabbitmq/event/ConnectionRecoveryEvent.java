package com.zyl.rabbitmq.event;

import org.springframework.context.ApplicationEvent;

import java.time.Instant;

/**
 * Event published when a connection recovery occurs, succeeds, or fails.
 * Can be listened to by applications for monitoring/alerting.
 */
public class ConnectionRecoveryEvent extends ApplicationEvent {

    private final String connectionName;
    private final String recoveryPhase; // "STARTED", "SUCCEEDED", "FAILED", "CIRCUIT_STATE_CHANGE"
    private final int attemptNumber;
    private final Instant occurredAt;
    private final long durationMs;
    private final String failureReason;

    private ConnectionRecoveryEvent(Builder builder) {
        super(builder.source);
        this.connectionName = builder.connectionName;
        this.recoveryPhase = builder.recoveryPhase;
        this.attemptNumber = builder.attemptNumber;
        this.occurredAt = builder.timestamp != null ? builder.timestamp : Instant.now();
        this.durationMs = builder.durationMs;
        this.failureReason = builder.failureReason;
    }

    public String getConnectionName() {
        return connectionName;
    }

    public String getRecoveryPhase() {
        return recoveryPhase;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public long getDurationMs() {
        return durationMs;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public boolean isSuccess() {
        return "SUCCEEDED".equals(recoveryPhase);
    }

    public boolean isFailure() {
        return "FAILED".equals(recoveryPhase);
    }

    @Override
    public String toString() {
        return "ConnectionRecoveryEvent{" +
                "connection='" + connectionName + '\'' +
                ", phase=" + recoveryPhase +
                ", attempt=" + attemptNumber +
                ", durationMs=" + durationMs +
                (failureReason != null ? ", reason='" + failureReason + '\'' : "") +
                '}';
    }

    public static Builder builder(Object source) {
        return new Builder().source(source);
    }

    public static class Builder {
        private Object source;
        private String connectionName;
        private String recoveryPhase;
        private int attemptNumber;
        private Instant timestamp;
        private long durationMs;
        private String failureReason;

        public Builder source(Object source) {
            this.source = source;
            return this;
        }

        public Builder connectionName(String connectionName) {
            this.connectionName = connectionName;
            return this;
        }

        public Builder recoveryPhase(String recoveryPhase) {
            this.recoveryPhase = recoveryPhase;
            return this;
        }

        public Builder attemptNumber(int attemptNumber) {
            this.attemptNumber = attemptNumber;
            return this;
        }

        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder durationMs(long durationMs) {
            this.durationMs = durationMs;
            return this;
        }

        public Builder failureReason(String failureReason) {
            this.failureReason = failureReason;
            return this;
        }

        public ConnectionRecoveryEvent build() {
            return new ConnectionRecoveryEvent(this);
        }
    }
}
