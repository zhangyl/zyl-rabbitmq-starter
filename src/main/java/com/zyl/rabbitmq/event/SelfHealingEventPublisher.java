package com.zyl.rabbitmq.event;

import com.zyl.rabbitmq.circuit.CircuitState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Instant;

/**
 * Publishes self-healing related application events.
 * Centralizes event creation and publishing logic.
 */
public class SelfHealingEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(SelfHealingEventPublisher.class);

    private final ApplicationEventPublisher applicationEventPublisher;
    private final boolean logRecoveryEvents;

    public SelfHealingEventPublisher(ApplicationEventPublisher applicationEventPublisher,
                                      boolean logRecoveryEvents) {
        this.applicationEventPublisher = applicationEventPublisher;
        this.logRecoveryEvents = logRecoveryEvents;
    }

    public void publishRecoveryStarted(String connectionName, int attemptNumber) {
        ConnectionRecoveryEvent event = ConnectionRecoveryEvent.builder(this)
                .connectionName(connectionName)
                .recoveryPhase("STARTED")
                .attemptNumber(attemptNumber)
                .build();
        publish(event);
        if (logRecoveryEvents) {
            log.info("Connection recovery started: connection={}, attempt={}", connectionName, attemptNumber);
        }
    }

    public void publishRecoverySuccess(String connectionName, int attemptNumber, long durationMs) {
        ConnectionRecoveryEvent event = ConnectionRecoveryEvent.builder(this)
                .connectionName(connectionName)
                .recoveryPhase("SUCCEEDED")
                .attemptNumber(attemptNumber)
                .durationMs(durationMs)
                .build();
        publish(event);
        if (logRecoveryEvents) {
            log.info("Connection recovery succeeded: connection={}, attempt={}, duration={}ms",
                    connectionName, attemptNumber, durationMs);
        }
    }

    public void publishRecoveryFailure(String connectionName, int attemptNumber,
                                        String reason, long durationMs) {
        ConnectionRecoveryEvent event = ConnectionRecoveryEvent.builder(this)
                .connectionName(connectionName)
                .recoveryPhase("FAILED")
                .attemptNumber(attemptNumber)
                .failureReason(reason)
                .durationMs(durationMs)
                .build();
        publish(event);
        if (logRecoveryEvents) {
            log.warn("Connection recovery failed: connection={}, attempt={}, reason={}, duration={}ms",
                    connectionName, attemptNumber, reason, durationMs);
        }
    }

    public void publishZombieDetected(String connectionName) {
        ConnectionRecoveryEvent event = ConnectionRecoveryEvent.builder(this)
                .connectionName(connectionName)
                .recoveryPhase("ZOMBIE_DETECTED")
                .build();
        publish(event);
        log.warn("Zombie connection detected: {}", connectionName);
    }

    public void publishCircuitStateChange(CircuitState oldState, CircuitState newState, int failures) {
        ConnectionRecoveryEvent event = ConnectionRecoveryEvent.builder(this)
                .recoveryPhase("CIRCUIT_STATE_CHANGE")
                .failureReason(oldState + " -> " + newState)
                .attemptNumber(failures)
                .build();
        publish(event);
    }

    public void publishConsumerStuck(String listenerId, String consumerTag,
                                      String queueNames, long stuckDurationMs,
                                      Instant lastActivity) {
        ConsumerStuckEvent event = new ConsumerStuckEvent(this, listenerId, consumerTag,
                queueNames, stuckDurationMs, lastActivity);
        publish(event);
        log.warn("Stuck consumer detected: listenerId={}, consumerTag={}, queues={}, stuckDuration={}ms",
                listenerId, consumerTag, queueNames, stuckDurationMs);
    }

    private void publish(Object event) {
        try {
            applicationEventPublisher.publishEvent(event);
        } catch (Exception e) {
            log.debug("Failed to publish event: {}", e.getMessage());
        }
    }
}
