package com.zyl.rabbitmq.circuit;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.event.ConnectionRecoveryEvent;
import com.zyl.rabbitmq.event.SelfHealingEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Circuit breaker for connection attempts.
 *
 * Prevents recovery storms by blocking connection attempts when too many
 * consecutive failures occur.
 *
 * <pre>
 * State machine:
 *   CLOSED → OPEN: consecutiveFailures >= failureThreshold
 *   OPEN → HALF_OPEN: halfOpenTimeout elapsed
 *   HALF_OPEN → CLOSED: successful probe within maxAttempts
 *   HALF_OPEN → OPEN: all halfOpenMaxAttempts fail
 *   OPEN → CLOSED (forced): waitDurationInOpenState elapsed
 * </pre>
 */
public class ConnectionCircuitBreaker {

    private static final Logger log = LoggerFactory.getLogger(ConnectionCircuitBreaker.class);

    private volatile CircuitState state = CircuitState.CLOSED;
    private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
    private final AtomicInteger halfOpenAttempts = new AtomicInteger(0);
    private final AtomicLong lastStateChangeTime = new AtomicLong(System.currentTimeMillis());

    private final ZylRabbitProperties.CircuitBreakerProperties props;
    private final SelfHealingEventPublisher eventPublisher;

    public ConnectionCircuitBreaker(ZylRabbitProperties.CircuitBreakerProperties props,
                                    SelfHealingEventPublisher eventPublisher) {
        this.props = props;
        this.eventPublisher = eventPublisher;
    }

    /**
     * Check if a connection attempt is allowed.
     * Must be called before any connection attempt.
     *
     * @return true if the attempt is allowed
     */
    public synchronized boolean allowsRequest() {
        if (!props.isEnabled()) {
            return true;
        }
        switch (state) {
            case CLOSED:
                return true;
            case OPEN: {
                long elapsed = System.currentTimeMillis() - lastStateChangeTime.get();
                if (elapsed >= props.getHalfOpenTimeout().toMillis()) {
                    transitionTo(CircuitState.HALF_OPEN);
                    halfOpenAttempts.set(0);
                    return true; // allow the first probe
                }
                if (elapsed >= props.getWaitDurationInOpenState().toMillis()) {
                    // Force transition to CLOSED after max open duration
                    transitionTo(CircuitState.CLOSED);
                    consecutiveFailures.set(0);
                    return true;
                }
                return false;
            }
            case HALF_OPEN: {
                // Allow up to halfOpenMaxAttempts in HALF_OPEN
                return halfOpenAttempts.get() < props.getHalfOpenMaxAttempts();
            }
            default:
                return false;
        }
    }

    /**
     * Record a successful connection attempt.
     */
    public synchronized void recordSuccess() {
        consecutiveFailures.set(0);
        if (state == CircuitState.HALF_OPEN) {
            transitionTo(CircuitState.CLOSED);
            halfOpenAttempts.set(0);
        }
    }

    /**
     * Record a failed connection attempt.
     */
    public synchronized void recordFailure() {
        int failures = consecutiveFailures.incrementAndGet();

        if (state == CircuitState.HALF_OPEN) {
            halfOpenAttempts.incrementAndGet();
            if (halfOpenAttempts.get() >= props.getHalfOpenMaxAttempts()) {
                transitionTo(CircuitState.OPEN);
            }
        } else if (state == CircuitState.CLOSED && failures >= props.getFailureThreshold()) {
            transitionTo(CircuitState.OPEN);
        }
    }

    /**
     * Force the circuit breaker to close (for external reset).
     */
    public synchronized void forceClose() {
        consecutiveFailures.set(0);
        halfOpenAttempts.set(0);
        transitionTo(CircuitState.CLOSED);
    }

    private void transitionTo(CircuitState newState) {
        if (this.state == newState) return;
        CircuitState oldState = this.state;
        this.state = newState;
        this.lastStateChangeTime.set(System.currentTimeMillis());

        log.info("Circuit breaker transition: {} → {} (failures: {})",
                oldState, newState, consecutiveFailures.get());

        if (eventPublisher != null) {
            try {
                eventPublisher.publishCircuitStateChange(oldState, newState, consecutiveFailures.get());
            } catch (Exception e) {
                log.debug("Failed to publish circuit state change event", e);
            }
        }
    }

    public CircuitState getState() {
        return state;
    }

    public int getConsecutiveFailures() {
        return consecutiveFailures.get();
    }

    public long getMillisInCurrentState() {
        return System.currentTimeMillis() - lastStateChangeTime.get();
    }

    @Override
    public String toString() {
        return "ConnectionCircuitBreaker{" +
                "state=" + state +
                ", failures=" + consecutiveFailures.get() +
                ", msInState=" + getMillisInCurrentState() +
                '}';
    }
}
