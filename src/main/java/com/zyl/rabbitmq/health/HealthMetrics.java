package com.zyl.rabbitmq.health;

import com.zyl.rabbitmq.circuit.ConnectionCircuitBreaker;
import com.zyl.rabbitmq.connection.ConnectionHealthMonitor;
import com.zyl.rabbitmq.connection.ConnectionRecoveryManager;
import com.zyl.rabbitmq.consumer.ConsumerHealthTracker;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Registers Micrometer metrics for self-healing monitoring.
 *
 * Metrics registered:
 * <ul>
 *   <li>{@code zyl.rabbitmq.connection.state} — gauge: current connection state (0=healthy, 1=other)</li>
 *   <li>{@code zyl.rabbitmq.consumers.active} — gauge: active consumer count</li>
 *   <li>{@code zyl.rabbitmq.consumers.stuck} — gauge: stuck consumer count</li>
 *   <li>{@code zyl.rabbitmq.circuit.state} — gauge: circuit state (0=CLOSED, 1=OPEN, 2=HALF_OPEN)</li>
 *   <li>{@code zyl.rabbitmq.recovery.total} — counter: total recovery events</li>
 *   <li>{@code zyl.rabbitmq.consumer.stuck.events} — counter: stuck consumer detections</li>
 * </ul>
 */
public class HealthMetrics {

    private static final Logger log = LoggerFactory.getLogger(HealthMetrics.class);

    private final MeterRegistry meterRegistry;
    private final ConnectionRecoveryManager recoveryManager;
    private final ConsumerHealthTracker healthTracker;
    private final ConnectionCircuitBreaker circuitBreaker;
    private final ConnectionHealthMonitor healthMonitor;

    private volatile boolean registered = false;

    public HealthMetrics(MeterRegistry meterRegistry,
                          ConnectionRecoveryManager recoveryManager,
                          ConsumerHealthTracker healthTracker,
                          ConnectionCircuitBreaker circuitBreaker,
                          ConnectionHealthMonitor healthMonitor) {
        this.meterRegistry = meterRegistry;
        this.recoveryManager = recoveryManager;
        this.healthTracker = healthTracker;
        this.circuitBreaker = circuitBreaker;
        this.healthMonitor = healthMonitor;
    }

    /**
     * Register all metrics with the meter registry.
     */
    public void register() {
        if (registered) return;
        registered = true;

        try {
            // Connection state gauge
            meterRegistry.gauge("zyl.rabbitmq.connection.state", this,
                    m -> recoveryManager.isHealthy() ? 0.0 : 1.0);

            // Consumer metrics
            meterRegistry.gauge("zyl.rabbitmq.consumers.active", this,
                    m -> (double) healthTracker.getConsumerCount());
            meterRegistry.gauge("zyl.rabbitmq.consumers.stuck", this,
                    m -> (double) countStuckConsumers());

            // Circuit breaker state
            meterRegistry.gauge("zyl.rabbitmq.circuit.state", this,
                    m -> circuitStateToValue(circuitBreaker.getState()));

            // Recovery attempt counter
            meterRegistry.gauge("zyl.rabbitmq.recovery.attempts", this,
                    m -> (double) recoveryManager.getRecoveryState().getRecoveryAttempts());

            // Health monitor connections
            meterRegistry.gauge("zyl.rabbitmq.health.connections", this,
                    m -> (double) healthMonitor.getMonitoredConnectionCount());

            log.info("Self-healing metrics registered");
        } catch (Exception e) {
            log.debug("Failed to register some metrics: {}", e.getMessage());
        }
    }

    private long countStuckConsumers() {
        return healthTracker.getAllSnapshots().values().stream()
                .filter(s -> s.getIdleDurationMs() > 300_000)
                .count();
    }

    private double circuitStateToValue(com.zyl.rabbitmq.circuit.CircuitState state) {
        return switch (state) {
            case CLOSED -> 0.0;
            case OPEN -> 1.0;
            case HALF_OPEN -> 2.0;
        };
    }
}
