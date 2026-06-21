package com.zyl.rabbitmq.health;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.circuit.ConnectionCircuitBreaker;
import com.zyl.rabbitmq.connection.SelfHealingConnectionFactory;
import com.zyl.rabbitmq.consumer.ConsumerHealthTracker;
import com.zyl.rabbitmq.consumer.ConsumerStateSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

import java.util.Map;

/**
 * Actuator health indicator for RabbitMQ with self-healing status.
 *
 * Reports:
 * <ul>
 *   <li>Connection state (Health/Degraded/Recovering/Failed)</li>
 *   <li>Circuit breaker state (Closed/Open/HalfOpen)</li>
 *   <li>Consumer health (active, stuck counts)</li>
 *   <li>Recovery statistics (total recoveries, recovery attempts)</li>
 * </ul>
 */
public class ZylRabbitHealthIndicator implements HealthIndicator {

    private static final Logger log = LoggerFactory.getLogger(ZylRabbitHealthIndicator.class);

    private final SelfHealingConnectionFactory connectionFactory;
    private final ConsumerHealthTracker consumerHealthTracker;
    private final ConnectionCircuitBreaker circuitBreaker;
    private final ZylRabbitProperties.HealthCheckProperties props;

    public ZylRabbitHealthIndicator(SelfHealingConnectionFactory connectionFactory,
                                     ConsumerHealthTracker consumerHealthTracker,
                                     ConnectionCircuitBreaker circuitBreaker,
                                     ZylRabbitProperties.HealthCheckProperties props) {
        this.connectionFactory = connectionFactory;
        this.consumerHealthTracker = consumerHealthTracker;
        this.circuitBreaker = circuitBreaker;
        this.props = props;
    }

    @Override
    public Health health() {
        Health.Builder builder = new Health.Builder();

        boolean connectionOk = true;
        boolean consumersOk = true;

        if (props.isCheckConnections()) {
            connectionOk = checkConnection(builder);
        }

        if (props.isCheckConsumers() && consumerHealthTracker != null) {
            consumersOk = checkConsumers(builder);
        }

        // Add self-healing info
        addSelfHealingInfo(builder);

        if (connectionOk && consumersOk) {
            return builder.up().build();
        } else {
            return builder.down().build();
        }
    }

    private boolean checkConnection(Health.Builder builder) {
        try {
            var recoveryState = connectionFactory.getRecoveryManager().getRecoveryState();
            builder.withDetail("connection.state", recoveryState.getCurrentState().name());
            builder.withDetail("circuit.state", circuitBreaker.getState().name());
            builder.withDetail("circuit.failures", circuitBreaker.getConsecutiveFailures());

            // Active probe: try to create a connection
            try {
                var conn = connectionFactory.createConnection();
                try {
                    boolean open = conn.isOpen();
                    builder.withDetail("connection.isOpen", open);
                    if (!open) {
                        builder.withDetail("connection.error", "Connection is not open");
                        return false;
                    }
                } finally {
                    conn.close();
                }
            } catch (Exception e) {
                builder.withDetail("connection.error", e.getClass().getSimpleName() + ": " + e.getMessage());
                return false;
            }

            return true;
        } catch (Exception e) {
            log.debug("Health check connection assessment failed: {}", e.getMessage());
            builder.withDetail("connection.checkError", e.getMessage());
            return false;
        }
    }

    private boolean checkConsumers(Health.Builder builder) {
        try {
            Map<String, ConsumerStateSnapshot> snapshots = consumerHealthTracker.getAllSnapshots();

            long activeCount = snapshots.values().stream()
                    .filter(ConsumerStateSnapshot::isActive).count();
            long stuckCount = snapshots.values().stream()
                    .filter(s -> s.getIdleDurationMs() > 300_000) // 5 min threshold
                    .count();

            builder.withDetail("consumers.total", snapshots.size());
            builder.withDetail("consumers.active", activeCount);
            builder.withDetail("consumers.stuck", stuckCount);

            if (props.isIncludeDetails()) {
                builder.withDetail("consumers.details",
                        snapshots.values().stream()
                                .map(s -> Map.of(
                                        "listenerId", s.getListenerId(),
                                        "queueNames", s.getQueueNames() != null ? s.getQueueNames() : "unknown",
                                        "active", s.isActive(),
                                        "idleMs", s.getIdleDurationMs(),
                                        "stuckCount", s.getStuckCount(),
                                        "messageCount", s.getMessageCount(),
                                        "errorCount", s.getErrorCount()
                                ))
                                .toList());
            }

            return stuckCount == 0;
        } catch (Exception e) {
            log.debug("Health check consumers assessment failed: {}", e.getMessage());
            builder.withDetail("consumers.checkError", e.getMessage());
            return true; // Don't fail health check if consumer check errors
        }
    }

    private void addSelfHealingInfo(Health.Builder builder) {
        try {
            var recoveryState = connectionFactory.getRecoveryManager().getRecoveryState();
            builder.withDetail("selfHealing.totalRecoveries", recoveryState.getTotalRecoveries());
            builder.withDetail("selfHealing.recoveryAttempts", recoveryState.getRecoveryAttempts());
            builder.withDetail("selfHealing.healthMonitor.connections",
                    connectionFactory.getHealthMonitor().getMonitoredConnectionCount());
        } catch (Exception e) {
            log.trace("Could not add self-healing details: {}", e.getMessage());
        }
    }
}
