package com.zyl.rabbitmq.connection;

import com.rabbitmq.client.Channel;
import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.event.SelfHealingEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.Connection;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Actively probes connections to detect zombie connections.
 *
 * A zombie connection appears open at the TCP level (connection.isOpen() returns true),
 * but the broker has silently dropped it (firewall timeout, load balancer issue, split-brain).
 * This monitor detects such connections by performing actual AMQP operations.
 */
public class ConnectionHealthMonitor {

    private static final Logger log = LoggerFactory.getLogger(ConnectionHealthMonitor.class);

    private final ConnectionRecoveryManager recoveryManager;
    private final SelfHealingEventPublisher eventPublisher;
    private final Duration healthProbeInterval;
    private final Duration zombieDetectionTimeout;

    private final ScheduledExecutorService scheduler;
    private final Map<String, ProbeState> probeStates = new ConcurrentHashMap<>();
    private volatile boolean running = false;

    public ConnectionHealthMonitor(ConnectionRecoveryManager recoveryManager,
                                    SelfHealingEventPublisher eventPublisher,
                                    ZylRabbitProperties.ConnectionRecoveryProperties props) {
        this.recoveryManager = recoveryManager;
        this.eventPublisher = eventPublisher;
        this.healthProbeInterval = props.getHealthProbeInterval();
        this.zombieDetectionTimeout = props.getZombieDetectionTimeout();

        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "zyl-rabbitmq-health");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Register a Spring AMQP connection for health monitoring.
     */
    public void registerConnection(Connection connection) {
        if (connection == null) return;
        String name = extractName(connection);
        probeStates.put(name, new ProbeState(connection));
        log.debug("Health monitor registered connection: {}", name);
    }

    /**
     * Unregister a connection from health monitoring.
     */
    public void unregisterConnection(Connection connection) {
        if (connection == null) return;
        String name = extractName(connection);
        probeStates.remove(name);
        log.debug("Health monitor unregistered connection: {}", name);
    }

    /**
     * Start the health monitoring scheduler.
     */
    public void start() {
        if (running) return;
        running = true;
        scheduler.scheduleWithFixedDelay(
                this::probeAllConnections,
                healthProbeInterval.toMillis(),
                healthProbeInterval.toMillis(),
                TimeUnit.MILLISECONDS);
        log.info("ConnectionHealthMonitor started (interval: {}ms)", healthProbeInterval.toMillis());
    }

    /**
     * Stop the health monitoring scheduler.
     */
    public void stop() {
        running = false;
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        probeStates.clear();
        log.info("ConnectionHealthMonitor stopped");
    }

    private void probeAllConnections() {
        if (!running) return;

        for (Map.Entry<String, ProbeState> entry : probeStates.entrySet()) {
            String name = entry.getKey();
            ProbeState state = entry.getValue();
            try {
                probeConnection(name, state);
            } catch (Exception e) {
                log.debug("Error probing connection {}: {}", name, e.getMessage());
            }
        }
    }

    private void probeConnection(String name, ProbeState state) {
        Connection connection = state.connection;

        // Check if the connection reports itself as open first
        if (connection == null || !connection.isOpen()) {
            return;
        }

        // Active probe: create a temporary channel through Spring AMQP Connection
        Instant start = Instant.now();
        try {
            // Use the underlying com.rabbitmq.client.Connection for channel creation
            com.rabbitmq.client.Connection delegate = connection.getDelegate();
            if (delegate == null) {
                recordProbeFailure(name, state, "No delegate connection available");
                return;
            }

            Channel testChannel = delegate.createChannel();
            try {
                if (testChannel.isOpen()) {
                    long latencyMs = Duration.between(start, Instant.now()).toMillis();
                    state.lastSuccessfulProbe = Instant.now();
                    state.consecutiveFailures = 0;
                    state.latencyMs = latencyMs;

                    if (latencyMs > 1000) {
                        log.debug("Slow connection probe: {} ({}ms)", name, latencyMs);
                    }
                } else {
                    recordProbeFailure(name, state, "channel not open after creation");
                    return;
                }
            } finally {
                try {
                    testChannel.close();
                } catch (Exception e) {
                    log.trace("Error closing test channel: {}", e.getMessage());
                }
            }
        } catch (Exception e) {
            recordProbeFailure(name, state, e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    private void recordProbeFailure(String name, ProbeState state, String reason) {
        state.consecutiveFailures++;

        Duration sinceLastSuccess = state.lastSuccessfulProbe != null
                ? Duration.between(state.lastSuccessfulProbe, Instant.now())
                : Duration.ofMillis(0);

        if (sinceLastSuccess.compareTo(zombieDetectionTimeout) > 0
                || state.consecutiveFailures >= 3) {
            log.warn("Zombie connection detected: {} (failures: {}, sinceLastSuccess: {}ms, reason: {})",
                    name, state.consecutiveFailures, sinceLastSuccess.toMillis(), reason);
            recoveryManager.onZombieDetected(state.connection, reason);
            state.consecutiveFailures = 0;
        } else {
            log.debug("Connection probe failed: {} (failure {}/3, reason: {})",
                    name, state.consecutiveFailures, reason);
        }
    }

    private String extractName(Connection connection) {
        try {
            return connection.toString();
        } catch (Exception e) {
            return "unknown";
        }
    }

    /**
     * Internal state for each monitored connection.
     */
    private static class ProbeState {
        final Connection connection;
        Instant lastSuccessfulProbe = Instant.now();
        int consecutiveFailures = 0;
        long latencyMs = 0;

        ProbeState(Connection connection) {
            this.connection = connection;
        }
    }

    public int getMonitoredConnectionCount() {
        return probeStates.size();
    }

    public boolean isRunning() {
        return running;
    }
}
