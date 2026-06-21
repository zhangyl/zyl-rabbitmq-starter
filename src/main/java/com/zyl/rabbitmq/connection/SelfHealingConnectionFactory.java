package com.zyl.rabbitmq.connection;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.circuit.ConnectionCircuitBreaker;
import com.zyl.rabbitmq.event.SelfHealingEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.context.SmartLifecycle;

import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;

/**
 * Enhanced {@link CachingConnectionFactory} with self-healing capabilities.
 *
 * Extends the standard Spring AMQP CachingConnectionFactory to add:
 * <ul>
 *   <li>Active health probing to detect zombie connections</li>
 *   <li>Circuit breaker to prevent recovery storms</li>
 *   <li>Exponential backoff with jitter for recovery attempts</li>
 *   <li>Connection lifecycle event publishing for monitoring</li>
 *   <li>SmartLifecycle for proper start/stop ordering</li>
 * </ul>
 */
public class SelfHealingConnectionFactory extends CachingConnectionFactory implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SelfHealingConnectionFactory.class);

    private final ConnectionRecoveryManager recoveryManager;
    private final ConnectionHealthMonitor healthMonitor;
    private final SelfHealingConnectionListener selfHealingConnectionListener;
    private final SelfHealingChannelListener selfHealingChannelListener;
    private final ConnectionCircuitBreaker circuitBreaker;
    private final ZylRabbitProperties.SelfHealingProperties selfHealingProps;
    private final ExecutorService executor;

    private volatile boolean running = false;

    public SelfHealingConnectionFactory(com.rabbitmq.client.ConnectionFactory rabbitConnectionFactory,
                                         ConnectionRecoveryManager recoveryManager,
                                         ConnectionHealthMonitor healthMonitor,
                                         ConnectionCircuitBreaker circuitBreaker,
                                         SelfHealingEventPublisher eventPublisher,
                                         ZylRabbitProperties.SelfHealingProperties selfHealingProps,
                                         ZylRabbitProperties.MonitoringProperties monitoringProps) {
        super(rabbitConnectionFactory);

        this.recoveryManager = recoveryManager;
        this.healthMonitor = healthMonitor;
        this.circuitBreaker = circuitBreaker;
        this.selfHealingProps = selfHealingProps;

        // Configure CachingConnectionFactory
        configureSelfHealing();

        // Create listeners
        this.selfHealingConnectionListener = new SelfHealingConnectionListener(recoveryManager, healthMonitor);
        this.selfHealingChannelListener = new SelfHealingChannelListener(recoveryManager, 5);

        // Register as Spring AMQP listeners
        addConnectionListener(selfHealingConnectionListener);
        addChannelListener(selfHealingChannelListener);

        // Wire the recovery manager to use this factory
        recoveryManager.setConnectionFactory(this::createConnectionSafely);

        // Create a dedicated executor for connection management
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "zyl-rabbitmq-conn-factory");
            t.setDaemon(true);
            return t;
        });
    }

    private void configureSelfHealing() {
        var conn = selfHealingProps.getConnection();

        // Disable client-side auto-recovery — we manage recovery at Spring AMQP level
        try {
            if (getRabbitConnectionFactory() != null) {
                getRabbitConnectionFactory().setAutomaticRecoveryEnabled(false);
            }
        } catch (Exception e) {
            log.debug("Could not disable client auto-recovery: {}", e.getMessage());
        }

        // Configure connection timeout
        if (conn.getConnectionTimeout() != null) {
            setConnectionTimeout((int) conn.getConnectionTimeout().toMillis());
        }

        // Configure heartbeat (takes int seconds in Spring AMQP 3.x)
        if (conn.getHeartbeatInterval() != null) {
            setRequestedHeartBeat((int) conn.getHeartbeatInterval().getSeconds());
        }
    }

    /**
     * Safely create a connection with circuit breaker check.
     */
    private Connection createConnectionSafely() {
        if (!circuitBreaker.allowsRequest()) {
            throw new org.springframework.amqp.AmqpException(
                    "Circuit breaker is OPEN, connection creation blocked");
        }
        try {
            Connection conn = super.createConnection();
            circuitBreaker.recordSuccess();
            return conn;
        } catch (Exception e) {
            circuitBreaker.recordFailure();
            recoveryManager.onConnectionFailure(e);
            throw e;
        }
    }

    // ================== SmartLifecycle ==================

    @Override
    public void start() {
        if (running) return;
        running = true;

        if (selfHealingProps.isEnabled()) {
            healthMonitor.start();
        }

        log.info("SelfHealingConnectionFactory started: healthProbe={}",
                selfHealingProps.getConnection().getHealthProbeInterval());
    }

    @Override
    public void stop() {
        log.info("SelfHealingConnectionFactory stopping...");
        running = false;
        healthMonitor.stop();
        executor.shutdown();
        cleanup();
        log.info("SelfHealingConnectionFactory stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE; // Shut down last
    }

    /**
     * Clean up resources. Note: cannot override destroy() because it's final in parent.
     */
    public void cleanup() {
        executor.shutdownNow();
        // Call parent's destroy
        try {
            super.destroy();
        } catch (Exception e) {
            log.debug("Error during cleanup destroy: {}", e.getMessage());
        }
    }

    // ================== Getters ==================

    public ConnectionRecoveryManager getRecoveryManager() {
        return recoveryManager;
    }

    public ConnectionHealthMonitor getHealthMonitor() {
        return healthMonitor;
    }

    public ConnectionCircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public SelfHealingConnectionListener getSelfHealingConnectionListener() {
        return selfHealingConnectionListener;
    }

    public boolean isConnectionHealthy() {
        return recoveryManager.isHealthy();
    }

    public String getHealthSummary() {
        return String.format(
                "state=%s, circuit=%s, failures=%d, totalRecoveries=%d, monitoredConnections=%d",
                recoveryManager.getRecoveryState().getCurrentState(),
                circuitBreaker.getState(),
                circuitBreaker.getConsecutiveFailures(),
                recoveryManager.getRecoveryState().getTotalRecoveries(),
                healthMonitor.getMonitoredConnectionCount()
        );
    }
}
