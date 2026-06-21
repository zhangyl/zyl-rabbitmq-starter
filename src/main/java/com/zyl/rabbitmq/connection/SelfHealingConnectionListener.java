package com.zyl.rabbitmq.connection;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionListener;

import java.time.Instant;

/**
 * Listens for connection lifecycle events via Spring AMQP's {@link ConnectionListener}
 * and drives the self-healing state machine.
 *
 * This listener distinguishes between application-initiated and broker-initiated shutdowns:
 * - Application-initiated: normal shutdown, no recovery needed
 * - Broker-initiated: connection lost, recovery should be triggered
 */
public class SelfHealingConnectionListener implements ConnectionListener {

    private static final Logger log = LoggerFactory.getLogger(SelfHealingConnectionListener.class);

    private final ConnectionRecoveryManager recoveryManager;
    private final ConnectionHealthMonitor healthMonitor;
    private volatile Instant lastCreateTime;
    private volatile Instant lastCloseTime;

    public SelfHealingConnectionListener(ConnectionRecoveryManager recoveryManager,
                                          ConnectionHealthMonitor healthMonitor) {
        this.recoveryManager = recoveryManager;
        this.healthMonitor = healthMonitor;
    }

    @Override
    public void onCreate(Connection connection) {
        lastCreateTime = Instant.now();
        String connectionName = extractConnectionName(connection);
        log.info("Connection created: {} at {}", connectionName, lastCreateTime);
        recoveryManager.onConnectionCreated(connection);
        healthMonitor.registerConnection(connection);
    }

    @Override
    public void onClose(Connection connection) {
        lastCloseTime = Instant.now();
        String connectionName = extractConnectionName(connection);
        log.info("Connection closed: {}", connectionName);
        recoveryManager.onConnectionLost(connection, "Connection closed");
        healthMonitor.unregisterConnection(connection);
    }

    /**
     * Handle connection blocked events (resource alarms on the broker).
     */
    public void onBlocked(Connection connection) {
        String connectionName = extractConnectionName(connection);
        log.warn("Connection blocked (broker resource alarm): {}", connectionName);
    }

    /**
     * Handle connection unblocked events.
     */
    public void onUnblocked(Connection connection) {
        String connectionName = extractConnectionName(connection);
        log.info("Connection unblocked: {}", connectionName);
    }

    private String extractConnectionName(Connection connection) {
        if (connection == null) return "unknown";
        try {
            return connection.toString();
        } catch (Exception e) {
            return "unknown";
        }
    }

    public Instant getLastCreateTime() {
        return lastCreateTime;
    }

    public Instant getLastCloseTime() {
        return lastCloseTime;
    }
}
