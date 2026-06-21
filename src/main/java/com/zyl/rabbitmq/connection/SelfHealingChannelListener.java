package com.zyl.rabbitmq.connection;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.ChannelListener;
import org.springframework.amqp.rabbit.connection.Connection;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Listens for channel lifecycle events via Spring AMQP's {@link ChannelListener}.
 *
 * Accumulates channel failure counts per connection. When the failure count
 * exceeds a threshold on a single connection, the connection is suspected
 * as zombie and the health monitor is notified.
 */
public class SelfHealingChannelListener implements ChannelListener {

    private static final Logger log = LoggerFactory.getLogger(SelfHealingChannelListener.class);

    private final ConnectionRecoveryManager recoveryManager;
    private final int channelFailureThresholdPerConnection;

    /** Maps connection name → channel failure count. */
    private final Map<String, AtomicInteger> channelFailuresPerConnection = new ConcurrentHashMap<>();

    public SelfHealingChannelListener(ConnectionRecoveryManager recoveryManager,
                                       int channelFailureThresholdPerConnection) {
        this.recoveryManager = recoveryManager;
        this.channelFailureThresholdPerConnection = channelFailureThresholdPerConnection;
    }

    @Override
    public void onCreate(com.rabbitmq.client.Channel channel, boolean transactional) {
        log.debug("Channel created: channel={}, transactional={}",
                channel.getChannelNumber(), transactional);
    }

    @Override
    public void onShutDown(com.rabbitmq.client.ShutdownSignalException cause) {
        if (cause == null) return;

        com.rabbitmq.client.Channel channel = null;
        if (cause.getReference() instanceof com.rabbitmq.client.Channel) {
            channel = (com.rabbitmq.client.Channel) cause.getReference();
        }

        if (cause.isInitiatedByApplication()) {
            log.debug("Channel closed by application: channel={}",
                    channel != null ? channel.getChannelNumber() : "unknown");
            return;
        }

        if (cause.isHardError()) {
            // Hard error on channel means connection-level issue
            log.warn("Hard error on channel: {}", cause.getMessage());
            if (channel != null && channel.getConnection() != null) {
                String connName = channel.getConnection().toString();
                recordFailure(connName);
            }
            return;
        }

        // Soft error: channel-level issue
        if (channel != null) {
            log.warn("Channel shutdown: channel={}, reason={}",
                    channel.getChannelNumber(), cause.getMessage());
            if (channel.getConnection() != null) {
                String connName = extractConnectionName(channel);
                int failures = recordFailure(connName);
                if (failures >= channelFailureThresholdPerConnection) {
                    log.warn("Channel failure threshold exceeded on connection {}: {} failures, marking as zombie",
                            connName, failures);
                    recoveryManager.onChannelFailure(connName,
                            "Channel failure threshold exceeded: " + failures + " failures");
                }
            }
        }
    }

    private int recordFailure(String connectionName) {
        AtomicInteger counter = channelFailuresPerConnection
                .computeIfAbsent(connectionName, k -> new AtomicInteger(0));
        return counter.incrementAndGet();
    }

    /**
     * Reset failure count for a specific connection.
     */
    public void resetFailures(String connectionName) {
        AtomicInteger counter = channelFailuresPerConnection.get(connectionName);
        if (counter != null) {
            counter.set(0);
        }
    }

    /**
     * Remove tracking for a connection.
     */
    public void removeConnection(String connectionName) {
        channelFailuresPerConnection.remove(connectionName);
    }

    private String extractConnectionName(com.rabbitmq.client.Channel channel) {
        try {
            return channel.getConnection() != null ? channel.getConnection().toString() : "unknown";
        } catch (Exception e) {
            return "unknown";
        }
    }
}
