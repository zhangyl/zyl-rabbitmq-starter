package com.zyl.rabbitmq.consumer;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks health and activity of RabbitMQ message consumers.
 *
 * Maintains a concurrent map of consumer snapshots keyed by listener ID.
 * Updated by {@link com.zyl.rabbitmq.config.HealthTrackingMessageListenerAdapter}
 * on every message delivery.
 */
public class ConsumerHealthTracker {

    private final Map<String, ConsumerStateSnapshot.Builder> trackers = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> lastActivityMap = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> messageCountMap = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> errorCountMap = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> stuckCountMap = new ConcurrentHashMap<>();
    private final Map<String, String> connectionNameMap = new ConcurrentHashMap<>();

    /**
     * Register a consumer listener for tracking.
     */
    public void registerConsumer(String listenerId, String consumerTag, String queueNames,
                                  String connectionName) {
        ConsumerStateSnapshot.Builder builder = ConsumerStateSnapshot.builder()
                .listenerId(listenerId)
                .consumerTag(consumerTag)
                .queueNames(queueNames)
                .connectionName(connectionName)
                .lastActivityTimestamp(System.currentTimeMillis())
                .active(true);
        trackers.put(listenerId, builder);
        lastActivityMap.put(listenerId, new AtomicLong(System.currentTimeMillis()));
        messageCountMap.put(listenerId, new AtomicLong(0));
        errorCountMap.put(listenerId, new AtomicLong(0));
        stuckCountMap.put(listenerId, new AtomicInteger(0));
        connectionNameMap.put(listenerId, connectionName);
    }

    /**
     * Unregister a consumer.
     */
    public void unregisterConsumer(String listenerId) {
        trackers.remove(listenerId);
        lastActivityMap.remove(listenerId);
        messageCountMap.remove(listenerId);
        errorCountMap.remove(listenerId);
        stuckCountMap.remove(listenerId);
        connectionNameMap.remove(listenerId);
    }

    /**
     * Record consumer activity — called on every message delivery.
     */
    public void recordActivity(String listenerId) {
        AtomicLong lastActivity = lastActivityMap.get(listenerId);
        if (lastActivity != null) {
            lastActivity.set(System.currentTimeMillis());
        }
        AtomicLong msgCount = messageCountMap.get(listenerId);
        if (msgCount != null) {
            msgCount.incrementAndGet();
        }
    }

    /**
     * Record that message processing completed with timing info.
     */
    public void recordMessageProcessed(String listenerId, long processingTimeMs) {
        // Could track rolling average processing time
    }

    /**
     * Record an error for a consumer.
     */
    public void recordError(String listenerId) {
        AtomicLong errorCount = errorCountMap.get(listenerId);
        if (errorCount != null) {
            errorCount.incrementAndGet();
        }
    }

    /**
     * Increment the stuck count for a consumer.
     */
    public void incrementStuckCount(String listenerId) {
        AtomicInteger stuckCount = stuckCountMap.get(listenerId);
        if (stuckCount != null) {
            stuckCount.incrementAndGet();
        }
    }

    /**
     * Reset tracking for a consumer (after recovery).
     */
    public void resetConsumer(String listenerId) {
        AtomicLong lastActivity = lastActivityMap.get(listenerId);
        if (lastActivity != null) {
            lastActivity.set(System.currentTimeMillis());
        }
        AtomicInteger stuckCount = stuckCountMap.get(listenerId);
        if (stuckCount != null) {
            stuckCount.set(0);
        }
        AtomicLong errorCount = errorCountMap.get(listenerId);
        if (errorCount != null) {
            errorCount.set(0);
        }
    }

    /**
     * Get a snapshot of a consumer's current state.
     */
    public ConsumerStateSnapshot getSnapshot(String listenerId) {
        ConsumerStateSnapshot.Builder builder = trackers.get(listenerId);
        AtomicLong lastActivity = lastActivityMap.get(listenerId);
        AtomicLong msgCount = messageCountMap.get(listenerId);
        AtomicLong errCount = errorCountMap.get(listenerId);
        AtomicInteger stuckCount = stuckCountMap.get(listenerId);

        if (builder == null) return null;

        if (lastActivity != null) {
            builder.lastActivityTimestamp(lastActivity.get());
        }
        if (msgCount != null) {
            builder.messageCount(msgCount.get());
        }
        if (errCount != null) {
            builder.errorCount(errCount.get());
        }
        if (stuckCount != null) {
            builder.stuckCount(stuckCount.get());
        }
        return builder.build();
    }

    /**
     * Get all consumer snapshots.
     */
    public Map<String, ConsumerStateSnapshot> getAllSnapshots() {
        Map<String, ConsumerStateSnapshot> result = new ConcurrentHashMap<>();
        for (String listenerId : trackers.keySet()) {
            ConsumerStateSnapshot snapshot = getSnapshot(listenerId);
            if (snapshot != null) {
                result.put(listenerId, snapshot);
            }
        }
        return result;
    }

    /**
     * Count stuck consumers on a specific connection.
     */
    public int getStuckCountForConnection(String connectionName) {
        int count = 0;
        for (Map.Entry<String, String> entry : connectionNameMap.entrySet()) {
            if (connectionName.equals(entry.getValue())) {
                AtomicInteger stuckCount = stuckCountMap.get(entry.getKey());
                if (stuckCount != null && stuckCount.get() > 0) {
                    count++;
                }
            }
        }
        return count;
    }

    /**
     * Get the connection name for a consumer.
     */
    public String getConnectionName(String listenerId) {
        return connectionNameMap.get(listenerId);
    }

    /**
     * Get the total count of tracked consumers.
     */
    public int getConsumerCount() {
        return trackers.size();
    }

    /**
     * Check if a consumer is tracked.
     */
    public boolean isTracked(String listenerId) {
        return trackers.containsKey(listenerId);
    }
}
