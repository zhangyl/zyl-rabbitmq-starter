package com.zyl.rabbitmq.consumer;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.connection.SelfHealingConnectionFactory;
import com.zyl.rabbitmq.event.SelfHealingEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.listener.AbstractMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.MessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.context.SmartLifecycle;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically scans all registered message listener containers to detect stuck consumers.
 */
public class StuckConsumerDetector implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(StuckConsumerDetector.class);

    private final RabbitListenerEndpointRegistry registry;
    private final ConsumerHealthTracker healthTracker;
    private final ConsumerRecoveryHandler recoveryHandler;
    private final SelfHealingEventPublisher eventPublisher;
    private final SelfHealingConnectionFactory connectionFactory;
    private final ZylRabbitProperties.ConsumerRecoveryProperties props;
    private final ScheduledExecutorService scheduler;
    private volatile boolean running = false;

    public StuckConsumerDetector(RabbitListenerEndpointRegistry registry,
                                  ConsumerHealthTracker healthTracker,
                                  ConsumerRecoveryHandler recoveryHandler,
                                  SelfHealingEventPublisher eventPublisher,
                                  SelfHealingConnectionFactory connectionFactory,
                                  ZylRabbitProperties.ConsumerRecoveryProperties props) {
        this.registry = registry;
        this.healthTracker = healthTracker;
        this.recoveryHandler = recoveryHandler;
        this.eventPublisher = eventPublisher;
        this.connectionFactory = connectionFactory;
        this.props = props;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "zyl-rabbitmq-stuck-detector");
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void start() {
        if (!props.isStuckDetectionEnabled()) {
            log.info("Stuck consumer detection is disabled");
            return;
        }

        if (running) {
            return;
        }
        running = true;

        long intervalMs = props.getCheckInterval().toMillis();
        scheduler.scheduleWithFixedDelay(this::checkConsumers,
                intervalMs, intervalMs, TimeUnit.MILLISECONDS);

        log.info("StuckConsumerDetector started (interval: {}ms, threshold: {}ms)",
                intervalMs, props.getStuckThreshold().toMillis());
    }

    @Override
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
        log.info("StuckConsumerDetector stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 200;
    }

    void checkConsumers() {
        if (!running) return;

        try {
            for (MessageListenerContainer container : registry.getListenerContainers()) {
                checkSingleConsumer(container);
            }
        } catch (Exception e) {
            log.debug("Error during stuck consumer check: {}", e.getMessage());
        }
    }

    private void checkSingleConsumer(MessageListenerContainer container) {
        // Check if container is running (from SmartLifecycle)
        if (!container.isRunning()) {
            return;
        }

        String listenerId = getListenerId(container);
        ConsumerStateSnapshot snapshot = healthTracker.getSnapshot(listenerId);

        if (snapshot == null) {
            return;
        }

        long idleTimeMs = snapshot.getIdleDurationMs();
        long stuckThresholdMs = props.getStuckThreshold().toMillis();

        if (idleTimeMs > stuckThresholdMs) {
            // Verify the consumer is genuinely stuck, not just idle on an empty queue.
            // An idle consumer on a healthy connection that still reports itself as
            // active is simply waiting for messages — no recovery needed.
            if (isConsumerLikelyHealthy(container)) {
                log.debug("Consumer appears idle but is healthy: listenerId={}, queues={}, idleTime={}ms. " +
                        "Skipping recovery — queue is likely empty.",
                        listenerId, snapshot.getQueueNames(), idleTimeMs);
                // Reset activity timestamp to prevent immediate re-detection
                healthTracker.resetConsumer(listenerId);
                return;
            }

            log.warn("Stuck consumer detected: listenerId={}, queues={}, idleTime={}ms",
                    listenerId, snapshot.getQueueNames(), idleTimeMs);

            healthTracker.incrementStuckCount(listenerId);

            try {
                eventPublisher.publishConsumerStuck(
                        listenerId,
                        snapshot.getConsumerTag(),
                        snapshot.getQueueNames(),
                        idleTimeMs,
                        snapshot.getLastActivityInstant()
                );
            } catch (Exception e) {
                log.debug("Failed to publish stuck consumer event: {}", e.getMessage());
            }

            if (props.isAutoRecover()) {
                String connectionName = healthTracker.getConnectionName(listenerId);
                int perConnStuck = healthTracker.getStuckCountForConnection(connectionName);

                if (perConnStuck >= props.getMaxStuckCountBeforeResetConnection()) {
                    log.warn("Multiple stuck consumers on connection {} ({} stuck), resetting connection",
                            connectionName, perConnStuck);
                    recoveryHandler.resetConnection(connectionName);
                } else {
                    recoveryHandler.recover(container);
                }
            }
        }
    }

    /**
     * Heuristic to distinguish a genuinely stuck consumer from one that is
     * simply waiting on an empty queue.
     *
     * A consumer is considered likely healthy when:
     * <ul>
     *   <li>The connection is healthy (not degraded, zombie, or recovering)</li>
     *   <li>The container reports itself as actively consuming</li>
     * </ul>
     *
     * When both conditions are true, the consumer is most likely just idle
     * because the queue has no messages to deliver.
     */
    private boolean isConsumerLikelyHealthy(MessageListenerContainer container) {
        // Check 1: connection health
        boolean connectionHealthy = connectionFactory.isConnectionHealthy();

        // Check 2: container active state
        boolean containerActive = false;
        if (container instanceof AbstractMessageListenerContainer amlc) {
            containerActive = amlc.isActive();
        } else {
            // For unknown container types, assume active if running
            containerActive = container.isRunning();
        }

        if (connectionHealthy && containerActive) {
            return true;
        }

        if (!connectionHealthy) {
            log.debug("Connection is unhealthy — consumer may be genuinely stuck");
        }
        if (!containerActive) {
            log.debug("Container is not active — consumer may be genuinely stuck");
        }

        return false;
    }

    private String getListenerId(MessageListenerContainer container) {
        if (container instanceof AbstractMessageListenerContainer amlc) {
            return amlc.getListenerId();
        }
        return container.toString();
    }
}
