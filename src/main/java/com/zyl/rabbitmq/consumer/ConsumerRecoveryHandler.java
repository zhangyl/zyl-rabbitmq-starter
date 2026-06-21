package com.zyl.rabbitmq.consumer;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.connection.SelfHealingConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.listener.AbstractMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.MessageListenerContainer;

/**
 * Handles recovery of stuck or failed consumers.
 */
public class ConsumerRecoveryHandler {

    private static final Logger log = LoggerFactory.getLogger(ConsumerRecoveryHandler.class);

    private final ConsumerHealthTracker healthTracker;
    private final SelfHealingConnectionFactory connectionFactory;
    private final ZylRabbitProperties.ConsumerRecoveryProperties props;

    public ConsumerRecoveryHandler(ConsumerHealthTracker healthTracker,
                                    SelfHealingConnectionFactory connectionFactory,
                                    ZylRabbitProperties.ConsumerRecoveryProperties props) {
        this.healthTracker = healthTracker;
        this.connectionFactory = connectionFactory;
        this.props = props;
    }

    /**
     * Recover a single stuck consumer by restarting its container.
     */
    public boolean recover(MessageListenerContainer container) {
        String listenerId = getListenerId(container);
        log.warn("Recovering consumer: listenerId={}", listenerId);

        try {
            log.info("Stopping consumer container: {}", listenerId);
            container.stop();

            long quietPeriodMs = props.getRecoveryQuietPeriod().toMillis();
            if (quietPeriodMs > 0) {
                log.debug("Waiting quiet period {}ms for consumer: {}", quietPeriodMs, listenerId);
                Thread.sleep(quietPeriodMs);
            }

            healthTracker.resetConsumer(listenerId);

            log.info("Starting consumer container: {}", listenerId);
            container.start();

            log.info("Consumer recovery completed: listenerId={}", listenerId);
            return true;

        } catch (Exception e) {
            log.error("Failed to recover consumer: listenerId={}, error={}",
                    listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Reset the entire connection because multiple consumers are stuck.
     */
    public void resetConnection(String connectionName) {
        log.warn("Resetting connection due to multiple stuck consumers: connection={}", connectionName);

        try {
            connectionFactory.resetConnection();

            for (var entry : healthTracker.getAllSnapshots().entrySet()) {
                if (connectionName.equals(entry.getValue().getConnectionName())) {
                    healthTracker.resetConsumer(entry.getKey());
                }
            }

            log.info("Connection reset completed: connection={}", connectionName);
        } catch (Exception e) {
            log.error("Failed to reset connection: connection={}, error={}",
                    connectionName, e.getMessage(), e);
        }
    }

    /**
     * Extract listener ID from container, handling the case where
     * it might be an AbstractMessageListenerContainer.
     */
    private String getListenerId(MessageListenerContainer container) {
        if (container instanceof AbstractMessageListenerContainer amlc) {
            return amlc.getListenerId();
        }
        return container.toString();
    }
}
