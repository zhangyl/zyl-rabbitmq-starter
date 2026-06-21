package com.zyl.rabbitmq.config;

import com.rabbitmq.client.Channel;
import com.zyl.rabbitmq.consumer.ConsumerHealthTracker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;

/**
 * Wraps a {@link ChannelAwareMessageListener} to track consumer activity.
 *
 * Records activity timestamps before and after each message delivery,
 * enabling the {@link com.zyl.rabbitmq.consumer.StuckConsumerDetector}
 * to identify consumers that have stopped processing messages.
 */
public class HealthTrackingMessageListenerAdapter implements ChannelAwareMessageListener {

    private static final Logger log = LoggerFactory.getLogger(HealthTrackingMessageListenerAdapter.class);

    private final ChannelAwareMessageListener delegate;
    private final String listenerId;
    private final ConsumerHealthTracker healthTracker;
    private final long slowConsumerThresholdMs;

    public HealthTrackingMessageListenerAdapter(ChannelAwareMessageListener delegate,
                                                  String listenerId,
                                                  ConsumerHealthTracker healthTracker,
                                                  long slowConsumerThresholdMs) {
        this.delegate = delegate;
        this.listenerId = listenerId;
        this.healthTracker = healthTracker;
        this.slowConsumerThresholdMs = slowConsumerThresholdMs;
    }

    @Override
    public void onMessage(Message message, Channel channel) throws Exception {
        // Record activity BEFORE processing
        healthTracker.recordActivity(listenerId);

        long startTime = System.currentTimeMillis();
        try {
            delegate.onMessage(message, channel);
        } catch (Exception e) {
            // Record error
            healthTracker.recordError(listenerId);
            throw e;
        } finally {
            long processingTime = System.currentTimeMillis() - startTime;
            healthTracker.recordMessageProcessed(listenerId, processingTime);

            if (processingTime > slowConsumerThresholdMs) {
                log.warn("Slow consumer: listenerId={}, processingTime={}ms, threshold={}ms",
                        listenerId, processingTime, slowConsumerThresholdMs);
            }
        }
    }

    /**
     * Get the original listener.
     */
    public ChannelAwareMessageListener getDelegate() {
        return delegate;
    }

    /**
     * Get the tracked listener ID.
     */
    public String getListenerId() {
        return listenerId;
    }
}
