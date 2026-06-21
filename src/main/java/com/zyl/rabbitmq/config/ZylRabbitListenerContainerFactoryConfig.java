package com.zyl.rabbitmq.config;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.connection.SelfHealingConnectionFactory;
import com.zyl.rabbitmq.consumer.ConsumerHealthTracker;
import com.zyl.rabbitmq.retry.RetryPolicyFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;

/**
 * Configures {@link SimpleRabbitListenerContainerFactory} with self-healing enhancements.
 */
public class ZylRabbitListenerContainerFactoryConfig {

    private static final Logger log = LoggerFactory.getLogger(ZylRabbitListenerContainerFactoryConfig.class);

    private final SelfHealingConnectionFactory connectionFactory;
    private final ConsumerHealthTracker healthTracker;
    private final RetryPolicyFactory retryPolicyFactory;
    private final ZylRabbitProperties properties;

    public ZylRabbitListenerContainerFactoryConfig(SelfHealingConnectionFactory connectionFactory,
                                                     ConsumerHealthTracker healthTracker,
                                                     RetryPolicyFactory retryPolicyFactory,
                                                     ZylRabbitProperties properties) {
        this.connectionFactory = connectionFactory;
        this.healthTracker = healthTracker;
        this.retryPolicyFactory = retryPolicyFactory;
        this.properties = properties;
    }

    /**
     * Create a self-healing RabbitListenerContainerFactory.
     */
    public SimpleRabbitListenerContainerFactory createContainerFactory() {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();

        factory.setConnectionFactory(connectionFactory);
        factory.setMissingQueuesFatal(false);

        // Consumer recovery interval
        factory.setRecoveryInterval(properties.getSelfHealing().getConsumer()
                .getRecoveryQuietPeriod().toMillis());

        // Retry template for message processing
        if (properties.getRetry().isTemplateRetryEnabled()) {
            factory.setRetryTemplate(retryPolicyFactory.createRetryTemplate());
        }

        // Default prefetch count
        factory.setPrefetchCount(250);

        // Auto-startup
        factory.setAutoStartup(true);

        log.info("Self-healing RabbitListenerContainerFactory configured: " +
                "missingQueuesFatal=false, prefetchCount=250, retryEnabled={}",
                properties.getRetry().isTemplateRetryEnabled());

        return factory;
    }

    /**
     * Register a listener container for health tracking.
     */
    public void registerContainer(String listenerId, String[] queueNames, String consumerTag) {
        if (healthTracker != null && listenerId != null) {
            String queues = queueNames != null ? String.join(",", queueNames) : "unknown";
            String connName = connectionFactory.getRecoveryManager()
                    .getRecoveryState().getCurrentConnectionName();
            healthTracker.registerConsumer(listenerId, consumerTag, queues,
                    connName != null ? connName : connectionFactory.toString());
        }
    }
}
