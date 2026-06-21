package com.zyl.rabbitmq.retry;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.AmqpTimeoutException;
import org.springframework.retry.RetryPolicy;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Factory for creating Spring Retry {@link RetryTemplate} instances
 * configured with the starter's properties.
 */
public class RetryPolicyFactory {

    private static final Logger log = LoggerFactory.getLogger(RetryPolicyFactory.class);

    private final ZylRabbitProperties.RetryProperties props;

    public RetryPolicyFactory(ZylRabbitProperties.RetryProperties props) {
        this.props = props;
    }

    /**
     * Create a RetryTemplate for RabbitTemplate and listener retries.
     */
    public RetryTemplate createRetryTemplate() {
        RetryTemplate template = new RetryTemplate();

        ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
        backOffPolicy.setInitialInterval(props.getInitialInterval().toMillis());
        backOffPolicy.setMultiplier(props.getMultiplier());
        backOffPolicy.setMaxInterval(props.getMaxInterval().toMillis());
        template.setBackOffPolicy(backOffPolicy);

        RetryPolicy retryPolicy = createRetryPolicy();
        template.setRetryPolicy(retryPolicy);

        return template;
    }

    /**
     * Create a RetryTemplate for connection-level recovery.
     */
    public RetryTemplate createConnectionRetryTemplate() {
        RetryTemplate template = new RetryTemplate();

        ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
        backOffPolicy.setInitialInterval(props.getInitialInterval().toMillis());
        backOffPolicy.setMultiplier(props.getMultiplier());
        backOffPolicy.setMaxInterval(props.getMaxInterval().toMillis());
        template.setBackOffPolicy(backOffPolicy);

        Map<Class<? extends Throwable>, Boolean> retryableMap = new HashMap<>();
        retryableMap.put(AmqpIOException.class, true);
        retryableMap.put(AmqpTimeoutException.class, true);
        retryableMap.put(org.springframework.amqp.AmqpException.class, true);
        template.setRetryPolicy(new SimpleRetryPolicy(
                Math.max(props.getMaxAttempts(), 10), retryableMap));

        return template;
    }

    private RetryPolicy createRetryPolicy() {
        Map<Class<? extends Throwable>, Boolean> retryableMap = buildRetryableExceptionMap();
        return new SimpleRetryPolicy(props.getMaxAttempts(), retryableMap);
    }

    private Map<Class<? extends Throwable>, Boolean> buildRetryableExceptionMap() {
        Map<Class<? extends Throwable>, Boolean> retryableMap = new HashMap<>();

        List<String> configuredExceptions = props.getRetryableExceptions();
        if (configuredExceptions != null && !configuredExceptions.isEmpty()) {
            for (String className : configuredExceptions) {
                try {
                    @SuppressWarnings("unchecked")
                    Class<? extends Throwable> clazz =
                            (Class<? extends Throwable>) Class.forName(className);
                    retryableMap.put(clazz, true);
                } catch (ClassNotFoundException e) {
                    log.warn("Configured retryable exception class not found: {}", className);
                }
            }
        } else {
            // Default retryable exceptions for AMQP
            retryableMap.put(AmqpIOException.class, true);
            retryableMap.put(AmqpTimeoutException.class, true);
            retryableMap.put(org.springframework.amqp.AmqpException.class, true);
        }

        return retryableMap;
    }
}
