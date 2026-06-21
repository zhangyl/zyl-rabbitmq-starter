package com.zyl.rabbitmq.shutdown;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.connection.SelfHealingConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.AbstractMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.MessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.event.ContextClosedEvent;

import java.util.Collection;

/**
 * Manages graceful shutdown of RabbitMQ resources.
 */
public class GracefulShutdownManager implements SmartLifecycle, ApplicationListener<ContextClosedEvent> {

    private static final Logger log = LoggerFactory.getLogger(GracefulShutdownManager.class);

    private final ZylRabbitProperties.GracefulShutdownProperties props;
    private final RabbitListenerEndpointRegistry registry;
    private final SelfHealingConnectionFactory connectionFactory;
    private final RabbitTemplate rabbitTemplate;
    private final ApplicationContext applicationContext;

    private volatile boolean running = false;

    public GracefulShutdownManager(ZylRabbitProperties.GracefulShutdownProperties props,
                                    RabbitListenerEndpointRegistry registry,
                                    SelfHealingConnectionFactory connectionFactory,
                                    RabbitTemplate rabbitTemplate,
                                    ApplicationContext applicationContext) {
        this.props = props;
        this.registry = registry;
        this.connectionFactory = connectionFactory;
        this.rabbitTemplate = rabbitTemplate;
        this.applicationContext = applicationContext;
    }

    @Override
    public void onApplicationEvent(ContextClosedEvent event) {
        if (props.isEnabled()) {
            log.info("ContextClosedEvent received, initiating graceful shutdown...");
            stop();
        }
    }

    @Override
    public void start() {
        running = true;
        log.debug("GracefulShutdownManager started (phase: {})", getPhase());
    }

    @Override
    public void stop() {
        if (!running || !props.isEnabled()) {
            return;
        }

        running = false;

        log.info("=== Graceful RabbitMQ shutdown initiated ===");
        long deadline = System.currentTimeMillis() + props.getTimeout().toMillis();

        if (props.isShutdownListenerContainersFirst()) {
            stopListenerContainers(deadline);
        }

        if (props.isWaitForConfirms() && rabbitTemplate != null) {
            waitForPublisherConfirms(deadline);
        }

        stopConnectionFactory(deadline);

        if (props.isForceCloseAfterTimeout()) {
            forceCloseIfNeeded(deadline);
        }

        log.info("=== Graceful RabbitMQ shutdown completed ===");
    }

    private void stopListenerContainers(long deadline) {
        log.info("Phase 1: Stopping listener containers...");
        Collection<MessageListenerContainer> containers = registry.getListenerContainers();

        if (containers.isEmpty()) {
            log.info("No listener containers to stop");
            return;
        }

        int count = 0;
        for (MessageListenerContainer container : containers) {
            try {
                if (container.isRunning()) {
                    container.stop();
                    count++;
                }
            } catch (Exception e) {
                String id = getListenerId(container);
                log.warn("Error stopping container {}: {}", id, e.getMessage());
            }
        }
        log.info("Stopped {} listener containers", count);

        // Wait for inflight messages to drain
        while (System.currentTimeMillis() < deadline) {
            boolean allDone = containers.stream().noneMatch(c -> {
                try {
                    return c.isRunning();
                } catch (Exception e) {
                    return false;
                }
            });
            if (allDone) {
                log.info("All inflight messages processed");
                break;
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void waitForPublisherConfirms(long deadline) {
        log.info("Phase 2: Waiting for publisher confirms...");
        try {
            long remaining = deadline - System.currentTimeMillis();
            if (remaining > 0) {
                rabbitTemplate.waitForConfirms(remaining);
            }
        } catch (Exception e) {
            log.warn("Error waiting for publisher confirms: {}", e.getMessage());
        }
    }

    private void stopConnectionFactory(long deadline) {
        log.info("Phase 3: Stopping connection factory...");
        try {
            connectionFactory.stop();
        } catch (Exception e) {
            log.warn("Error stopping connection factory: {}", e.getMessage());
        }
    }

    private void forceCloseIfNeeded(long deadline) {
        if (System.currentTimeMillis() >= deadline) {
            log.warn("Phase 4: Graceful shutdown timeout ({}ms) reached, force closing...",
                    props.getTimeout().toMillis());
            try {
                connectionFactory.destroy();
            } catch (Exception e) {
                log.warn("Error during force close: {}", e.getMessage());
            }
        }
    }

    private String getListenerId(MessageListenerContainer container) {
        if (container instanceof AbstractMessageListenerContainer amlc) {
            return amlc.getListenerId();
        }
        return container.toString();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return props.getPhase();
    }
}
