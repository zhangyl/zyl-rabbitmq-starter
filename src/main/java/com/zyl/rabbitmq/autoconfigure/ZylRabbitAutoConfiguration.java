package com.zyl.rabbitmq.autoconfigure;

import com.rabbitmq.client.ConnectionFactory;
import com.zyl.rabbitmq.circuit.ConnectionCircuitBreaker;
import com.zyl.rabbitmq.config.HealthTrackingMessageListenerAdapter;
import com.zyl.rabbitmq.config.ZylRabbitListenerContainerFactoryConfig;
import com.zyl.rabbitmq.connection.ConnectionHealthMonitor;
import com.zyl.rabbitmq.connection.ConnectionRecoveryManager;
import com.zyl.rabbitmq.connection.SelfHealingConnectionFactory;
import com.zyl.rabbitmq.consumer.ConsumerHealthTracker;
import com.zyl.rabbitmq.consumer.ConsumerRecoveryHandler;
import com.zyl.rabbitmq.consumer.StuckConsumerDetector;
import com.zyl.rabbitmq.event.SelfHealingEventPublisher;
import com.zyl.rabbitmq.health.HealthMetrics;
import com.zyl.rabbitmq.health.ZylRabbitHealthIndicator;
import com.zyl.rabbitmq.retry.RetryPolicyFactory;
import com.zyl.rabbitmq.shutdown.GracefulShutdownManager;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Auto-configuration for the self-healing RabbitMQ starter.
 *
 * Runs BEFORE {@link RabbitAutoConfiguration} to ensure our custom
 * {@link SelfHealingConnectionFactory} takes precedence over the default
 * {@link org.springframework.amqp.rabbit.connection.CachingConnectionFactory}.
 *
 * Bean creation is conditional on:
 * <ul>
 *   <li>{@code zyl.rabbitmq.enabled} being true (or not set)</li>
 *   <li>No user-defined bean of the same type existing (via {@link ConditionalOnMissingBean})</li>
 * </ul>
 */
@AutoConfiguration(before = RabbitAutoConfiguration.class)
@ConditionalOnClass({RabbitTemplate.class, ConnectionFactory.class})
@EnableConfigurationProperties(ZylRabbitProperties.class)
@ConditionalOnProperty(prefix = "zyl.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class ZylRabbitAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(ZylRabbitAutoConfiguration.class);

    // ==================== Foundation Beans ====================

    @Bean
    @ConditionalOnMissingBean
    public SelfHealingEventPublisher selfHealingEventPublisher(
            ApplicationEventPublisher applicationEventPublisher,
            ZylRabbitProperties properties) {
        return new SelfHealingEventPublisher(applicationEventPublisher,
                properties.getMonitoring().isLogRecoveryEvents());
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "zyl.rabbitmq.self-healing.circuit-breaker",
            name = "enabled", havingValue = "true", matchIfMissing = true)
    public ConnectionCircuitBreaker connectionCircuitBreaker(
            ZylRabbitProperties properties,
            SelfHealingEventPublisher eventPublisher) {
        return new ConnectionCircuitBreaker(
                properties.getSelfHealing().getCircuitBreaker(), eventPublisher);
    }

    @Bean
    @ConditionalOnMissingBean
    public RetryPolicyFactory retryPolicyFactory(ZylRabbitProperties properties) {
        return new RetryPolicyFactory(properties.getRetry());
    }

    @Bean
    @ConditionalOnMissingBean
    public ConsumerHealthTracker consumerHealthTracker() {
        return new ConsumerHealthTracker();
    }

    // ==================== Connection Beans ====================

    @Bean
    @ConditionalOnMissingBean
    public ConnectionRecoveryManager connectionRecoveryManager(
            ZylRabbitProperties properties,
            ConnectionCircuitBreaker circuitBreaker,
            SelfHealingEventPublisher eventPublisher) {
        return new ConnectionRecoveryManager(
                properties.getSelfHealing().getConnection(),
                circuitBreaker,
                eventPublisher);
    }

    @Bean
    @ConditionalOnMissingBean
    public ConnectionHealthMonitor connectionHealthMonitor(
            ConnectionRecoveryManager recoveryManager,
            SelfHealingEventPublisher eventPublisher,
            ZylRabbitProperties properties) {
        return new ConnectionHealthMonitor(recoveryManager, eventPublisher,
                properties.getSelfHealing().getConnection());
    }

    /**
     * The self-healing connection factory bean.
     *
     * This extends {@link org.springframework.amqp.rabbit.connection.CachingConnectionFactory},
     * which is the type that Spring Boot's RabbitAutoConfiguration expects.
     * By declaring it here with {@code before = RabbitAutoConfiguration.class},
     * and {@code @ConditionalOnMissingBean}, it takes precedence over the
     * default factory created by RabbitAutoConfiguration.
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "zyl.rabbitmq.self-healing",
            name = "enabled", havingValue = "true", matchIfMissing = true)
    public SelfHealingConnectionFactory rabbitConnectionFactory(
            ZylRabbitProperties properties,
            ConnectionRecoveryManager recoveryManager,
            ConnectionHealthMonitor healthMonitor,
            ConnectionCircuitBreaker circuitBreaker,
            SelfHealingEventPublisher eventPublisher) {

        com.rabbitmq.client.ConnectionFactory rabbitCf = new com.rabbitmq.client.ConnectionFactory();
        // Default connection settings — overridden by spring.rabbitmq.* properties
        // via RabbitProperties if needed; the user can also customize via RabbitAutoConfiguration

        SelfHealingConnectionFactory factory = new SelfHealingConnectionFactory(
                rabbitCf, recoveryManager, healthMonitor, circuitBreaker,
                eventPublisher, properties.getSelfHealing(), properties.getMonitoring());

        // The SelfHealingConnectionFactory constructor already wires recoveryManager

        log.info("Self-healing RabbitMQ ConnectionFactory created: " +
                "recoveryEnabled={}, topologyRecovery={}, healthProbeInterval={}ms, heartbeat={}s",
                properties.getSelfHealing().getConnection().isRecoveryEnabled(),
                properties.getSelfHealing().getConnection().isTopologyRecoveryEnabled(),
                properties.getSelfHealing().getConnection().getHealthProbeInterval().toMillis(),
                properties.getSelfHealing().getConnection().getHeartbeatInterval().getSeconds());

        return factory;
    }

    // ==================== Consumer Beans ====================

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(RabbitListenerEndpointRegistry.class)
    public ConsumerRecoveryHandler consumerRecoveryHandler(
            ConsumerHealthTracker healthTracker,
            SelfHealingConnectionFactory connectionFactory,
            ZylRabbitProperties properties) {
        return new ConsumerRecoveryHandler(healthTracker, connectionFactory,
                properties.getSelfHealing().getConsumer());
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean({RabbitListenerEndpointRegistry.class, ConsumerRecoveryHandler.class})
    @ConditionalOnProperty(prefix = "zyl.rabbitmq.self-healing.consumer",
            name = "stuck-detection-enabled", havingValue = "true", matchIfMissing = true)
    public StuckConsumerDetector stuckConsumerDetector(
            RabbitListenerEndpointRegistry registry,
            ConsumerHealthTracker healthTracker,
            ConsumerRecoveryHandler recoveryHandler,
            SelfHealingEventPublisher eventPublisher,
            SelfHealingConnectionFactory connectionFactory,
            ZylRabbitProperties properties) {
        return new StuckConsumerDetector(registry, healthTracker, recoveryHandler,
                eventPublisher, connectionFactory, properties.getSelfHealing().getConsumer());
    }

    // ==================== Container Factory ====================

    @Bean
    @ConditionalOnMissingBean
    public ZylRabbitListenerContainerFactoryConfig zylRabbitListenerContainerFactoryConfig(
            SelfHealingConnectionFactory connectionFactory,
            ConsumerHealthTracker healthTracker,
            RetryPolicyFactory retryPolicyFactory,
            ZylRabbitProperties properties) {
        return new ZylRabbitListenerContainerFactoryConfig(
                connectionFactory, healthTracker, retryPolicyFactory, properties);
    }

    /**
     * Default RabbitListenerContainerFactory bean.
     * Uses our self-healing connection factory by default.
     */
    @Bean(name = "rabbitListenerContainerFactory")
    @ConditionalOnMissingBean(name = "rabbitListenerContainerFactory")
    public RabbitListenerContainerFactory<?> rabbitListenerContainerFactory(
            ZylRabbitListenerContainerFactoryConfig config) {
        return config.createContainerFactory();
    }

    // ==================== Health Indicator ====================

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(HealthIndicator.class)
    @ConditionalOnProperty(prefix = "management.health.rabbit", name = "enabled",
            havingValue = "true", matchIfMissing = true)
    static class HealthIndicatorConfiguration {

        @Bean
        @ConditionalOnMissingBean(name = "zylRabbitHealthIndicator")
        public ZylRabbitHealthIndicator zylRabbitHealthIndicator(
                SelfHealingConnectionFactory connectionFactory,
                ConsumerHealthTracker healthTracker,
                ConnectionCircuitBreaker circuitBreaker,
                ZylRabbitProperties properties) {
            return new ZylRabbitHealthIndicator(connectionFactory, healthTracker,
                    circuitBreaker, properties.getHealthCheck());
        }
    }

    // ==================== Metrics ====================

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    @ConditionalOnProperty(prefix = "zyl.rabbitmq.monitoring",
            name = "metrics-enabled", havingValue = "true", matchIfMissing = true)
    static class MetricsConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public HealthMetrics healthMetrics(MeterRegistry meterRegistry,
                                            ConnectionRecoveryManager recoveryManager,
                                            ConsumerHealthTracker healthTracker,
                                            ConnectionCircuitBreaker circuitBreaker,
                                            ConnectionHealthMonitor healthMonitor) {
            HealthMetrics metrics = new HealthMetrics(meterRegistry, recoveryManager,
                    healthTracker, circuitBreaker, healthMonitor);
            metrics.register();
            return metrics;
        }
    }

    // ==================== Graceful Shutdown ====================

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnBean(RabbitListenerEndpointRegistry.class)
    @ConditionalOnProperty(prefix = "zyl.rabbitmq.self-healing.graceful-shutdown",
            name = "enabled", havingValue = "true", matchIfMissing = true)
    static class GracefulShutdownConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public GracefulShutdownManager gracefulShutdownManager(
                ZylRabbitProperties properties,
                RabbitListenerEndpointRegistry registry,
                SelfHealingConnectionFactory connectionFactory,
                RabbitTemplate rabbitTemplate,
                org.springframework.context.ApplicationContext applicationContext) {
            return new GracefulShutdownManager(
                    properties.getSelfHealing().getGracefulShutdown(),
                    registry, connectionFactory, rabbitTemplate, applicationContext);
        }
    }
}
