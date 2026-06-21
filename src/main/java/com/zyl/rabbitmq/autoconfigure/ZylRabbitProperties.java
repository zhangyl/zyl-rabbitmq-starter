package com.zyl.rabbitmq.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Configuration properties for zyl-rabbitmq-starter.
 * All properties are under the {@code zyl.rabbitmq} namespace.
 */
@ConfigurationProperties(prefix = "zyl.rabbitmq")
public class ZylRabbitProperties {

    /** Whether to enable the self-healing RabbitMQ starter. */
    private boolean enabled = true;

    @NestedConfigurationProperty
    private SelfHealingProperties selfHealing = new SelfHealingProperties();

    @NestedConfigurationProperty
    private HealthCheckProperties healthCheck = new HealthCheckProperties();

    @NestedConfigurationProperty
    private RetryProperties retry = new RetryProperties();

    @NestedConfigurationProperty
    private MonitoringProperties monitoring = new MonitoringProperties();

    // ========== Getters & Setters ==========

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public SelfHealingProperties getSelfHealing() {
        return selfHealing;
    }

    public void setSelfHealing(SelfHealingProperties selfHealing) {
        this.selfHealing = selfHealing;
    }

    public HealthCheckProperties getHealthCheck() {
        return healthCheck;
    }

    public void setHealthCheck(HealthCheckProperties healthCheck) {
        this.healthCheck = healthCheck;
    }

    public RetryProperties getRetry() {
        return retry;
    }

    public void setRetry(RetryProperties retry) {
        this.retry = retry;
    }

    public MonitoringProperties getMonitoring() {
        return monitoring;
    }

    public void setMonitoring(MonitoringProperties monitoring) {
        this.monitoring = monitoring;
    }

    // ========== Nested Property Classes ==========

    /**
     * Self-healing related properties.
     */
    public static class SelfHealingProperties {

        /** Whether to enable self-healing functionality. */
        private boolean enabled = true;

        @NestedConfigurationProperty
        private ConnectionRecoveryProperties connection = new ConnectionRecoveryProperties();

        @NestedConfigurationProperty
        private ConsumerRecoveryProperties consumer = new ConsumerRecoveryProperties();

        @NestedConfigurationProperty
        private CircuitBreakerProperties circuitBreaker = new CircuitBreakerProperties();

        @NestedConfigurationProperty
        private GracefulShutdownProperties gracefulShutdown = new GracefulShutdownProperties();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public ConnectionRecoveryProperties getConnection() {
            return connection;
        }

        public void setConnection(ConnectionRecoveryProperties connection) {
            this.connection = connection;
        }

        public ConsumerRecoveryProperties getConsumer() {
            return consumer;
        }

        public void setConsumer(ConsumerRecoveryProperties consumer) {
            this.consumer = consumer;
        }

        public CircuitBreakerProperties getCircuitBreaker() {
            return circuitBreaker;
        }

        public void setCircuitBreaker(CircuitBreakerProperties circuitBreaker) {
            this.circuitBreaker = circuitBreaker;
        }

        public GracefulShutdownProperties getGracefulShutdown() {
            return gracefulShutdown;
        }

        public void setGracefulShutdown(GracefulShutdownProperties gracefulShutdown) {
            this.gracefulShutdown = gracefulShutdown;
        }
    }

    /**
     * Connection recovery properties.
     */
    public static class ConnectionRecoveryProperties {

        /** Enable automatic connection recovery when connection is lost. */
        private boolean recoveryEnabled = true;

        /** Interval between recovery attempts. */
        private Duration recoveryInterval = Duration.ofSeconds(5);

        /** Maximum interval between recovery attempts (when using backoff). */
        private Duration maxRecoveryInterval = Duration.ofSeconds(60);

        /** Multiplier for exponential backoff of recovery intervals. */
        private double recoveryBackoffMultiplier = 2.0;

        /** Maximum number of recovery attempts (-1 = unlimited). */
        private int maxRecoveryAttempts = -1;

        /** Initial delay before first recovery attempt. */
        private Duration initialRecoveryDelay = Duration.ofSeconds(1);

        /** Connection timeout for new connections. */
        private Duration connectionTimeout = Duration.ofSeconds(30);

        /** Whether to recover topology (exchanges, queues, bindings) after reconnection. */
        private boolean topologyRecoveryEnabled = true;

        /** Heartbeat interval for connections. */
        private Duration heartbeatInterval = Duration.ofSeconds(60);

        /** Time after which a connection without heartbeat is declared a zombie. */
        private Duration zombieDetectionTimeout = Duration.ofSeconds(30);

        /** Interval for active health probing of connections. */
        private Duration healthProbeInterval = Duration.ofSeconds(15);

        public boolean isRecoveryEnabled() {
            return recoveryEnabled;
        }

        public void setRecoveryEnabled(boolean recoveryEnabled) {
            this.recoveryEnabled = recoveryEnabled;
        }

        public Duration getRecoveryInterval() {
            return recoveryInterval;
        }

        public void setRecoveryInterval(Duration recoveryInterval) {
            this.recoveryInterval = recoveryInterval;
        }

        public Duration getMaxRecoveryInterval() {
            return maxRecoveryInterval;
        }

        public void setMaxRecoveryInterval(Duration maxRecoveryInterval) {
            this.maxRecoveryInterval = maxRecoveryInterval;
        }

        public double getRecoveryBackoffMultiplier() {
            return recoveryBackoffMultiplier;
        }

        public void setRecoveryBackoffMultiplier(double recoveryBackoffMultiplier) {
            this.recoveryBackoffMultiplier = recoveryBackoffMultiplier;
        }

        public int getMaxRecoveryAttempts() {
            return maxRecoveryAttempts;
        }

        public void setMaxRecoveryAttempts(int maxRecoveryAttempts) {
            this.maxRecoveryAttempts = maxRecoveryAttempts;
        }

        public Duration getInitialRecoveryDelay() {
            return initialRecoveryDelay;
        }

        public void setInitialRecoveryDelay(Duration initialRecoveryDelay) {
            this.initialRecoveryDelay = initialRecoveryDelay;
        }

        public Duration getConnectionTimeout() {
            return connectionTimeout;
        }

        public void setConnectionTimeout(Duration connectionTimeout) {
            this.connectionTimeout = connectionTimeout;
        }

        public boolean isTopologyRecoveryEnabled() {
            return topologyRecoveryEnabled;
        }

        public void setTopologyRecoveryEnabled(boolean topologyRecoveryEnabled) {
            this.topologyRecoveryEnabled = topologyRecoveryEnabled;
        }

        public Duration getHeartbeatInterval() {
            return heartbeatInterval;
        }

        public void setHeartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
        }

        public Duration getZombieDetectionTimeout() {
            return zombieDetectionTimeout;
        }

        public void setZombieDetectionTimeout(Duration zombieDetectionTimeout) {
            this.zombieDetectionTimeout = zombieDetectionTimeout;
        }

        public Duration getHealthProbeInterval() {
            return healthProbeInterval;
        }

        public void setHealthProbeInterval(Duration healthProbeInterval) {
            this.healthProbeInterval = healthProbeInterval;
        }
    }

    /**
     * Consumer recovery properties.
     */
    public static class ConsumerRecoveryProperties {

        /** Enable stuck consumer detection. */
        private boolean stuckDetectionEnabled = true;

        /** Maximum idle time before a consumer is declared stuck. */
        private Duration stuckThreshold = Duration.ofMinutes(5);

        /** Interval for checking consumer health. */
        private Duration checkInterval = Duration.ofMinutes(1);

        /** Automatically recover stuck consumers. */
        private boolean autoRecover = true;

        /** Number of stuck consumers on a single connection before resetting the entire connection. */
        private int maxStuckCountBeforeResetConnection = 3;

        /** Quiet period after recovery before next check. */
        private Duration recoveryQuietPeriod = Duration.ofSeconds(10);

        public boolean isStuckDetectionEnabled() {
            return stuckDetectionEnabled;
        }

        public void setStuckDetectionEnabled(boolean stuckDetectionEnabled) {
            this.stuckDetectionEnabled = stuckDetectionEnabled;
        }

        public Duration getStuckThreshold() {
            return stuckThreshold;
        }

        public void setStuckThreshold(Duration stuckThreshold) {
            this.stuckThreshold = stuckThreshold;
        }

        public Duration getCheckInterval() {
            return checkInterval;
        }

        public void setCheckInterval(Duration checkInterval) {
            this.checkInterval = checkInterval;
        }

        public boolean isAutoRecover() {
            return autoRecover;
        }

        public void setAutoRecover(boolean autoRecover) {
            this.autoRecover = autoRecover;
        }

        public int getMaxStuckCountBeforeResetConnection() {
            return maxStuckCountBeforeResetConnection;
        }

        public void setMaxStuckCountBeforeResetConnection(int maxStuckCountBeforeResetConnection) {
            this.maxStuckCountBeforeResetConnection = maxStuckCountBeforeResetConnection;
        }

        public Duration getRecoveryQuietPeriod() {
            return recoveryQuietPeriod;
        }

        public void setRecoveryQuietPeriod(Duration recoveryQuietPeriod) {
            this.recoveryQuietPeriod = recoveryQuietPeriod;
        }
    }

    /**
     * Circuit breaker properties for connection recovery.
     */
    public static class CircuitBreakerProperties {

        /** Enable the circuit breaker. */
        private boolean enabled = true;

        /** Number of consecutive failures to open the circuit. */
        private int failureThreshold = 5;

        /** Time in OPEN state before transitioning to HALF_OPEN. */
        private Duration halfOpenTimeout = Duration.ofSeconds(30);

        /** Maximum probe attempts in HALF_OPEN before re-opening. */
        private int halfOpenMaxAttempts = 3;

        /** Maximum time to stay in OPEN state before forced transition. */
        private Duration waitDurationInOpenState = Duration.ofSeconds(60);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getFailureThreshold() {
            return failureThreshold;
        }

        public void setFailureThreshold(int failureThreshold) {
            this.failureThreshold = failureThreshold;
        }

        public Duration getHalfOpenTimeout() {
            return halfOpenTimeout;
        }

        public void setHalfOpenTimeout(Duration halfOpenTimeout) {
            this.halfOpenTimeout = halfOpenTimeout;
        }

        public int getHalfOpenMaxAttempts() {
            return halfOpenMaxAttempts;
        }

        public void setHalfOpenMaxAttempts(int halfOpenMaxAttempts) {
            this.halfOpenMaxAttempts = halfOpenMaxAttempts;
        }

        public Duration getWaitDurationInOpenState() {
            return waitDurationInOpenState;
        }

        public void setWaitDurationInOpenState(Duration waitDurationInOpenState) {
            this.waitDurationInOpenState = waitDurationInOpenState;
        }
    }

    /**
     * Graceful shutdown properties.
     */
    public static class GracefulShutdownProperties {

        /** Enable graceful shutdown. */
        private boolean enabled = true;

        /** Maximum time to wait for inflight messages to complete. */
        private Duration timeout = Duration.ofSeconds(30);

        /** Wait for publisher confirms before shutdown. */
        private boolean waitForConfirms = true;

        /** Stop listener containers before shutting down connections. */
        private boolean shutdownListenerContainersFirst = true;

        /** Force close connection factory after timeout. */
        private boolean forceCloseAfterTimeout = false;

        /** SmartLifecycle phase for graceful shutdown. */
        private int phase = Integer.MAX_VALUE - 100;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }

        public boolean isWaitForConfirms() {
            return waitForConfirms;
        }

        public void setWaitForConfirms(boolean waitForConfirms) {
            this.waitForConfirms = waitForConfirms;
        }

        public boolean isShutdownListenerContainersFirst() {
            return shutdownListenerContainersFirst;
        }

        public void setShutdownListenerContainersFirst(boolean shutdownListenerContainersFirst) {
            this.shutdownListenerContainersFirst = shutdownListenerContainersFirst;
        }

        public boolean isForceCloseAfterTimeout() {
            return forceCloseAfterTimeout;
        }

        public void setForceCloseAfterTimeout(boolean forceCloseAfterTimeout) {
            this.forceCloseAfterTimeout = forceCloseAfterTimeout;
        }

        public int getPhase() {
            return phase;
        }

        public void setPhase(int phase) {
            this.phase = phase;
        }
    }

    /**
     * Health check properties.
     */
    public static class HealthCheckProperties {

        /** Enable health check endpoint contribution. */
        private boolean enabled = true;

        /** Check consumers in health check. */
        private boolean checkConsumers = true;

        /** Check connections in health check. */
        private boolean checkConnections = true;

        /** Include detailed info (connection/consumer counts) in health response. */
        private boolean includeDetails = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isCheckConsumers() {
            return checkConsumers;
        }

        public void setCheckConsumers(boolean checkConsumers) {
            this.checkConsumers = checkConsumers;
        }

        public boolean isCheckConnections() {
            return checkConnections;
        }

        public void setCheckConnections(boolean checkConnections) {
            this.checkConnections = checkConnections;
        }

        public boolean isIncludeDetails() {
            return includeDetails;
        }

        public void setIncludeDetails(boolean includeDetails) {
            this.includeDetails = includeDetails;
        }
    }

    /**
     * Retry properties for message processing.
     */
    public static class RetryProperties {

        /** Enable retry template for RabbitTemplate. */
        private boolean templateRetryEnabled = true;

        /** Maximum number of retry attempts. */
        private int maxAttempts = 3;

        /** Initial interval for backoff. */
        private Duration initialInterval = Duration.ofSeconds(1);

        /** Multiplier for exponential backoff. */
        private double multiplier = 2.0;

        /** Maximum interval for backoff. */
        private Duration maxInterval = Duration.ofSeconds(10);

        /** Exception class names that are considered retryable. */
        private List<String> retryableExceptions = new ArrayList<>();

        public boolean isTemplateRetryEnabled() {
            return templateRetryEnabled;
        }

        public void setTemplateRetryEnabled(boolean templateRetryEnabled) {
            this.templateRetryEnabled = templateRetryEnabled;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getInitialInterval() {
            return initialInterval;
        }

        public void setInitialInterval(Duration initialInterval) {
            this.initialInterval = initialInterval;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public Duration getMaxInterval() {
            return maxInterval;
        }

        public void setMaxInterval(Duration maxInterval) {
            this.maxInterval = maxInterval;
        }

        public List<String> getRetryableExceptions() {
            return retryableExceptions;
        }

        public void setRetryableExceptions(List<String> retryableExceptions) {
            this.retryableExceptions = retryableExceptions;
        }
    }

    /**
     * Monitoring properties.
     */
    public static class MonitoringProperties {

        /** Enable Micrometer metrics. */
        private boolean metricsEnabled = true;

        /** Log recovery events. */
        private boolean logRecoveryEvents = true;

        /** Threshold for logging slow consumer warnings. */
        private Duration slowConsumerThreshold = Duration.ofSeconds(60);

        public boolean isMetricsEnabled() {
            return metricsEnabled;
        }

        public void setMetricsEnabled(boolean metricsEnabled) {
            this.metricsEnabled = metricsEnabled;
        }

        public boolean isLogRecoveryEvents() {
            return logRecoveryEvents;
        }

        public void setLogRecoveryEvents(boolean logRecoveryEvents) {
            this.logRecoveryEvents = logRecoveryEvents;
        }

        public Duration getSlowConsumerThreshold() {
            return slowConsumerThreshold;
        }

        public void setSlowConsumerThreshold(Duration slowConsumerThreshold) {
            this.slowConsumerThreshold = slowConsumerThreshold;
        }
    }
}
