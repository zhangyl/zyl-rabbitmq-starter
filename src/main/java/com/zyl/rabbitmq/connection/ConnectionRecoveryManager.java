package com.zyl.rabbitmq.connection;

import com.zyl.rabbitmq.autoconfigure.ZylRabbitProperties;
import com.zyl.rabbitmq.circuit.ConnectionCircuitBreaker;
import com.zyl.rabbitmq.event.SelfHealingEventPublisher;
import com.zyl.rabbitmq.retry.ExponentialBackoffPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.Connection;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Drives the connection recovery state machine with exponential backoff
 * and circuit breaker coordination.
 *
 * This is the central orchestrator for connection recovery:
 * - Manages the {@link RecoveryState} state machine
 * - Uses {@link ExponentialBackoffPolicy} for retry scheduling
 * - Coordinates with {@link ConnectionCircuitBreaker} to prevent recovery storms
 * - Publishes recovery events via {@link SelfHealingEventPublisher}
 */
public class ConnectionRecoveryManager {

    private static final Logger log = LoggerFactory.getLogger(ConnectionRecoveryManager.class);

    private final RecoveryState recoveryState;
    private final ExponentialBackoffPolicy backoff;
    private final ConnectionCircuitBreaker circuitBreaker;
    private final SelfHealingEventPublisher eventPublisher;
    private final ZylRabbitProperties.ConnectionRecoveryProperties props;

    private final ScheduledExecutorService scheduler;
    private volatile ScheduledFuture<?> pendingRecoveryTask;
    private volatile Supplier<Connection> connectionFactory;
    private volatile Instant lastRecoveryAttemptStart;
    private volatile boolean destroying = false;

    public ConnectionRecoveryManager(ZylRabbitProperties.ConnectionRecoveryProperties props,
                                      ConnectionCircuitBreaker circuitBreaker,
                                      SelfHealingEventPublisher eventPublisher) {
        this.props = props;
        this.circuitBreaker = circuitBreaker;
        this.eventPublisher = eventPublisher;
        this.recoveryState = new RecoveryState();
        this.backoff = new ExponentialBackoffPolicy(
                props.getRecoveryInterval(),
                props.getMaxRecoveryInterval(),
                props.getRecoveryBackoffMultiplier()
        );
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "zyl-rabbitmq-recovery");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Set the connection factory supplier used for recovery attempts.
     */
    public void setConnectionFactory(Supplier<Connection> connectionFactory) {
        this.connectionFactory = connectionFactory;
    }

    /**
     * Called when a connection is created (initial or recovered).
     */
    public void onConnectionCreated(Connection connection) {
        String connName = extractConnectionName(connection);
        recoveryState.setCurrentConnectionName(connName);
        recoveryState.forceTransition(RecoveryState.State.HEALTHY);
        backoff.reset();
        recoveryState.resetRecoveryAttempts();
        circuitBreaker.recordSuccess();
        cancelPendingRecovery();
        log.info("Connection recovery manager: connection {} is now HEALTHY", connName);
    }

    /**
     * Called when an unexpected connection loss is detected.
     */
    public void onConnectionLost(Connection connection, String reason) {
        String connName = extractConnectionName(connection);
        log.warn("Connection lost: {}, reason: {}", connName, reason);

        if (recoveryState.transitionTo(RecoveryState.State.DEGRADED)) {
            eventPublisher.publishRecoveryFailure(connName, recoveryState.getRecoveryAttempts(),
                    reason, 0);
            scheduleRecovery();
        }
    }

    /**
     * Called when the connection is closed by the application (graceful shutdown).
     */
    public void onConnectionClosedByApplication(Connection connection) {
        log.info("Connection closed by application: {}", extractConnectionName(connection));
        recoveryState.forceTransition(RecoveryState.State.HEALTHY);
        cancelPendingRecovery();
    }

    /**
     * Called when a zombie connection is detected (via health monitor).
     */
    public void onZombieDetected(Connection connection, String reason) {
        String connName = extractConnectionName(connection);
        log.warn("Zombie connection detected: {}, reason: {}", connName, reason);

        // Force close the zombie
        try {
            connection.close();
        } catch (Exception ignored) {
            // Already dead, ignore
        }

        if (recoveryState.transitionTo(RecoveryState.State.ZOMBIE_DETECTED)) {
            eventPublisher.publishZombieDetected(connName);
            scheduleRecovery();
        }
    }

    /**
     * Called when a channel failure threshold is exceeded on a connection.
     * Treats the connection as suspect.
     */
    public void onChannelFailure(String connectionName, String reason) {
        log.warn("Channel failure on connection: {}, reason: {}", connectionName, reason);
        // If the connection appears dead from channel failures, start recovery
        if (recoveryState.transitionTo(RecoveryState.State.DEGRADED)) {
            scheduleRecovery();
        }
    }

    /**
     * Called when a connection recovery attempt fails at the factory level.
     */
    public void onConnectionFailure(Exception exception) {
        circuitBreaker.recordFailure();
        if (recoveryState.getCurrentState() == RecoveryState.State.RECOVERING) {
            recoveryState.transitionTo(RecoveryState.State.DEGRADED);
        }
        scheduleRecovery();
    }

    // ----- Internal recovery scheduling -----

    private synchronized void scheduleRecovery() {
        if (destroying) return;

        cancelPendingRecovery();

        if (!props.isRecoveryEnabled()) {
            log.debug("Connection recovery is disabled");
            return;
        }

        // Check circuit breaker
        if (!circuitBreaker.allowsRequest()) {
            log.warn("Circuit breaker is OPEN, recovery attempt blocked. State: {}, Failures: {}",
                    circuitBreaker.getState(), circuitBreaker.getConsecutiveFailures());
            if (recoveryState.transitionTo(RecoveryState.State.FAILED)) {
                long delayMs = props.getRecoveryInterval().toMillis();
                pendingRecoveryTask = scheduler.schedule(this::scheduleRecovery,
                        delayMs, TimeUnit.MILLISECONDS);
            }
            return;
        }

        // Check max attempts
        if (props.getMaxRecoveryAttempts() > 0
                && recoveryState.getRecoveryAttempts() >= props.getMaxRecoveryAttempts()) {
            log.error("Max recovery attempts ({}) reached. Scheduling reset.",
                    props.getMaxRecoveryAttempts());
            if (recoveryState.transitionTo(RecoveryState.State.FAILED)) {
                long resetDelay = props.getMaxRecoveryInterval().toMillis() * 2;
                pendingRecoveryTask = scheduler.schedule(() -> {
                    backoff.reset();
                    recoveryState.resetRecoveryAttempts();
                    circuitBreaker.forceClose();
                    log.info("Resetting recovery state after max attempts timeout");
                    scheduleRecovery();
                }, resetDelay, TimeUnit.MILLISECONDS);
            }
            return;
        }

        // Calculate delay with exponential backoff
        long delayMs = backoff.nextDelay().toMillis();
        recoveryState.incrementRecoveryAttempts();

        log.info("Scheduling recovery attempt {} in {}ms (state: {}, circuit: {})",
                recoveryState.getRecoveryAttempts(), delayMs,
                recoveryState.getCurrentState(), circuitBreaker.getState());

        pendingRecoveryTask = scheduler.schedule(this::attemptRecovery, delayMs, TimeUnit.MILLISECONDS);
    }

    private void attemptRecovery() {
        if (destroying) return;

        lastRecoveryAttemptStart = Instant.now();
        recoveryState.transitionTo(RecoveryState.State.RECOVERING);
        int attempt = recoveryState.getRecoveryAttempts();

        eventPublisher.publishRecoveryStarted(
                recoveryState.getCurrentConnectionName(), attempt);

        try {
            if (connectionFactory == null) {
                throw new IllegalStateException("Connection factory supplier not set");
            }

            Connection connection = connectionFactory.get();

            // Verify the connection actually works
            if (connection == null || !connection.isOpen()) {
                throw new IllegalStateException("Connection is null or not open after creation");
            }

            long durationMs = Duration.between(lastRecoveryAttemptStart, Instant.now()).toMillis();

            recoveryState.transitionTo(RecoveryState.State.HEALTHY);
            recoveryState.incrementTotalRecoveries();
            backoff.reset();
            circuitBreaker.recordSuccess();

            eventPublisher.publishRecoverySuccess(
                    recoveryState.getCurrentConnectionName(), attempt, durationMs);

            log.info("Connection recovery SUCCEEDED: connection={}, attempt={}, duration={}ms, totalRecoveries={}",
                    recoveryState.getCurrentConnectionName(), attempt, durationMs,
                    recoveryState.getTotalRecoveries());

        } catch (Exception e) {
            long durationMs = Duration.between(lastRecoveryAttemptStart, Instant.now()).toMillis();
            String reason = e.getClass().getSimpleName() + ": " + e.getMessage();

            circuitBreaker.recordFailure();
            recoveryState.transitionTo(RecoveryState.State.DEGRADED);

            eventPublisher.publishRecoveryFailure(
                    recoveryState.getCurrentConnectionName(), attempt, reason, durationMs);

            log.warn("Connection recovery FAILED: attempt={}, reason={}, duration={}ms, circuitState={}",
                    attempt, reason, durationMs, circuitBreaker.getState());

            scheduleRecovery();
        }
    }

    private void cancelPendingRecovery() {
        if (pendingRecoveryTask != null && !pendingRecoveryTask.isDone()) {
            pendingRecoveryTask.cancel(false);
            pendingRecoveryTask = null;
        }
    }

    private String extractConnectionName(Connection connection) {
        if (connection == null) return "unknown";
        try {
            return connection.toString();
        } catch (Exception e) {
            return "unknown";
        }
    }

    /**
     * Destroy the manager, shutting down the scheduler.
     */
    public void destroy() {
        destroying = true;
        cancelPendingRecovery();
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("ConnectionRecoveryManager destroyed");
    }

    // ----- Getters -----

    public RecoveryState getRecoveryState() {
        return recoveryState;
    }

    public Instant getLastRecoveryAttemptStart() {
        return lastRecoveryAttemptStart;
    }

    public boolean isHealthy() {
        return recoveryState.isHealthy();
    }
}
