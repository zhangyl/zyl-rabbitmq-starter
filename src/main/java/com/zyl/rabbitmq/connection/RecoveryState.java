package com.zyl.rabbitmq.connection;

import java.time.Instant;

/**
 * State holder for connection recovery lifecycle.
 *
 * State transitions:
 * <pre>
 *   HEALTHY → DEGRADED (connection lost / heartbeat timeout)
 *   DEGRADED → RECOVERING (backoff timer fires)
 *   RECOVERING → HEALTHY (successful connection + channel verification)
 *   RECOVERING → DEGRADED (recovery attempt fails, backoff again)
 *   DEGRADED → ZOMBIE_DETECTED (health probe fails on an apparently-open connection)
 *   ZOMBIE_DETECTED → RECOVERING (force-close zombie, start fresh recovery)
 *   RECOVERING → FAILED (circuit breaker opens)
 *   FAILED → RECOVERING (external reset or circuit half-open timeout)
 * </pre>
 */
public class RecoveryState {

    /**
     * Possible states of the connection recovery lifecycle.
     */
    public enum State {
        /** Connection is healthy and operational. */
        HEALTHY,
        /** Connection is lost or degraded, awaiting recovery. */
        DEGRADED,
        /** Recovery is actively being attempted. */
        RECOVERING,
        /** A zombie connection has been detected (appears open but is dead). */
        ZOMBIE_DETECTED,
        /** Recovery has failed and circuit breaker is open. */
        FAILED
    }

    private volatile State currentState;
    private volatile Instant stateChangedAt;
    private volatile String currentConnectionName;
    private volatile int recoveryAttempts;
    private volatile int totalRecoveries;

    public RecoveryState() {
        this.currentState = State.HEALTHY;
        this.stateChangedAt = Instant.now();
        this.recoveryAttempts = 0;
        this.totalRecoveries = 0;
    }

    /**
     * Attempt to transition to the target state.
     *
     * @param targetState the state to transition to
     * @return true if the transition was valid and performed
     */
    public synchronized boolean transitionTo(State targetState) {
        if (!isValidTransition(currentState, targetState)) {
            return false;
        }
        currentState = targetState;
        stateChangedAt = Instant.now();
        return true;
    }

    /**
     * Force a state transition, bypassing validation.
     * Use only for external resets.
     */
    public synchronized void forceTransition(State targetState) {
        currentState = targetState;
        stateChangedAt = Instant.now();
    }

    private boolean isValidTransition(State from, State to) {
        if (from == to) return false;
        switch (from) {
            case HEALTHY:
                return to == State.DEGRADED || to == State.FAILED;
            case DEGRADED:
                return to == State.RECOVERING || to == State.ZOMBIE_DETECTED;
            case RECOVERING:
                return to == State.HEALTHY || to == State.DEGRADED || to == State.FAILED;
            case ZOMBIE_DETECTED:
                return to == State.RECOVERING || to == State.FAILED;
            case FAILED:
                return to == State.RECOVERING;
            default:
                return false;
        }
    }

    public State getCurrentState() {
        return currentState;
    }

    public Instant getStateChangedAt() {
        return stateChangedAt;
    }

    public String getCurrentConnectionName() {
        return currentConnectionName;
    }

    public void setCurrentConnectionName(String currentConnectionName) {
        this.currentConnectionName = currentConnectionName;
    }

    public int getRecoveryAttempts() {
        return recoveryAttempts;
    }

    public void incrementRecoveryAttempts() {
        this.recoveryAttempts++;
    }

    public void resetRecoveryAttempts() {
        this.recoveryAttempts = 0;
    }

    public int getTotalRecoveries() {
        return totalRecoveries;
    }

    public void incrementTotalRecoveries() {
        this.totalRecoveries++;
    }

    public boolean isHealthy() {
        return currentState == State.HEALTHY;
    }

    @Override
    public String toString() {
        return "RecoveryState{" +
                "state=" + currentState +
                ", changedAt=" + stateChangedAt +
                ", connection='" + currentConnectionName + '\'' +
                ", attempts=" + recoveryAttempts +
                ", totalRecoveries=" + totalRecoveries +
                '}';
    }
}
