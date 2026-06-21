package com.zyl.rabbitmq.circuit;

/**
 * States for the connection circuit breaker.
 */
public enum CircuitState {

    /**
     * Circuit is closed — requests flow normally.
     */
    CLOSED,

    /**
     * Circuit is open — requests are blocked.
     */
    OPEN,

    /**
     * Circuit is half-open — a limited number of probe requests are allowed.
     */
    HALF_OPEN
}
