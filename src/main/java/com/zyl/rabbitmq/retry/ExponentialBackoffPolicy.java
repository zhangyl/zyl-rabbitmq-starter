package com.zyl.rabbitmq.retry;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Exponential backoff policy with jitter.
 *
 * Delay calculation:
 * <pre>
 *   base = min(initialInterval * multiplier^attempt, maxInterval)
 *   delay = base * (0.5 + random * 0.5)  // jitter 50%-100% of base
 * </pre>
 *
 * The jitter prevents thundering herd problems when multiple connections
 * recover simultaneously.
 */
public class ExponentialBackoffPolicy {

    private final Duration initialInterval;
    private final Duration maxInterval;
    private final double multiplier;
    private final ThreadLocalRandom random = ThreadLocalRandom.current();

    private int attempt = 0;

    /**
     * @param initialInterval the initial delay before first retry
     * @param maxInterval     the maximum delay cap
     * @param multiplier      the exponential multiplier
     */
    public ExponentialBackoffPolicy(Duration initialInterval, Duration maxInterval, double multiplier) {
        this.initialInterval = initialInterval;
        this.maxInterval = maxInterval;
        this.multiplier = multiplier;
    }

    /**
     * Calculate and return the next delay with jitter.
     * This method advances the internal attempt counter.
     *
     * @return the next delay duration
     */
    public Duration nextDelay() {
        int currentAttempt = attempt++;
        long baseMs = (long) (initialInterval.toMillis() * Math.pow(multiplier, currentAttempt));
        long cappedMs = Math.min(baseMs, maxInterval.toMillis());
        // Apply jitter: 50%-100% of computed delay to prevent thundering herd
        long jitteredMs = (long) (cappedMs * (0.5 + random.nextDouble() * 0.5));
        return Duration.ofMillis(Math.max(100, jitteredMs)); // minimum 100ms
    }

    /**
     * Peek at the next delay without advancing the attempt counter.
     */
    public Duration peekNextDelay() {
        long baseMs = (long) (initialInterval.toMillis() * Math.pow(multiplier, attempt));
        long cappedMs = Math.min(baseMs, maxInterval.toMillis());
        return Duration.ofMillis(cappedMs);
    }

    /**
     * Reset the attempt counter to start a fresh backoff sequence.
     */
    public void reset() {
        attempt = 0;
    }

    public int getAttempts() {
        return attempt;
    }

    @Override
    public String toString() {
        return "ExponentialBackoffPolicy{" +
                "initial=" + initialInterval +
                ", max=" + maxInterval +
                ", multiplier=" + multiplier +
                ", attempts=" + attempt +
                '}';
    }
}
