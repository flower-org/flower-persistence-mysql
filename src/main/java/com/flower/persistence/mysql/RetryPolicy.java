package com.flower.persistence.mysql;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * How {@link MySqlFlowStore} retries a write's transaction that rolled back because of a conflict (MySQL error
 * 1213: a deadlock, or a Galera certification conflict): at most {@code maxAttempts} attempts in all, waiting a
 * random time ("full jitter") of up to {@code baseBackoff * 2^(attempt - 1)}, capped at {@code maxBackoff}, before
 * each retry.
 */
public record RetryPolicy(int maxAttempts, Duration baseBackoff, Duration maxBackoff) {
  /** 5 attempts, backing off up to 10, 20, 40 and 80 ms. */
  public static final RetryPolicy DEFAULT = new RetryPolicy(5, Duration.ofMillis(10), Duration.ofMillis(200));

  /** One attempt: conflicts fail the write. */
  public static final RetryPolicy NONE = new RetryPolicy(1, Duration.ZERO, Duration.ZERO);

  public RetryPolicy {
    Objects.requireNonNull(baseBackoff, "baseBackoff");
    Objects.requireNonNull(maxBackoff, "maxBackoff");
    if (maxAttempts < 1) {
      throw new IllegalArgumentException("maxAttempts must be at least 1: " + maxAttempts);
    }
    if (baseBackoff.isNegative() || maxBackoff.isNegative()) {
      throw new IllegalArgumentException("Backoffs must not be negative: " + baseBackoff + ", " + maxBackoff);
    }
  }

  /** The longest wait before retrying after attempt {@code attempt} (1 for the first) failed, in milliseconds. */
  long maxBackoffMillis(int attempt) {
    long base = baseBackoff.toMillis();
    long cap = maxBackoff.toMillis();
    int shift = Math.min(attempt - 1, 30);
    long backoff = base > (cap >> shift) ? cap : base << shift;
    return Math.min(backoff, cap);
  }

  /** A random wait before retrying after attempt {@code attempt} failed, in milliseconds. */
  long backoffMillis(int attempt) {
    long max = maxBackoffMillis(attempt);
    return max == 0 ? 0 : ThreadLocalRandom.current().nextLong(max + 1);
  }
}
