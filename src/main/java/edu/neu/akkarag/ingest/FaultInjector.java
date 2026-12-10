package edu.neu.akkarag.ingest;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.ai.retry.TransientAiException;

/**
 * Simulates an overloaded model API for the demo. When it fires it throws the same exception type that
 * Spring AI throws for a real HTTP 429, so the actors handle it exactly like a real rate limit.
 */
public class FaultInjector {

    private final double failureRate;
    private final AtomicInteger failFirst;

    public FaultInjector(double failureRate, int failFirst) {
        this.failureRate = failureRate;
        this.failFirst = new AtomicInteger(Math.max(0, failFirst));
    }

    public static FaultInjector none() {
        return new FaultInjector(0.0, 0);
    }

    public void maybeFail(String what) {
        boolean fire = failFirst.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0
                || (failureRate > 0 && ThreadLocalRandom.current().nextDouble() < failureRate);
        if (fire) {
            throw new TransientAiException("Simulated HTTP 429 Too Many Requests from the " + what + " API (fault injection)");
        }
    }
}
