package edu.neu.akkarag.config;

import java.nio.file.Path;
import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Application settings, bound from the {@code app.*} section of application.yml.
 * Every value can be overridden with an environment variable (see application.yml).
 */
@ConfigurationProperties(prefix = "app")
public record AppProperties(
        @DefaultValue Ingest ingest,
        @DefaultValue Chunking chunking,
        @DefaultValue Query query,
        @DefaultValue Fault fault,
        @DefaultValue GitHub github,
        @DefaultValue("./data/cache") Path cacheDir,
        @DefaultValue("true") boolean localSourcesEnabled) {

    /** Ingestion pipeline limits. */
    public record Ingest(
            @DefaultValue("4") int maxConcurrentBatches,
            @DefaultValue("8") int batchSize,
            @DefaultValue("60s") Duration batchTimeout,
            @DefaultValue("5") int maxAttemptsPerBatch,
            @DefaultValue("500ms") Duration backoffMin,
            @DefaultValue("10s") Duration backoffMax) {
    }

    /** Text chunking. Sizes are in characters. */
    public record Chunking(
            @DefaultValue("1200") int maxChars,
            @DefaultValue("200") int overlapChars) {
    }

    /** Query path. */
    public record Query(
            @DefaultValue("5") int defaultTopK,
            @DefaultValue("10s") Duration retrieveTimeout,
            @DefaultValue("60s") Duration generateTimeout,
            @DefaultValue("4") int retrieverPoolSize,
            @DefaultValue("4") int generatorPoolSize) {
    }

    /** Fault injection for the demo. Rates are between 0.0 and 1.0. */
    public record Fault(
            @DefaultValue("0.0") double embeddingFailureRate,
            @DefaultValue("0") int embeddingFailFirst,
            @DefaultValue("0.0") double llmFailureRate) {
    }

    /** GitHub REST API. The token is optional; without it GitHub allows 60 requests per hour. */
    public record GitHub(
            @DefaultValue("https://api.github.com") String apiUrl,
            @DefaultValue("") String token,
            @DefaultValue("100") int maxFiles,
            @DefaultValue("50") int maxIssues) {
    }
}
