package edu.neu.akkarag.ingest;

import java.time.Instant;
import java.util.List;

/** Snapshot of an ingestion job, returned by GET /ingest/{jobId}. */
public record JobStatus(
        String jobId,
        String repo,
        State state,
        int documents,
        int chunks,
        int batchesTotal,
        int batchesDone,
        int chunksStored,
        int retries,
        List<String> failedBatches,
        String error,
        Instant createdAt,
        Instant finishedAt) {

    public enum State {
        QUEUED, FETCHING, CHUNKING, EMBEDDING, DONE, DONE_WITH_ERRORS, FAILED
    }
}
