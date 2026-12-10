package edu.neu.akkarag.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import akka.actor.testkit.typed.javadsl.ActorTestKit;
import akka.actor.testkit.typed.javadsl.TestProbe;
import akka.actor.typed.ActorRef;
import edu.neu.akkarag.offline.HashingEmbeddingModel;
import edu.neu.akkarag.source.DocumentSource;
import edu.neu.akkarag.source.IngestSpec;
import edu.neu.akkarag.source.SourceDocument;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.SimpleVectorStore;
import org.springframework.ai.vectorstore.VectorStore;

class IngestionCoordinatorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();

    @AfterAll
    static void shutdown() {
        testKit.shutdownTestKit();
    }

    private static List<SourceDocument> docs(String repo, int count) {
        List<SourceDocument> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            out.add(new SourceDocument(repo, "docs/page" + i + ".md", "doc", "https://example/" + i,
                    ("Page " + i + " explains cluster singletons and backoff supervision. ").repeat(20)));
        }
        return out;
    }

    private static IngestionCoordinator.Settings settings() {
        return new IngestionCoordinator.Settings(2, 4, Duration.ofSeconds(5), 5,
                Duration.ofMillis(50), Duration.ofMillis(200), new Chunker(400, 50));
    }

    private static JobStatus awaitFinished(ActorRef<IngestionCoordinator.Command> coordinator, String jobId) {
        TestProbe<Optional<JobStatus>> probe = testKit.createTestProbe();
        return probe.awaitAssert(Duration.ofSeconds(15), Duration.ofMillis(100), () -> {
            coordinator.tell(new IngestionCoordinator.GetStatus(jobId, probe.getRef()));
            JobStatus s = probe.receiveMessage().orElseThrow();
            assertThat(s.finishedAt()).as("job finished").isNotNull();
            return s;
        });
    }

    private static String start(ActorRef<IngestionCoordinator.Command> coordinator, String repo) {
        TestProbe<IngestionCoordinator.JobAccepted> accepted = testKit.createTestProbe();
        coordinator.tell(new IngestionCoordinator.StartIngestion(
                new IngestSpec(repo, null, false, 100, 0, true), accepted.getRef()));
        return accepted.receiveMessage().jobId();
    }

    @Test
    void ingestsAllChunksIntoTheVectorStore() {
        VectorStore store = SimpleVectorStore.builder(new HashingEmbeddingModel(64)).build();
        DocumentSource source = spec -> docs(spec.repo(), 3);
        var coordinator = testKit.spawn(IngestionCoordinator.create(settings(), source, store, FaultInjector.none()));

        JobStatus status = awaitFinished(coordinator, start(coordinator, "o/happy"));

        assertThat(status.state()).isEqualTo(JobStatus.State.DONE);
        assertThat(status.documents()).isEqualTo(3);
        assertThat(status.chunks()).isGreaterThan(3);
        assertThat(status.chunksStored()).isEqualTo(status.chunks());
        assertThat(status.retries()).isZero();
        List<Document> found = store.similaritySearch(SearchRequest.builder().query("cluster singleton").topK(100).build());
        assertThat(found).hasSize(status.chunks());
    }

    @Test
    void rateLimitedEmbedderIsRestartedWithBackoffAndNoChunkIsLost() {
        VectorStore store = SimpleVectorStore.builder(new HashingEmbeddingModel(64)).build();
        DocumentSource source = spec -> docs(spec.repo(), 4);
        // The first 3 embedding calls fail with a simulated HTTP 429.
        FaultInjector faults = new FaultInjector(0.0, 3);
        var coordinator = testKit.spawn(IngestionCoordinator.create(settings(), source, store, faults));

        JobStatus status = awaitFinished(coordinator, start(coordinator, "o/flaky"));

        assertThat(status.state()).isEqualTo(JobStatus.State.DONE);
        assertThat(status.retries()).isEqualTo(3);
        assertThat(status.failedBatches()).isEmpty();
        assertThat(status.chunksStored()).isEqualTo(status.chunks());
        assertThat(store.similaritySearch(SearchRequest.builder().query("backoff").topK(1000).build()))
                .hasSize(status.chunks());
    }

    @Test
    void batchGivesUpAfterMaxAttempts() {
        VectorStore store = SimpleVectorStore.builder(new HashingEmbeddingModel(64)).build();
        DocumentSource source = spec -> docs(spec.repo(), 1);
        FaultInjector alwaysFails = new FaultInjector(1.0, 0);
        var coordinator = testKit.spawn(IngestionCoordinator.create(settings(), source, store, alwaysFails));

        JobStatus status = awaitFinished(coordinator, start(coordinator, "o/down"));

        assertThat(status.state()).isEqualTo(JobStatus.State.DONE_WITH_ERRORS);
        assertThat(status.failedBatches()).isNotEmpty();
        assertThat(status.chunksStored()).isZero();
    }

    @Test
    void fetchFailureMarksJobFailedAndNextJobStillRuns() {
        VectorStore store = SimpleVectorStore.builder(new HashingEmbeddingModel(64)).build();
        AtomicInteger calls = new AtomicInteger();
        DocumentSource source = spec -> {
            if (calls.getAndIncrement() == 0) {
                throw new java.io.IOException("GitHub returned HTTP 404");
            }
            return docs(spec.repo(), 1);
        };
        var coordinator = testKit.spawn(IngestionCoordinator.create(settings(), source, store, FaultInjector.none()));

        String first = start(coordinator, "o/missing");
        String second = start(coordinator, "o/present");

        JobStatus failed = awaitFinished(coordinator, first);
        assertThat(failed.state()).isEqualTo(JobStatus.State.FAILED);
        assertThat(failed.error()).contains("404");
        assertThat(awaitFinished(coordinator, second).state()).isEqualTo(JobStatus.State.DONE);
    }
}
