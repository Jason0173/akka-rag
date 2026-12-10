package edu.neu.akkarag.ingest;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.DispatcherSelector;
import akka.actor.typed.SupervisorStrategy;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;
import akka.actor.typed.javadsl.Routers;
import edu.neu.akkarag.ingest.JobStatus.State;
import edu.neu.akkarag.source.DocumentSource;
import edu.neu.akkarag.source.IngestSpec;
import edu.neu.akkarag.source.SourceDocument;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.ai.vectorstore.filter.FilterExpressionBuilder;

/**
 * Owns the ingestion queue and the global limit on concurrent embedding calls.
 *
 * <p>In the running application this actor is started as a Cluster Singleton, so there is exactly one of it in
 * the cluster no matter how many nodes join. Jobs run one at a time:
 * <ol>
 *   <li>FETCHING: the document source runs on the blocking dispatcher and the result is piped back to this actor.</li>
 *   <li>CHUNKING: the documents are sent to the {@link ChunkerActor} (ask with timeout).</li>
 *   <li>EMBEDDING: the chunks are cut into batches and sent to a pool of {@link EmbedderActor}s, never more than
 *       {@code maxConcurrentBatches} at once. Replies are collected here (fan-in). A batch that fails with a
 *       temporary error or times out goes back on the queue until it reaches {@code maxAttemptsPerBatch}.</li>
 * </ol>
 */
public class IngestionCoordinator extends AbstractBehavior<IngestionCoordinator.Command> {

    public static final String BLOCKING_DISPATCHER = "blocking-io-dispatcher";

    // ------------------------------------------------------------------ protocol

    public sealed interface Command permits StartIngestion, GetStatus, ListJobs, Fetched, FetchFailed,
            ChunkingDone, BatchFinished {
    }

    public record StartIngestion(IngestSpec spec, ActorRef<JobAccepted> replyTo) implements Command {
    }

    public record JobAccepted(String jobId, String repo, int queuedAhead) {
    }

    public record GetStatus(String jobId, ActorRef<Optional<JobStatus>> replyTo) implements Command {
    }

    public record ListJobs(ActorRef<List<JobStatus>> replyTo) implements Command {
    }

    private record Fetched(String jobId, List<SourceDocument> documents) implements Command {
    }

    private record FetchFailed(String jobId, String reason) implements Command {
    }

    private record ChunkingDone(String jobId, List<Chunk> chunks, String error) implements Command {
    }

    private record BatchFinished(String jobId, int batchNo, EmbedderActor.Reply reply) implements Command {
    }

    public record Settings(int maxConcurrentBatches, int batchSize, Duration batchTimeout, int maxAttemptsPerBatch,
                           Duration backoffMin, Duration backoffMax, Chunker chunker) {
    }

    // ------------------------------------------------------------------ state

    private record Batch(int no, List<Chunk> chunks, int attempts) {
    }

    private static final class Job {
        final String id;
        final IngestSpec spec;
        final Instant createdAt = Instant.now();
        State state = State.QUEUED;
        int documents;
        int chunks;
        int batchesTotal;
        int batchesDone;
        int chunksStored;
        int retries;
        final List<String> failedBatches = new ArrayList<>();
        String error;
        Instant finishedAt;
        final Deque<Batch> pending = new ArrayDeque<>();
        final Map<Integer, Batch> inFlight = new HashMap<>();

        Job(String id, IngestSpec spec) {
            this.id = id;
            this.spec = spec;
        }

        JobStatus snapshot() {
            return new JobStatus(id, spec.repo(), state, documents, chunks, batchesTotal, batchesDone, chunksStored,
                    retries, List.copyOf(failedBatches), error, createdAt, finishedAt);
        }
    }

    private final Settings settings;
    private final DocumentSource source;
    private final VectorStore vectorStore;
    private final Executor blockingExecutor;
    private final ActorRef<ChunkerActor.ChunkDocuments> chunker;
    private final ActorRef<EmbedderActor.EmbedBatch> embedders;

    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final Deque<String> queue = new ArrayDeque<>();
    private Job active;

    public static Behavior<Command> create(Settings settings, DocumentSource source, VectorStore vectorStore,
                                           FaultInjector faults) {
        return Behaviors.setup(ctx -> new IngestionCoordinator(ctx, settings, source, vectorStore, faults));
    }

    private IngestionCoordinator(ActorContext<Command> ctx, Settings settings, DocumentSource source,
                                 VectorStore vectorStore, FaultInjector faults) {
        super(ctx);
        this.settings = settings;
        this.source = source;
        this.vectorStore = vectorStore;
        DispatcherSelector blocking = DispatcherSelector.fromConfig(BLOCKING_DISPATCHER);
        this.blockingExecutor = ctx.getSystem().dispatchers().lookup(blocking);

        this.chunker = ctx.spawn(
                Behaviors.supervise(ChunkerActor.create(settings.chunker())).onFailure(SupervisorStrategy.restart()),
                "chunker");

        // A pool of embedders. Each routee has its own backoff supervisor, so one rate-limited routee
        // pauses while the others keep working.
        Behavior<EmbedderActor.EmbedBatch> embedder =
                EmbedderActor.create(vectorStore, faults, settings.backoffMin(), settings.backoffMax());
        this.embedders = ctx.spawn(
                Routers.pool(settings.maxConcurrentBatches(), embedder)
                        .withRoundRobinRouting()
                        .withRouteeProps(blocking),
                "embedders");
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
                .onMessage(StartIngestion.class, this::onStart)
                .onMessage(GetStatus.class, this::onGetStatus)
                .onMessage(ListJobs.class, this::onListJobs)
                .onMessage(Fetched.class, this::onFetched)
                .onMessage(FetchFailed.class, this::onFetchFailed)
                .onMessage(ChunkingDone.class, this::onChunkingDone)
                .onMessage(BatchFinished.class, this::onBatchFinished)
                .build();
    }

    // ------------------------------------------------------------------ public commands

    private Behavior<Command> onStart(StartIngestion msg) {
        String jobId = UUID.randomUUID().toString();
        jobs.put(jobId, new Job(jobId, msg.spec()));
        int ahead = queue.size() + (active != null ? 1 : 0);
        queue.addLast(jobId);
        msg.replyTo().tell(new JobAccepted(jobId, msg.spec().repo(), ahead));
        getContext().getLog().info("Ingestion job {} queued for {} ({} ahead)", jobId, msg.spec().repo(), ahead);
        startNextIfIdle();
        return this;
    }

    private Behavior<Command> onGetStatus(GetStatus msg) {
        msg.replyTo().tell(Optional.ofNullable(jobs.get(msg.jobId())).map(Job::snapshot));
        return this;
    }

    private Behavior<Command> onListJobs(ListJobs msg) {
        msg.replyTo().tell(jobs.values().stream().map(Job::snapshot).toList());
        return this;
    }

    // ------------------------------------------------------------------ pipeline steps

    private void startNextIfIdle() {
        if (active != null || queue.isEmpty()) {
            return;
        }
        active = jobs.get(queue.pollFirst());
        active.state = State.FETCHING;
        String jobId = active.id;
        IngestSpec spec = active.spec;
        getContext().getLog().info("Job {}: fetching {}", jobId, spec.repo());

        // Blocking I/O runs on its own dispatcher; the result comes back to this actor as a message.
        CompletableFuture<List<SourceDocument>> fetch = CompletableFuture.supplyAsync(() -> {
            try {
                return source.fetch(spec);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new RuntimeException(e.getMessage(), e);
            }
        }, blockingExecutor).thenApplyAsync(docs -> {
            // Remove what an earlier run stored for this repo, so a re-run gives a clean index.
            if (!docs.isEmpty()) {
                vectorStore.delete(new FilterExpressionBuilder().eq("repo", spec.repo()).build());
            }
            return docs;
        }, blockingExecutor);

        getContext().pipeToSelf(fetch, (docs, err) -> err == null
                ? new Fetched(jobId, docs)
                : new FetchFailed(jobId, rootMessage(err)));
    }

    private Behavior<Command> onFetched(Fetched msg) {
        if (!isActive(msg.jobId())) {
            return this;
        }
        active.documents = msg.documents().size();
        if (msg.documents().isEmpty()) {
            return finish(State.FAILED, "No documents found to ingest");
        }
        active.state = State.CHUNKING;
        String jobId = active.id;
        getContext().ask(ChunkerActor.Chunked.class, chunker, Duration.ofSeconds(30),
                replyTo -> new ChunkerActor.ChunkDocuments(msg.documents(), replyTo),
                (res, err) -> err == null
                        ? new ChunkingDone(jobId, res.chunks(), null)
                        : new ChunkingDone(jobId, List.of(), rootMessage(err)));
        return this;
    }

    private Behavior<Command> onFetchFailed(FetchFailed msg) {
        if (!isActive(msg.jobId())) {
            return this;
        }
        getContext().getLog().warn("Job {}: fetch failed: {}", msg.jobId(), msg.reason());
        return finish(State.FAILED, "Fetching failed: " + msg.reason());
    }

    private Behavior<Command> onChunkingDone(ChunkingDone msg) {
        if (!isActive(msg.jobId())) {
            return this;
        }
        if (msg.error() != null) {
            return finish(State.FAILED, "Chunking failed: " + msg.error());
        }
        active.chunks = msg.chunks().size();
        int size = settings.batchSize();
        int no = 0;
        for (int i = 0; i < msg.chunks().size(); i += size) {
            active.pending.addLast(new Batch(no++, List.copyOf(msg.chunks().subList(i, Math.min(i + size, msg.chunks().size()))), 0));
        }
        active.batchesTotal = no;
        active.state = State.EMBEDDING;
        getContext().getLog().info("Job {}: {} documents -> {} chunks in {} batches",
                active.id, active.documents, active.chunks, active.batchesTotal);
        dispatchBatches();
        return checkDone();
    }

    /** Sends batches until the concurrency limit is reached. */
    private void dispatchBatches() {
        while (active.inFlight.size() < settings.maxConcurrentBatches() && !active.pending.isEmpty()) {
            Batch b = active.pending.pollFirst();
            Batch sent = new Batch(b.no(), b.chunks(), b.attempts() + 1);
            active.inFlight.put(sent.no(), sent);
            String jobId = active.id;
            getContext().ask(EmbedderActor.Reply.class, embedders, settings.batchTimeout(),
                    replyTo -> new EmbedderActor.EmbedBatch(sent.chunks(), replyTo),
                    (reply, err) -> new BatchFinished(jobId, sent.no(), err == null
                            ? reply
                            : new EmbedderActor.Failed(true, "timed out: " + rootMessage(err))));
        }
    }

    private Behavior<Command> onBatchFinished(BatchFinished msg) {
        if (!isActive(msg.jobId())) {
            return this;
        }
        Batch batch = active.inFlight.remove(msg.batchNo());
        if (batch == null) {
            return this;  // a late reply for a batch that already timed out and was re-sent
        }
        switch (msg.reply()) {
            case EmbedderActor.Stored stored -> {
                active.batchesDone++;
                active.chunksStored += stored.count();
            }
            case EmbedderActor.Failed failed when failed.retryable() && batch.attempts() < settings.maxAttemptsPerBatch() -> {
                active.retries++;
                active.pending.addLast(batch);
                getContext().getLog().info("Job {}: batch {} will be retried (attempt {} failed: {})",
                        active.id, batch.no(), batch.attempts(), failed.reason());
            }
            case EmbedderActor.Failed failed ->
                    active.failedBatches.add("batch " + batch.no() + ": " + failed.reason());
        }
        dispatchBatches();
        return checkDone();
    }

    private Behavior<Command> checkDone() {
        if (active != null && active.state == State.EMBEDDING
                && active.pending.isEmpty() && active.inFlight.isEmpty()) {
            return finish(active.failedBatches.isEmpty() ? State.DONE : State.DONE_WITH_ERRORS, null);
        }
        return this;
    }

    private Behavior<Command> finish(State state, String error) {
        active.state = state;
        active.error = error;
        active.finishedAt = Instant.now();
        getContext().getLog().info("Job {} finished: {} ({} of {} chunks stored, {} retries)",
                active.id, state, active.chunksStored, active.chunks, active.retries);
        active = null;
        startNextIfIdle();
        return this;
    }

    private boolean isActive(String jobId) {
        return active != null && active.id.equals(jobId);
    }

    private static String rootMessage(Throwable t) {
        Throwable c = t;
        while (c.getCause() != null && c.getCause() != c) {
            c = c.getCause();
        }
        return c.getMessage() != null ? c.getMessage() : c.getClass().getSimpleName();
    }
}
