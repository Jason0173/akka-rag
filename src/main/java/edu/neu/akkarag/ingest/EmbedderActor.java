package edu.neu.akkarag.ingest;

import java.time.Duration;
import java.util.List;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.SupervisorStrategy;
import akka.actor.typed.javadsl.Behaviors;
import org.springframework.ai.retry.NonTransientAiException;
import org.springframework.ai.vectorstore.VectorStore;

/**
 * Embeds a batch of chunks and writes them to the vector store.
 *
 * <p>{@code VectorStore.add} calls the embedding model and then inserts the rows. When that call fails with a
 * temporary error (HTTP 429, a timeout, a dropped connection) the actor first tells the coordinator, so the
 * batch is queued again and no document is lost, and then throws {@link BackoffRequested}. The supervisor
 * built in {@link #create} restarts the actor after an exponential backoff delay; messages that arrive in the
 * meantime are stashed and handled after the restart. A permanent error (bad request, wrong API key) is
 * reported without a restart, because retrying would not help.
 *
 * <p>This actor blocks while the HTTP call runs, so it must run on the blocking-io dispatcher.
 */
public final class EmbedderActor {

    public record EmbedBatch(List<Chunk> chunks, ActorRef<Reply> replyTo) {
    }

    public sealed interface Reply permits Stored, Failed {
    }

    public record Stored(int count) implements Reply {
    }

    public record Failed(boolean retryable, String reason) implements Reply {
    }

    /** Thrown on purpose so that the supervisor applies the backoff. */
    public static final class BackoffRequested extends RuntimeException {
        public BackoffRequested(Throwable cause) {
            super("Embedding call failed, backing off: " + cause.getMessage(), cause);
        }
    }

    private EmbedderActor() {
    }

    public static Behavior<EmbedBatch> create(VectorStore vectorStore, FaultInjector faults,
                                              Duration minBackoff, Duration maxBackoff) {
        return Behaviors.supervise(active(vectorStore, faults))
                .onFailure(BackoffRequested.class,
                        SupervisorStrategy.restartWithBackoff(minBackoff, maxBackoff, 0.2)
                                .withLogLevel(org.slf4j.event.Level.WARN));
    }

    private static Behavior<EmbedBatch> active(VectorStore vectorStore, FaultInjector faults) {
        return Behaviors.setup(ctx -> Behaviors.receiveMessage(msg -> {
            try {
                faults.maybeFail("embedding");
                vectorStore.add(msg.chunks().stream().map(Chunk::toDocument).toList());
                msg.replyTo().tell(new Stored(msg.chunks().size()));
            } catch (NonTransientAiException | IllegalArgumentException e) {
                ctx.getLog().error("Permanent embedding failure: {}", e.getMessage());
                msg.replyTo().tell(new Failed(false, e.getMessage()));
            } catch (RuntimeException e) {
                ctx.getLog().warn("Temporary embedding failure: {}", e.getMessage());
                msg.replyTo().tell(new Failed(true, e.getMessage()));
                throw new BackoffRequested(e);
            }
            return Behaviors.same();
        }));
    }
}
