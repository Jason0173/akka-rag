package edu.neu.akkarag.query;

import java.util.List;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.ai.vectorstore.filter.FilterExpressionBuilder;

/**
 * Runs the vector similarity search for one question. Blocking (database and embedding call), so it runs
 * on the blocking-io dispatcher. Errors are reported back as a message rather than thrown.
 */
public final class RetrieverActor {

    public record Retrieve(String question, String repo, int topK, ActorRef<Reply> replyTo) {
    }

    public sealed interface Reply permits Retrieved, RetrievalFailed {
    }

    public record Retrieved(List<RetrievedChunk> chunks) implements Reply {
    }

    public record RetrievalFailed(String reason) implements Reply {
    }

    private RetrieverActor() {
    }

    public static Behavior<Retrieve> create(VectorStore vectorStore) {
        return Behaviors.setup(ctx -> Behaviors.receiveMessage(msg -> {
            try {
                SearchRequest.Builder req = SearchRequest.builder().query(msg.question()).topK(msg.topK());
                if (msg.repo() != null && !msg.repo().isBlank()) {
                    req.filterExpression(new FilterExpressionBuilder().eq("repo", msg.repo()).build());
                }
                List<Document> docs = vectorStore.similaritySearch(req.build());
                List<RetrievedChunk> chunks = docs == null ? List.of() : docs.stream()
                        .map(d -> new RetrievedChunk(
                                String.valueOf(d.getMetadata().getOrDefault("path", "?")),
                                String.valueOf(d.getMetadata().getOrDefault("url", "")),
                                String.valueOf(d.getMetadata().getOrDefault("type", "doc")),
                                d.getScore(),
                                d.getText()))
                        .toList();
                msg.replyTo().tell(new Retrieved(chunks));
            } catch (RuntimeException e) {
                ctx.getLog().warn("Retrieval failed: {}", e.getMessage());
                msg.replyTo().tell(new RetrievalFailed(e.getMessage()));
            }
            return Behaviors.same();
        }));
    }
}
