package edu.neu.akkarag.ingest;

import java.util.List;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import edu.neu.akkarag.source.SourceDocument;

/** Turns raw documents into chunks. Stateless, so a failure is simply restarted by the parent's supervisor. */
public final class ChunkerActor {

    public record ChunkDocuments(List<SourceDocument> documents, ActorRef<Chunked> replyTo) {
    }

    public record Chunked(List<Chunk> chunks) {
    }

    private ChunkerActor() {
    }

    public static Behavior<ChunkDocuments> create(Chunker chunker) {
        return Behaviors.receiveMessage(msg -> {
            msg.replyTo().tell(new Chunked(chunker.chunkAll(msg.documents())));
            return Behaviors.same();
        });
    }
}
