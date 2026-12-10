package edu.neu.akkarag.query;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;

/**
 * One short-lived actor per question (the per-request child pattern). It asks the retriever for context,
 * then the generator for the answer, replies once and stops. A timeout or a failed step ends only this
 * session with a controlled error; other questions are not affected.
 */
public final class QuerySession {

    public record Settings(Duration retrieveTimeout, Duration generateTimeout) {
    }

    sealed interface Command permits RetrievalDone, GenerationDone {
    }

    private record RetrievalDone(RetrieverActor.Reply reply, Throwable error) implements Command {
    }

    private record GenerationDone(GeneratorActor.Reply reply, Throwable error) implements Command {
    }

    private QuerySession() {
    }

    public static Behavior<Command> create(QueryGateway.Ask ask,
                                           ActorRef<RetrieverActor.Retrieve> retriever,
                                           ActorRef<GeneratorActor.Generate> generator,
                                           Settings settings) {
        return Behaviors.setup(ctx -> {
            long started = System.currentTimeMillis();
            ctx.ask(RetrieverActor.Reply.class, retriever, settings.retrieveTimeout(),
                    replyTo -> new RetrieverActor.Retrieve(ask.question(), ask.repo(), ask.topK(), replyTo),
                    RetrievalDone::new);
            return waitingForRetrieval(ctx, ask, generator, settings, started);
        });
    }

    private static Behavior<Command> waitingForRetrieval(ActorContext<Command> ctx, QueryGateway.Ask ask,
                                                         ActorRef<GeneratorActor.Generate> generator,
                                                         Settings settings, long started) {
        return Behaviors.receive(Command.class)
                .onMessage(RetrievalDone.class, done -> {
                    if (done.error() != null) {
                        return fail(ask, started, "Retrieval timed out after " + settings.retrieveTimeout().toSeconds() + "s");
                    }
                    if (done.reply() instanceof RetrieverActor.RetrievalFailed f) {
                        return fail(ask, started, "Retrieval failed: " + f.reason());
                    }
                    List<RetrievedChunk> chunks = ((RetrieverActor.Retrieved) done.reply()).chunks();
                    if (chunks.isEmpty()) {
                        ask.replyTo().tell(new QueryResult(true, ask.question(),
                                "I could not find anything about this in the ingested documents"
                                        + (ask.repo() != null ? " for " + ask.repo() : "") + ".",
                                List.of(), null, System.currentTimeMillis() - started));
                        return Behaviors.stopped();
                    }
                    ctx.ask(GeneratorActor.Reply.class, generator, settings.generateTimeout(),
                            replyTo -> new GeneratorActor.Generate(ask.question(), ask.repo(), chunks, replyTo),
                            GenerationDone::new);
                    return waitingForAnswer(ask, chunks, settings, started);
                })
                .build();
    }

    private static Behavior<Command> waitingForAnswer(QueryGateway.Ask ask, List<RetrievedChunk> chunks,
                                                      Settings settings, long started) {
        return Behaviors.receive(Command.class)
                .onMessage(GenerationDone.class, done -> {
                    if (done.error() != null) {
                        return fail(ask, started, "The language model did not answer within "
                                + settings.generateTimeout().toSeconds() + "s");
                    }
                    if (done.reply() instanceof GeneratorActor.GenerationFailed f) {
                        return fail(ask, started, "The language model call failed: " + f.reason());
                    }
                    String answer = ((GeneratorActor.Generated) done.reply()).answer();
                    ask.replyTo().tell(new QueryResult(true, ask.question(), answer, sources(chunks), null,
                            System.currentTimeMillis() - started));
                    return Behaviors.stopped();
                })
                .build();
    }

    private static Behavior<Command> fail(QueryGateway.Ask ask, long started, String error) {
        ask.replyTo().tell(QueryResult.failed(ask.question(), error, System.currentTimeMillis() - started));
        return Behaviors.stopped();
    }

    private static List<QueryResult.Source> sources(List<RetrievedChunk> chunks) {
        List<QueryResult.Source> out = new ArrayList<>();
        for (int i = 0; i < chunks.size(); i++) {
            RetrievedChunk c = chunks.get(i);
            String text = c.text().replaceAll("\\s+", " ").strip();
            out.add(new QueryResult.Source(i + 1, c.path(), c.url(), c.type(), c.score(),
                    text.length() > 200 ? text.substring(0, 200) + "..." : text));
        }
        return out;
    }
}
