package edu.neu.akkarag.query;

import java.util.List;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import edu.neu.akkarag.ingest.FaultInjector;
import org.springframework.ai.chat.client.ChatClient;

/**
 * Calls the chat model through Spring AI's ChatClient. Blocking, so it runs on the blocking-io dispatcher.
 * A failed call is reported back to the session as {@link GenerationFailed}; the actor itself keeps running.
 */
public final class GeneratorActor {

    public record Generate(String question, String repo, List<RetrievedChunk> chunks, ActorRef<Reply> replyTo) {
    }

    public sealed interface Reply permits Generated, GenerationFailed {
    }

    public record Generated(String answer) implements Reply {
    }

    public record GenerationFailed(String reason) implements Reply {
    }

    private GeneratorActor() {
    }

    public static Behavior<Generate> create(ChatClient chatClient, FaultInjector faults) {
        return Behaviors.setup(ctx -> Behaviors.receiveMessage(msg -> {
            try {
                faults.maybeFail("LLM");
                String answer = chatClient.prompt()
                        .system(PromptBuilder.system(msg.repo() == null ? "(any)" : msg.repo()))
                        .user(PromptBuilder.user(msg.question(), msg.chunks()))
                        .call()
                        .content();
                msg.replyTo().tell(new Generated(answer == null ? "" : answer.strip()));
            } catch (RuntimeException e) {
                ctx.getLog().warn("LLM call failed: {}", e.getMessage());
                msg.replyTo().tell(new GenerationFailed(e.getMessage()));
            }
            return Behaviors.same();
        }));
    }
}
