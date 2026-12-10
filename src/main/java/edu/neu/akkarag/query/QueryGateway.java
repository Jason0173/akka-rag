package edu.neu.akkarag.query;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.DispatcherSelector;
import akka.actor.typed.SupervisorStrategy;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Routers;
import edu.neu.akkarag.ingest.FaultInjector;
import edu.neu.akkarag.ingest.IngestionCoordinator;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.vectorstore.VectorStore;

/**
 * Entry point for questions. Owns a pool of retrievers and a pool of generators and starts one
 * {@link QuerySession} child per question.
 */
public final class QueryGateway {

    public record Ask(String question, String repo, int topK, ActorRef<QueryResult> replyTo) {
    }

    public record Settings(int retrieverPoolSize, int generatorPoolSize, QuerySession.Settings session) {
    }

    private QueryGateway() {
    }

    public static Behavior<Ask> create(VectorStore vectorStore, ChatClient chatClient, FaultInjector llmFaults,
                                       Settings settings) {
        return Behaviors.setup(ctx -> {
            DispatcherSelector blocking = DispatcherSelector.fromConfig(IngestionCoordinator.BLOCKING_DISPATCHER);
            ActorRef<RetrieverActor.Retrieve> retrievers = ctx.spawn(
                    Routers.pool(settings.retrieverPoolSize(),
                                    Behaviors.supervise(RetrieverActor.create(vectorStore))
                                            .onFailure(SupervisorStrategy.restart()))
                            .withRoundRobinRouting()
                            .withRouteeProps(blocking),
                    "retrievers");
            ActorRef<GeneratorActor.Generate> generators = ctx.spawn(
                    Routers.pool(settings.generatorPoolSize(),
                                    Behaviors.supervise(GeneratorActor.create(chatClient, llmFaults))
                                            .onFailure(SupervisorStrategy.restart()))
                            .withRoundRobinRouting()
                            .withRouteeProps(blocking),
                    "generators");

            return Behaviors.receiveMessage(ask -> {
                ctx.spawnAnonymous(QuerySession.create(ask, retrievers, generators, settings.session()));
                return Behaviors.same();
            });
        });
    }
}
