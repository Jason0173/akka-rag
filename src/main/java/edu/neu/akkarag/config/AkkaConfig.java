package edu.neu.akkarag.config;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.Props;
import akka.actor.typed.SupervisorStrategy;
import akka.actor.typed.javadsl.Behaviors;
import akka.cluster.typed.Cluster;
import akka.cluster.typed.ClusterSingleton;
import akka.cluster.typed.Join;
import akka.cluster.typed.SingletonActor;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import edu.neu.akkarag.ingest.Chunker;
import edu.neu.akkarag.ingest.FaultInjector;
import edu.neu.akkarag.ingest.IngestionCoordinator;
import edu.neu.akkarag.query.QueryGateway;
import edu.neu.akkarag.query.QuerySession;
import edu.neu.akkarag.source.CompositeDocumentSource;
import edu.neu.akkarag.source.DocumentSource;
import edu.neu.akkarag.source.GitHubDocumentSource;
import edu.neu.akkarag.source.LocalDirectoryDocumentSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Starts the Akka ActorSystem inside Spring and exposes the two entry-point actors as beans.
 *
 * <p>The node joins itself, which forms a single-node cluster. The ingestion coordinator is started as a
 * Cluster Singleton: if more nodes joined, there would still be exactly one coordinator, running on the
 * oldest node, and every node would talk to it through the singleton proxy returned by {@code init}.
 */
@Configuration
public class AkkaConfig {

    private static final Logger log = LoggerFactory.getLogger(AkkaConfig.class);

    /** Akka is shut down by {@link AkkaShutdown}, not by Spring's default close() inference. */
    @Bean(destroyMethod = "")
    public ActorSystem<Void> actorSystem() {
        Config config = ConfigFactory.load("akka-rag");
        ActorSystem<Void> system = ActorSystem.create(Behaviors.empty(), "akka-rag", config);
        Cluster cluster = Cluster.get(system);
        cluster.manager().tell(Join.create(cluster.selfMember().address()));
        log.info("Akka node {} joining itself as a single-node cluster", cluster.selfMember().address());
        return system;
    }

    @Bean
    public AkkaShutdown akkaShutdown(ActorSystem<Void> system) {
        return new AkkaShutdown(system);
    }

    @Bean
    public DocumentSource documentSource(AppProperties props) {
        return new CompositeDocumentSource(
                new GitHubDocumentSource(props.github().apiUrl(), props.github().token(), props.cacheDir()),
                new LocalDirectoryDocumentSource(),
                props.localSourcesEnabled());
    }

    @Bean
    public ActorRef<IngestionCoordinator.Command> ingestionCoordinator(ActorSystem<Void> system,
                                                                       DocumentSource source,
                                                                       VectorStore vectorStore,
                                                                       AppProperties props) {
        AppProperties.Ingest ingest = props.ingest();
        IngestionCoordinator.Settings settings = new IngestionCoordinator.Settings(
                ingest.maxConcurrentBatches(), ingest.batchSize(), ingest.batchTimeout(), ingest.maxAttemptsPerBatch(),
                ingest.backoffMin(), ingest.backoffMax(),
                new Chunker(props.chunking().maxChars(), props.chunking().overlapChars()));
        FaultInjector faults = new FaultInjector(props.fault().embeddingFailureRate(), props.fault().embeddingFailFirst());

        return ClusterSingleton.get(system).init(SingletonActor.of(
                Behaviors.supervise(IngestionCoordinator.create(settings, source, vectorStore, faults))
                        .onFailure(SupervisorStrategy.restart()),
                "ingestionCoordinator"));
    }

    @Bean
    public ActorRef<QueryGateway.Ask> queryGateway(ActorSystem<Void> system, VectorStore vectorStore,
                                                   ChatModel chatModel, AppProperties props) {
        AppProperties.Query q = props.query();
        QueryGateway.Settings settings = new QueryGateway.Settings(q.retrieverPoolSize(), q.generatorPoolSize(),
                new QuerySession.Settings(q.retrieveTimeout(), q.generateTimeout()));
        ChatClient chatClient = ChatClient.builder(chatModel).build();
        FaultInjector llmFaults = new FaultInjector(props.fault().llmFailureRate(), 0);
        return system.systemActorOf(QueryGateway.create(vectorStore, chatClient, llmFaults, settings),
                "queryGateway", Props.empty());
    }

    /** Terminates the ActorSystem when Spring shuts down, and waits for it so no actor outlives the context. */
    public static final class AkkaShutdown implements DisposableBean {
        private final ActorSystem<Void> system;

        AkkaShutdown(ActorSystem<Void> system) {
            this.system = system;
        }

        @Override
        public void destroy() throws Exception {
            log.info("Shutting down the actor system");
            system.terminate();
            system.getWhenTerminated().toCompletableFuture().get(Duration.ofSeconds(15).toSeconds(), TimeUnit.SECONDS);
        }
    }
}
