package edu.neu.akkarag.query;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;

import akka.actor.testkit.typed.javadsl.ActorTestKit;
import akka.actor.testkit.typed.javadsl.TestProbe;
import akka.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

class QuerySessionTest {

    private static final ActorTestKit testKit = ActorTestKit.create();
    private static final QuerySession.Settings SETTINGS =
            new QuerySession.Settings(Duration.ofMillis(500), Duration.ofMillis(500));
    private static final List<RetrievedChunk> CHUNKS = List.of(
            new RetrievedChunk("README.md", "https://example/readme", "readme", 0.9, "[README.md]\nRun mvn spring-boot:run"));

    @AfterAll
    static void shutdown() {
        testKit.shutdownTestKit();
    }

    private record Fixture(TestProbe<RetrieverActor.Retrieve> retriever, TestProbe<GeneratorActor.Generate> generator,
                           TestProbe<QueryResult> client, ActorRef<QuerySession.Command> session) {
    }

    private static Fixture start(String question) {
        TestProbe<RetrieverActor.Retrieve> retriever = testKit.createTestProbe();
        TestProbe<GeneratorActor.Generate> generator = testKit.createTestProbe();
        TestProbe<QueryResult> client = testKit.createTestProbe();
        QueryGateway.Ask ask = new QueryGateway.Ask(question, "o/r", 3, client.getRef());
        var session = testKit.spawn(QuerySession.create(ask, retriever.getRef(), generator.getRef(), SETTINGS));
        return new Fixture(retriever, generator, client, session);
    }

    @Test
    void answersWithCitedSourcesAndStops() {
        Fixture f = start("How do I run it?");
        RetrieverActor.Retrieve retrieve = f.retriever().receiveMessage();
        assertThat(retrieve.repo()).isEqualTo("o/r");
        assertThat(retrieve.topK()).isEqualTo(3);
        retrieve.replyTo().tell(new RetrieverActor.Retrieved(CHUNKS));

        GeneratorActor.Generate generate = f.generator().receiveMessage();
        assertThat(generate.chunks()).isEqualTo(CHUNKS);
        generate.replyTo().tell(new GeneratorActor.Generated("Use mvn spring-boot:run [1]."));

        QueryResult result = f.client().receiveMessage();
        assertThat(result.ok()).isTrue();
        assertThat(result.answer()).contains("[1]");
        assertThat(result.sources()).singleElement().satisfies(s -> {
            assertThat(s.n()).isEqualTo(1);
            assertThat(s.path()).isEqualTo("README.md");
        });
        f.client().expectTerminated(f.session());
    }

    @Test
    void llmFailureGivesAControlledErrorAndStopsOnlyThisSession() {
        Fixture f = start("How do I run it?");
        f.retriever().receiveMessage().replyTo().tell(new RetrieverActor.Retrieved(CHUNKS));
        f.generator().receiveMessage().replyTo().tell(new GeneratorActor.GenerationFailed("HTTP 429"));

        QueryResult result = f.client().receiveMessage();
        assertThat(result.ok()).isFalse();
        assertThat(result.error()).contains("language model call failed").contains("429");
        f.client().expectTerminated(f.session());
    }

    @Test
    void slowLlmTimesOut() {
        Fixture f = start("How do I run it?");
        f.retriever().receiveMessage().replyTo().tell(new RetrieverActor.Retrieved(CHUNKS));
        f.generator().receiveMessage();  // never answers

        QueryResult result = f.client().receiveMessage(Duration.ofSeconds(3));
        assertThat(result.ok()).isFalse();
        assertThat(result.error()).contains("did not answer");
        f.client().expectTerminated(f.session());
    }

    @Test
    void nothingRetrievedSkipsTheLlm() {
        Fixture f = start("Unrelated question");
        f.retriever().receiveMessage().replyTo().tell(new RetrieverActor.Retrieved(List.of()));

        QueryResult result = f.client().receiveMessage();
        assertThat(result.ok()).isTrue();
        assertThat(result.answer()).contains("could not find");
        f.generator().expectNoMessage(Duration.ofMillis(200));
    }
}
