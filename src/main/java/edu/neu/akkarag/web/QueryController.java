package edu.neu.akkarag.web;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import edu.neu.akkarag.config.AppProperties;
import edu.neu.akkarag.query.QueryGateway;
import edu.neu.akkarag.query.QueryResult;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Answers a question: asks the query gateway, which starts a QuerySession actor for it. */
@RestController
public class QueryController {

    public record QueryRequest(String question, String repo, Integer topK) {
    }

    private final ActorRef<QueryGateway.Ask> gateway;
    private final ActorSystem<Void> system;
    private final AppProperties props;
    private final Duration askTimeout;

    public QueryController(ActorRef<QueryGateway.Ask> gateway, ActorSystem<Void> system, AppProperties props) {
        this.gateway = gateway;
        this.system = system;
        this.props = props;
        // The session has its own step timeouts; the outer ask only guards against a lost reply.
        this.askTimeout = props.query().retrieveTimeout().plus(props.query().generateTimeout()).plusSeconds(5);
    }

    @PostMapping("/query")
    public CompletionStage<ResponseEntity<QueryResult>> query(@RequestBody QueryRequest req) {
        if (req.question() == null || req.question().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "question is required");
        }
        int topK = req.topK() != null && req.topK() > 0 ? Math.min(req.topK(), 20) : props.query().defaultTopK();
        return AskPattern.<QueryGateway.Ask, QueryResult>ask(gateway,
                        replyTo -> new QueryGateway.Ask(req.question().strip(), req.repo(), topK, replyTo),
                        askTimeout, system.scheduler())
                .thenApply(result -> result.ok()
                        ? ResponseEntity.ok(result)
                        : ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(result));
    }
}
