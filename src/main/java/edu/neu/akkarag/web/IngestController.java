package edu.neu.akkarag.web;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.regex.Pattern;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import edu.neu.akkarag.config.AppProperties;
import edu.neu.akkarag.ingest.IngestionCoordinator;
import edu.neu.akkarag.ingest.JobStatus;
import edu.neu.akkarag.source.IngestSpec;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Starts ingestion jobs and reports their progress. Every call is an ask (with timeout) to the coordinator. */
@RestController
@RequestMapping("/ingest")
public class IngestController {

    private static final Pattern REPO = Pattern.compile("[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+");
    private static final Duration ASK_TIMEOUT = Duration.ofSeconds(10);

    /**
     * @param repo          "owner/name" (required; also the tag used to filter questions)
     * @param localPath     optional local folder to read instead of GitHub
     * @param includeIssues default true
     * @param maxFiles      default from app.github.max-files
     * @param maxIssues     default from app.github.max-issues
     * @param useCache      default true: reuse files fetched by an earlier run
     */
    public record IngestRequest(String repo, String localPath, Boolean includeIssues, Integer maxFiles,
                                Integer maxIssues, Boolean useCache) {
    }

    private final ActorRef<IngestionCoordinator.Command> coordinator;
    private final ActorSystem<Void> system;
    private final AppProperties props;

    public IngestController(ActorRef<IngestionCoordinator.Command> coordinator, ActorSystem<Void> system,
                            AppProperties props) {
        this.coordinator = coordinator;
        this.system = system;
        this.props = props;
    }

    @PostMapping
    public CompletionStage<ResponseEntity<IngestionCoordinator.JobAccepted>> start(@RequestBody IngestRequest req) {
        if (req.repo() == null || !REPO.matcher(req.repo()).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "repo must look like owner/name");
        }
        IngestSpec spec = new IngestSpec(req.repo(), req.localPath(),
                req.includeIssues() == null || req.includeIssues(),
                req.maxFiles() != null ? req.maxFiles() : props.github().maxFiles(),
                req.maxIssues() != null ? req.maxIssues() : props.github().maxIssues(),
                req.useCache() == null || req.useCache());
        return AskPattern.<IngestionCoordinator.Command, IngestionCoordinator.JobAccepted>ask(coordinator,
                        replyTo -> new IngestionCoordinator.StartIngestion(spec, replyTo), ASK_TIMEOUT, system.scheduler())
                .thenApply(accepted -> ResponseEntity.status(HttpStatus.ACCEPTED).body(accepted));
    }

    @GetMapping("/{jobId}")
    public CompletionStage<ResponseEntity<JobStatus>> status(@PathVariable String jobId) {
        return AskPattern.<IngestionCoordinator.Command, Optional<JobStatus>>ask(coordinator,
                        replyTo -> new IngestionCoordinator.GetStatus(jobId, replyTo), ASK_TIMEOUT, system.scheduler())
                .thenApply(s -> s.map(ResponseEntity::ok).orElseGet(() -> ResponseEntity.notFound().build()));
    }

    @GetMapping
    public CompletionStage<List<JobStatus>> list() {
        return AskPattern.<IngestionCoordinator.Command, List<JobStatus>>ask(coordinator,
                IngestionCoordinator.ListJobs::new, ASK_TIMEOUT, system.scheduler());
    }
}
