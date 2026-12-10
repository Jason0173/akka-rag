package edu.neu.akkarag.source;

import java.util.List;

/** Reads from a local folder when the request names one, otherwise from GitHub. */
public class CompositeDocumentSource implements DocumentSource {

    private final GitHubDocumentSource github;
    private final LocalDirectoryDocumentSource local;
    private final boolean localEnabled;

    public CompositeDocumentSource(GitHubDocumentSource github, LocalDirectoryDocumentSource local, boolean localEnabled) {
        this.github = github;
        this.local = local;
        this.localEnabled = localEnabled;
    }

    @Override
    public List<SourceDocument> fetch(IngestSpec spec) throws Exception {
        if (spec.localPath() != null && !spec.localPath().isBlank()) {
            if (!localEnabled) {
                throw new IllegalArgumentException("Local sources are disabled (app.local-sources-enabled=false)");
            }
            return local.fetch(spec);
        }
        return github.fetch(spec);
    }
}
