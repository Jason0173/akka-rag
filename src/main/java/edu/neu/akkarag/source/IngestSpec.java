package edu.neu.akkarag.source;

/**
 * What to ingest. Built from the REST request.
 *
 * @param repo          repository in "owner/name" form (also used as the tag stored with every chunk)
 * @param localPath     optional local folder to read instead of GitHub (for offline demos)
 * @param includeIssues whether to fetch issues as well as docs
 * @param maxFiles      maximum number of doc files to fetch
 * @param maxIssues     maximum number of issues to fetch
 * @param useCache      reuse files cached on disk from an earlier run instead of calling GitHub again
 */
public record IngestSpec(String repo, String localPath, boolean includeIssues,
                         int maxFiles, int maxIssues, boolean useCache) {
}
