package edu.neu.akkarag.source;

/**
 * One raw document pulled from a repository: a README, a docs page or an issue.
 *
 * @param repo  repository in "owner/name" form
 * @param path  path inside the repository (issues use "issues/123")
 * @param type  "readme", "doc" or "issue"
 * @param url   link back to the original on GitHub (or a file: URL for local sources)
 * @param text  full text of the document
 */
public record SourceDocument(String repo, String path, String type, String url, String text) {
}
