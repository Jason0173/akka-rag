package edu.neu.akkarag.source;

import java.util.List;

/** Fetches raw documents for a repository. Implementations block, so callers run them on the blocking dispatcher. */
public interface DocumentSource {

    List<SourceDocument> fetch(IngestSpec spec) throws Exception;
}
