package edu.neu.akkarag.query;

/** A chunk returned by the similarity search, with its source information. */
public record RetrievedChunk(String path, String url, String type, Double score, String text) {
}
