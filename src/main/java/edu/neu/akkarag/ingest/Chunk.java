package edu.neu.akkarag.ingest;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.ai.document.Document;

/**
 * A piece of a source document small enough to embed.
 * The id is derived from repo + path + index, so ingesting the same repository again overwrites
 * the old rows instead of adding duplicates.
 */
public record Chunk(String id, String repo, String path, String type, String url, int index, String text) {

    public static String idFor(String repo, String path, int index) {
        return UUID.nameUUIDFromBytes((repo + "|" + path + "|" + index).getBytes(StandardCharsets.UTF_8)).toString();
    }

    /** Converts to a Spring AI document, keeping the source information as metadata for citations and filtering. */
    public Document toDocument() {
        Map<String, Object> meta = new HashMap<>();
        meta.put("repo", repo);
        meta.put("path", path);
        meta.put("type", type);
        meta.put("url", url);
        meta.put("chunkIndex", index);
        return new Document(id, text, meta);
    }
}
