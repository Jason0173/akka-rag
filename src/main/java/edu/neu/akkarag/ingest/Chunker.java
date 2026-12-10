package edu.neu.akkarag.ingest;

import java.util.ArrayList;
import java.util.List;

import edu.neu.akkarag.source.SourceDocument;

/**
 * Splits text into overlapping chunks of at most {@code maxChars} characters.
 * It prefers to cut at a blank line, then at a line break, then at a sentence end, so that a chunk
 * rarely stops in the middle of a paragraph. Each chunk is prefixed with the file path so that the
 * embedding also carries where the text came from.
 */
public class Chunker {

    private final int maxChars;
    private final int overlap;

    public Chunker(int maxChars, int overlap) {
        if (maxChars < 100) {
            throw new IllegalArgumentException("maxChars must be at least 100");
        }
        if (overlap < 0 || overlap >= maxChars / 2) {
            throw new IllegalArgumentException("overlap must be between 0 and maxChars/2");
        }
        this.maxChars = maxChars;
        this.overlap = overlap;
    }

    public List<Chunk> chunk(SourceDocument doc) {
        String text = doc.text().replace("\r\n", "\n").strip();
        List<Chunk> chunks = new ArrayList<>();
        if (text.isEmpty()) {
            return chunks;
        }
        String header = "[" + doc.path() + "]\n";
        int bodyMax = Math.max(100, maxChars - header.length());
        int start = 0;
        int index = 0;
        while (start < text.length()) {
            int end = Math.min(text.length(), start + bodyMax);
            if (end < text.length()) {
                end = bestCut(text, start, end);
            }
            String body = text.substring(start, end).strip();
            if (!body.isEmpty()) {
                chunks.add(new Chunk(Chunk.idFor(doc.repo(), doc.path(), index), doc.repo(), doc.path(),
                        doc.type(), doc.url(), index, header + body));
                index++;
            }
            if (end >= text.length()) {
                break;
            }
            int next = end - overlap;
            start = next > start ? next : end;   // always move forward
        }
        return chunks;
    }

    public List<Chunk> chunkAll(List<SourceDocument> docs) {
        List<Chunk> all = new ArrayList<>();
        for (SourceDocument d : docs) {
            all.addAll(chunk(d));
        }
        return all;
    }

    /** Looks back from {@code end} for a natural break, but not further back than half a chunk. */
    private int bestCut(String text, int start, int end) {
        int floor = start + (end - start) / 2;
        for (String sep : new String[] {"\n\n", "\n", ". "}) {
            int i = text.lastIndexOf(sep, end - sep.length());
            if (i >= floor) {
                return i + sep.length();
            }
        }
        return end;
    }
}
