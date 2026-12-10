package edu.neu.akkarag.query;

import java.util.List;

/**
 * Answer returned by POST /query. When {@code ok} is false, {@code error} says what went wrong and the
 * other fields may be empty; the service itself keeps running.
 */
public record QueryResult(boolean ok, String question, String answer, List<Source> sources, String error, long tookMs) {

    /** One cited source; {@code n} matches the [n] markers in the answer. */
    public record Source(int n, String path, String url, String type, Double score, String snippet) {
    }

    public static QueryResult failed(String question, String error, long tookMs) {
        return new QueryResult(false, question, null, List.of(), error, tookMs);
    }
}
