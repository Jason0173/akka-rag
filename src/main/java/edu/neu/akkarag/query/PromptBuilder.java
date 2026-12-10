package edu.neu.akkarag.query;

import java.util.List;

/** Builds the system and user prompts for a grounded, cited answer. */
public final class PromptBuilder {

    public static final String SOURCES_HEADER = "Sources:";

    private PromptBuilder() {
    }

    public static String system(String repo) {
        return """
                You answer questions about the GitHub repository %s.
                Use only the numbered sources you are given. After each claim, cite the sources it comes from
                as [1], [2] and so on. If the sources do not contain the answer, say that you could not find it
                in the repository instead of guessing. Keep the answer short and practical.
                """.formatted(repo);
    }

    public static String user(String question, List<RetrievedChunk> chunks) {
        StringBuilder sb = new StringBuilder(SOURCES_HEADER).append("\n\n");
        for (int i = 0; i < chunks.size(); i++) {
            RetrievedChunk c = chunks.get(i);
            sb.append('[').append(i + 1).append("] (").append(c.type()).append(") ").append(c.path()).append('\n')
              .append(c.text()).append("\n\n");
        }
        sb.append("Question: ").append(question);
        return sb.toString();
    }
}
