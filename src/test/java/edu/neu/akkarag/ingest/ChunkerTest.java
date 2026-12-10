package edu.neu.akkarag.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import edu.neu.akkarag.source.SourceDocument;
import org.junit.jupiter.api.Test;

class ChunkerTest {

    private static SourceDocument doc(String text) {
        return new SourceDocument("o/r", "docs/guide.md", "doc", "https://example/guide", text);
    }

    @Test
    void shortTextGivesOneChunkWithPathHeader() {
        List<Chunk> chunks = new Chunker(500, 50).chunk(doc("Hello world."));
        assertThat(chunks).hasSize(1);
        assertThat(chunks.get(0).text()).startsWith("[docs/guide.md]").contains("Hello world.");
        assertThat(chunks.get(0).index()).isZero();
    }

    @Test
    void longTextIsSplitWithOverlapAndChunksStayWithinLimit() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 60; i++) {
            sb.append("Paragraph ").append(i).append(" talks about actors and supervision in some detail.\n\n");
        }
        List<Chunk> chunks = new Chunker(400, 80).chunk(doc(sb.toString()));
        assertThat(chunks.size()).isGreaterThan(5);
        assertThat(chunks).allSatisfy(c -> assertThat(c.text().length()).isLessThanOrEqualTo(400));
        // Neighbouring chunks share some text because of the overlap.
        String endOfFirst = chunks.get(0).text().substring(chunks.get(0).text().length() - 30);
        assertThat(chunks.get(1).text()).contains(endOfFirst.strip().substring(0, 20));
        // Every paragraph number appears somewhere.
        String all = String.join(" ", chunks.stream().map(Chunk::text).toList());
        for (int i = 0; i < 60; i++) {
            assertThat(all).contains("Paragraph " + i + " ");
        }
    }

    @Test
    void idsAreStableAcrossRunsAndUniqueWithinADocument() {
        String text = "x ".repeat(2000);
        List<Chunk> a = new Chunker(300, 0).chunk(doc(text));
        List<Chunk> b = new Chunker(300, 0).chunk(doc(text));
        assertThat(a).extracting(Chunk::id).containsExactlyElementsOf(b.stream().map(Chunk::id).toList());
        assertThat(a).extracting(Chunk::id).doesNotHaveDuplicates();
    }

    @Test
    void blankTextGivesNoChunks() {
        assertThat(new Chunker(300, 0).chunk(doc("   \n  "))).isEmpty();
    }

    @Test
    void rejectsBadSettings() {
        assertThatThrownBy(() -> new Chunker(50, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Chunker(400, 300)).isInstanceOf(IllegalArgumentException.class);
    }
}
