package edu.neu.akkarag.source;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

/**
 * Reads Markdown and text files from a local folder. Useful for demos without network access
 * and for replaying a repository that was cloned beforehand.
 */
public class LocalDirectoryDocumentSource implements DocumentSource {

    static boolean isTextDoc(String fileName) {
        String n = fileName.toLowerCase(Locale.ROOT);
        return n.endsWith(".md") || n.endsWith(".mdx") || n.endsWith(".rst") || n.endsWith(".txt") || n.endsWith(".adoc");
    }

    /** Skips anything under a hidden folder such as .git or .github. */
    private static boolean isHidden(Path relative) {
        for (Path part : relative) {
            if (part.toString().startsWith(".")) {
                return true;
            }
        }
        return false;
    }

    @Override
    public List<SourceDocument> fetch(IngestSpec spec) throws IOException {
        Path root = Path.of(spec.localPath()).toAbsolutePath().normalize();
        if (!Files.isDirectory(root)) {
            throw new IOException("Not a directory: " + root);
        }
        List<SourceDocument> docs = new ArrayList<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : files.filter(Files::isRegularFile)
                    .filter(p -> isTextDoc(p.getFileName().toString()))
                    .filter(p -> !isHidden(root.relativize(p)))
                    .sorted()
                    .limit(spec.maxFiles())
                    .toList()) {
                String rel = root.relativize(file).toString().replace('\\', '/');
                String type = rel.toLowerCase(Locale.ROOT).startsWith("readme") ? "readme" : "doc";
                String text = Files.readString(file);
                if (!text.isBlank()) {
                    docs.add(new SourceDocument(spec.repo(), rel, type, file.toUri().toString(), text));
                }
            }
        }
        return docs;
    }
}
