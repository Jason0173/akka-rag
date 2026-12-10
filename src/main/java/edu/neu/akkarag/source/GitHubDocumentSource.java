package edu.neu.akkarag.source;

import java.io.IOException;
import java.net.ProxySelector;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pulls the README, the docs folder and the issues of a public GitHub repository through the GitHub REST API.
 *
 * <p>Everything fetched is written to a cache folder on disk. With {@code useCache=true} a later run reads the
 * cache instead of calling GitHub, so ingestion can be replayed without spending the API rate limit.
 */
public class GitHubDocumentSource implements DocumentSource {

    private static final Logger log = LoggerFactory.getLogger(GitHubDocumentSource.class);
    private static final String COMPLETE_MARKER = ".complete";

    private final String apiUrl;
    private final String token;
    private final Path cacheRoot;
    private final HttpClient http;
    private final ObjectMapper json = new ObjectMapper();

    public GitHubDocumentSource(String apiUrl, String token, Path cacheRoot) {
        this.apiUrl = apiUrl.endsWith("/") ? apiUrl.substring(0, apiUrl.length() - 1) : apiUrl;
        this.token = token == null ? "" : token.trim();
        this.cacheRoot = cacheRoot;
        this.http = HttpClient.newBuilder()
                .proxy(ProxySelector.getDefault())
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    @Override
    public List<SourceDocument> fetch(IngestSpec spec) throws Exception {
        String[] ownerName = spec.repo().split("/");
        if (ownerName.length != 2) {
            throw new IllegalArgumentException("repo must look like owner/name");
        }
        Path cacheDir = cacheRoot.resolve(ownerName[0] + "__" + ownerName[1]);
        if (spec.useCache() && Files.exists(cacheDir.resolve(COMPLETE_MARKER))) {
            log.info("Reading {} from cache {}", spec.repo(), cacheDir);
            return readCache(spec.repo(), cacheDir);
        }
        return fetchFromGitHub(spec, ownerName[0], ownerName[1], cacheDir);
    }

    // ---------------------------------------------------------------- GitHub

    private List<SourceDocument> fetchFromGitHub(IngestSpec spec, String owner, String name, Path cacheDir) throws Exception {
        String repoPath = "/repos/" + owner + "/" + name;
        JsonNode repoInfo = getJson(repoPath);
        String branch = repoInfo.path("default_branch").asText("main");

        deleteRecursively(cacheDir);
        Files.createDirectories(cacheDir);
        Properties meta = new Properties();
        meta.setProperty("branch", branch);
        try (var out = Files.newBufferedWriter(cacheDir.resolve("meta.properties"))) {
            meta.store(out, "akka-rag cache for " + spec.repo());
        }

        List<SourceDocument> docs = new ArrayList<>();

        // 1. README and docs: list the whole tree once, then fetch the files we want.
        JsonNode tree = getJson(repoPath + "/git/trees/" + enc(branch) + "?recursive=1");
        List<String> paths = new ArrayList<>();
        for (JsonNode entry : tree.path("tree")) {
            if ("blob".equals(entry.path("type").asText()) && isWanted(entry.path("path").asText())) {
                paths.add(entry.path("path").asText());
            }
        }
        paths.sort((a, b) -> Boolean.compare(!isReadme(a), !isReadme(b)));  // READMEs first
        for (String path : paths.stream().limit(spec.maxFiles()).toList()) {
            String text = getRaw(repoPath + "/contents/" + encPath(path) + "?ref=" + enc(branch));
            if (text.isBlank()) {
                continue;
            }
            writeCache(cacheDir.resolve("files").resolve(path), text);
            docs.add(new SourceDocument(spec.repo(), path, isReadme(path) ? "readme" : "doc",
                    "https://github.com/" + spec.repo() + "/blob/" + branch + "/" + path, text));
        }

        // 2. Issues (the issues endpoint also returns pull requests; skip those).
        if (spec.includeIssues() && spec.maxIssues() > 0) {
            int page = 1;
            int taken = 0;
            while (taken < spec.maxIssues() && page <= 10) {
                JsonNode issues = getJson(repoPath + "/issues?state=all&per_page=100&page=" + page);
                if (!issues.isArray() || issues.isEmpty()) {
                    break;
                }
                for (JsonNode issue : issues) {
                    if (taken >= spec.maxIssues()) {
                        break;
                    }
                    if (issue.has("pull_request")) {
                        continue;
                    }
                    int number = issue.path("number").asInt();
                    String text = "# Issue #" + number + ": " + issue.path("title").asText() + "\n\n"
                            + "State: " + issue.path("state").asText() + "\n\n"
                            + issue.path("body").asText("");
                    String path = "issues/" + number;
                    writeCache(cacheDir.resolve(path + ".md"), text);
                    docs.add(new SourceDocument(spec.repo(), path, "issue", issue.path("html_url").asText(), text));
                    taken++;
                }
                page++;
            }
        }

        Files.writeString(cacheDir.resolve(COMPLETE_MARKER), "ok");
        log.info("Fetched {} documents for {} from GitHub", docs.size(), spec.repo());
        return docs;
    }

    static boolean isReadme(String path) {
        return !path.contains("/") && path.toLowerCase(Locale.ROOT).startsWith("readme");
    }

    static boolean isWanted(String path) {
        String lower = path.toLowerCase(Locale.ROOT);
        if (!LocalDirectoryDocumentSource.isTextDoc(lower)) {
            return false;
        }
        boolean rootFile = !lower.contains("/");
        boolean inDocs = lower.startsWith("docs/") || lower.startsWith("doc/") || lower.startsWith("documentation/");
        return rootFile || inDocs;
    }

    private JsonNode getJson(String pathAndQuery) throws IOException, InterruptedException {
        HttpResponse<String> res = send(pathAndQuery, "application/vnd.github+json");
        return json.readTree(res.body());
    }

    private String getRaw(String pathAndQuery) throws IOException, InterruptedException {
        return send(pathAndQuery, "application/vnd.github.raw").body();
    }

    private HttpResponse<String> send(String pathAndQuery, String accept) throws IOException, InterruptedException {
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(apiUrl + pathAndQuery))
                .timeout(Duration.ofSeconds(30))
                .header("Accept", accept)
                .header("X-GitHub-Api-Version", "2022-11-28")
                .header("User-Agent", "akka-rag-course-project");
        if (!token.isEmpty()) {
            req.header("Authorization", "Bearer " + token);
        }
        HttpResponse<String> res = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
        if (res.statusCode() == 403 || res.statusCode() == 429) {
            throw new IOException("GitHub rate limit or access refused (HTTP " + res.statusCode()
                    + "). Set GITHUB_TOKEN or ingest again later with useCache=true.");
        }
        if (res.statusCode() >= 400) {
            throw new IOException("GitHub returned HTTP " + res.statusCode() + " for " + pathAndQuery);
        }
        return res;
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    private static String encPath(String path) {
        return String.join("/", Stream.of(path.split("/")).map(p -> enc(p).replace("+", "%20")).toList());
    }

    // ---------------------------------------------------------------- cache

    private static void writeCache(Path file, String text) throws IOException {
        Files.createDirectories(file.getParent());
        Files.writeString(file, text);
    }

    private List<SourceDocument> readCache(String repo, Path cacheDir) throws IOException {
        Properties meta = new Properties();
        try (var in = Files.newBufferedReader(cacheDir.resolve("meta.properties"))) {
            meta.load(in);
        }
        String branch = meta.getProperty("branch", "main");
        List<SourceDocument> docs = new ArrayList<>();
        Path files = cacheDir.resolve("files");
        if (Files.isDirectory(files)) {
            try (Stream<Path> walk = Files.walk(files)) {
                for (Path f : walk.filter(Files::isRegularFile).sorted().toList()) {
                    String path = files.relativize(f).toString().replace('\\', '/');
                    docs.add(new SourceDocument(repo, path, isReadme(path) ? "readme" : "doc",
                            "https://github.com/" + repo + "/blob/" + branch + "/" + path, Files.readString(f)));
                }
            }
        }
        Path issues = cacheDir.resolve("issues");
        if (Files.isDirectory(issues)) {
            try (Stream<Path> walk = Files.list(issues)) {
                for (Path f : walk.sorted().toList()) {
                    String number = f.getFileName().toString().replace(".md", "");
                    docs.add(new SourceDocument(repo, "issues/" + number, "issue",
                            "https://github.com/" + repo + "/issues/" + number, Files.readString(f)));
                }
            }
        }
        return docs;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted((a, b) -> b.getNameCount() - a.getNameCount()).toList()) {
                Files.delete(p);
            }
        }
    }
}
