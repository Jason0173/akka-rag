# akka-rag: Actor-Based RAG Knowledge Base with Akka and Spring AI

Ask natural-language questions about a GitHub repository (its README, its `docs/` folder and its issues) and get
answers that cite their sources. Ingestion, querying and failure handling are built with **Akka Typed** actors
running in a **single-node Akka Cluster**; LLM and embedding calls go through **Spring AI**; vectors are stored in
**PostgreSQL + pgvector**.

Course project for the LLM application engineering course (Ke (Jason) Wang, individual project).

## Architecture

```
            POST /ingest                                   POST /query
                 │ ask (timeout)                                │ ask (timeout)
                 ▼                                              ▼
   ┌──────────────────────────────┐                ┌──────────────────────┐
   │ IngestionCoordinator         │                │ QueryGateway         │
   │ (Cluster Singleton)          │                │                      │
   │  job queue, concurrency cap, │                │ spawns one           │
   │  fan-in of batch results     │                │ QuerySession per ask │
   └───┬──────────────┬───────────┘                └──────────┬───────────┘
       │ ask          │ ask (per batch, retried)              │
       ▼              ▼                                        ▼
 ChunkerActor   EmbedderActor pool               QuerySession (per request, stops after replying)
                (backoff supervision                │ ask             │ ask
                 on HTTP 429 / timeouts)            ▼                 ▼
                      │                       RetrieverActor pool  GeneratorActor pool
                      ▼                             │                 │
                 Spring AI EmbeddingModel ─► pgvector ◄──┘        Spring AI ChatClient
```

| Actor | Why it exists |
|---|---|
| `IngestionCoordinator` | The only place that decides how many embedding calls run at once, so ingestion cannot starve queries. Runs as a **Cluster Singleton**, so even with more nodes there is exactly one. Runs jobs one at a time from a queue, re-queues failed batches, and reports progress. |
| `ChunkerActor` | Splits documents into overlapping chunks (prefers paragraph breaks). |
| `EmbedderActor` (pool) | Embeds a batch and writes it to pgvector. On a temporary failure it tells the coordinator (so the batch is retried and nothing is lost) and then throws, so its supervisor restarts it with **exponential backoff**. Permanent errors (bad API key, bad request) are reported without retrying. |
| `QueryGateway` | Entry point for questions; owns the retriever and generator pools. |
| `QuerySession` | One short-lived actor per question: retrieve, then generate, reply once, stop. A timeout or LLM failure ends only that request with a controlled error. |
| `RetrieverActor` (pool) | Vector similarity search, filtered to the requested repository. |
| `GeneratorActor` (pool) | Builds the prompt with numbered sources and calls the chat model. |

All actors that block on HTTP or JDBC run on a separate `blocking-io-dispatcher` (see `akka-rag.conf`).

### Mapping to course topics

| Topic | Where |
|---|---|
| Text embeddings | `Chunker`, `EmbedderActor` (Spring AI `EmbeddingModel` through `VectorStore.add`) |
| RAG | `QuerySession` → `RetrieverActor` → `GeneratorActor`, `PromptBuilder` (cited answers) |
| Vector DB | PostgreSQL + pgvector through Spring AI `PgVectorStore`, metadata filter on `repo` |
| Spring AI | `ChatClient`, `EmbeddingModel`, `VectorStore`, provider switch by configuration |
| Actor model | everything under `ingest/` and `query/` |
| Interaction patterns | ask with timeout from REST, `context.ask` between actors, per-request child, pipe-to-self for blocking fetches, fan-in in the coordinator, routers (pools) |
| Fault handling | backoff supervision on `EmbedderActor`, retry budget per batch, controlled errors in `QuerySession`, fault injection switches |
| Akka Cluster | single-node cluster formed by self-join, `IngestionCoordinator` as Cluster Singleton |
| Graph RAG | not yet (stretch goal) |

## Requirements

- Java 21 and Maven 3.9+
- Docker (for PostgreSQL + pgvector)
- One of: [Ollama](https://ollama.com) running locally, an OpenAI-compatible API key, or nothing at all (offline profile)

## Run it

### 1. Start the database

```bash
docker compose up -d postgres
```

### 2. Pick a model provider

**Option A: Ollama (free, local).** Install Ollama, then:

```bash
ollama pull nomic-embed-text
ollama pull llama3.1
mvn spring-boot:run
```

Ollama is the default (`AI_CHAT_PROVIDER=ollama`, `AI_EMBEDDING_PROVIDER=ollama`, 768-dimension embeddings).

**Option B: OpenAI or any OpenAI-compatible API.** Keep the key in your shell, never in a file:

```bash
export AI_CHAT_PROVIDER=openai
export AI_EMBEDDING_PROVIDER=openai
export OPENAI_API_KEY=...            # your key
export EMBEDDING_DIMENSIONS=1536     # text-embedding-3-small
export VECTOR_TABLE=vector_store_openai
# optional: OPENAI_BASE_URL, OPENAI_CHAT_MODEL, OPENAI_EMBEDDING_MODEL
mvn spring-boot:run
```

You can also mix them, for example `AI_EMBEDDING_PROVIDER=ollama` with `AI_CHAT_PROVIDER=openai`.
When you change the embedding model, also change `EMBEDDING_DIMENSIONS` and use a new `VECTOR_TABLE`,
because vectors from different models cannot share a table.

**Option C: offline (no model at all).** Uses a word-hashing embedding and returns the best-matching passages
instead of a generated answer. Good for checking that everything is wired up; not for judging answer quality.

```bash
SPRING_PROFILES_ACTIVE=offline mvn spring-boot:run
```

### 3. Ingest a repository

```bash
# From GitHub (README + docs/ + up to 50 issues). A token is optional but raises the rate limit from 60 to 5000 per hour.
export GITHUB_TOKEN=...   # optional, set before starting the app
curl -s -X POST localhost:8080/ingest -H 'Content-Type: application/json' \
  -d '{"repo":"akka/akka-samples","maxIssues":30}'

# Or from a local folder (no network needed):
curl -s -X POST localhost:8080/ingest -H 'Content-Type: application/json' \
  -d '{"repo":"demo/sample","localPath":"sample-docs"}'
```

The reply contains a `jobId`. Check progress:

```bash
curl -s localhost:8080/ingest/<jobId>
curl -s localhost:8080/ingest          # all jobs
```

Fetched files are cached under `data/cache/`. Ingesting the same repo again reads the cache
(`"useCache": false` forces a fresh download) and replaces the old vectors for that repo.

### 4. Ask a question

```bash
curl -s -X POST localhost:8080/query -H 'Content-Type: application/json' \
  -d '{"repo":"demo/sample","question":"What should I do when embedding calls fail with 429?"}'
```

The answer cites sources as `[1]`, `[2]`, and the `sources` list gives the file path, link and similarity score
for each number. If the model call fails, the endpoint returns HTTP 503 with `"ok": false` and an `error` message;
the service keeps running.

## Demo: failure handling

Start the app with simulated rate limits, then ingest:

```bash
FAULT_EMBED_RATE=0.3 mvn spring-boot:run          # 30% of embedding calls fail with a simulated HTTP 429
# or FAULT_EMBED_FAIL_FIRST=5                     # exactly the first 5 calls fail
# or FAULT_LLM_RATE=1.0                           # every LLM call fails -> /query returns a controlled error
```

The log shows the supervisor restarting `EmbedderActor` with backoff and the coordinator retrying batches, and
`GET /ingest/<jobId>` ends with `"state":"DONE"`, `chunksStored == chunks` and a non-zero `retries` count.

## Evaluation

`eval/questions.json` holds 15 questions about `pgvector/pgvector` with expected answers. Ingest that repository first,
then send every question to the running service:

```bash
curl -s -X POST localhost:8080/ingest -H 'Content-Type: application/json' \
  -d '{"repo":"pgvector/pgvector","maxIssues":30}'
python3 eval/run_eval.py            # options: --base-url, --top-k (default 5)
```

On Windows, run it as `py -3 eval/run_eval.py`. A bare `python3`, or the `py` launcher following the script's
`#!/usr/bin/env python3` line, can open the Microsoft Store placeholder instead of your installed Python.

The script writes `eval/results.md` (a table with empty scoring columns to fill in by hand) and `eval/results.json`.

## Configuration

All settings live in `src/main/resources/application.yml` and can be overridden with environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `AI_CHAT_PROVIDER` / `AI_EMBEDDING_PROVIDER` | `ollama` | `ollama`, `openai` or `none` |
| `OPENAI_API_KEY`, `OPENAI_BASE_URL`, `OPENAI_CHAT_MODEL`, `OPENAI_EMBEDDING_MODEL` | | OpenAI-compatible provider |
| `OLLAMA_BASE_URL`, `OLLAMA_CHAT_MODEL`, `OLLAMA_EMBEDDING_MODEL` | `localhost:11434`, `llama3.1`, `nomic-embed-text` | Ollama |
| `EMBEDDING_DIMENSIONS`, `VECTOR_TABLE` | `768`, `vector_store` | must match the embedding model |
| `DB_URL`, `DB_USER`, `DB_PASSWORD` | local docker compose values | PostgreSQL |
| `GITHUB_TOKEN` | empty | optional GitHub token |
| `INGEST_MAX_CONCURRENT`, `INGEST_BATCH_SIZE`, `INGEST_MAX_ATTEMPTS` | `4`, `8`, `5` | ingestion limits |
| `INGEST_BACKOFF_MIN`, `INGEST_BACKOFF_MAX` | `500ms`, `10s` | embedder restart backoff |
| `CHUNK_MAX_CHARS`, `CHUNK_OVERLAP_CHARS` | `1200`, `200` | chunking |
| `QUERY_TOP_K`, `QUERY_RETRIEVE_TIMEOUT`, `QUERY_GENERATE_TIMEOUT` | `5`, `15s`, `90s` | query path |
| `FAULT_EMBED_RATE`, `FAULT_EMBED_FAIL_FIRST`, `FAULT_LLM_RATE` | `0` | fault injection for the demo |
| `AKKA_PORT` | `25520` | Akka remoting port |

## Tests

```bash
mvn test
```

The tests need neither a database nor a model: they use Spring AI's in-memory `SimpleVectorStore` with the
offline embedding model, and `ActorTestKit` probes.

- `ChunkerTest`: chunk size limit, overlap, stable ids.
- `IngestionCoordinatorTest`: full ingestion; **backoff restart after simulated 429s with no chunk lost**;
  giving up after the retry budget; a failed fetch does not block the next job.
- `QuerySessionTest`: cited answer; LLM failure and LLM timeout give a controlled error and stop only that session;
  empty retrieval skips the LLM.

## Notes

- **Akka version.** This uses Akka 2.8.8, the newest Akka line on Maven Central, so the build needs no extra
  repository or token. Akka 2.9+ is served from `repo.akka.io` and needs a free token from akka.io; moving to it
  only means changing `akka.version` and adding that repository. Akka 2.7+ is under the Business Source License,
  which allows this kind of non-production, educational use. If the course uses Apache Pekko instead, only package
  names and dependency coordinates change.
- **Not done yet:** Graph RAG (stretch goal), incremental re-ingestion (a re-run replaces the repo's vectors),
  issue comments, multi-node deployment, authentication.
