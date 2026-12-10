# Troubleshooting

## The database connection is refused

Start PostgreSQL first with `docker compose up -d postgres` and wait until the health check passes.

## Embedding calls fail with HTTP 429

The embedding provider is rate limiting you. The embedder actor backs off and retries automatically;
lower INGEST_MAX_CONCURRENT if it keeps happening.

## Answers say the information could not be found

Check that the repository was ingested (GET /ingest) and that the `repo` in the question matches it exactly.
