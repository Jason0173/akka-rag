# Sample repository for offline demos

This folder stands in for a GitHub repository when there is no network access or no GitHub token.
Ingest it with `"repo": "demo/sample", "localPath": "sample-docs"`.

## Building

Run `mvn package` to build the jar. The build needs Java 21.

## Configuration

The server port is set with the PORT environment variable and defaults to 8080.
