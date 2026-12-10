# Actionbase Light

Actionbase Light implements the Actionbase v3 HTTP contract in a standalone server.
The [HTTP contracts](contracts/README.md) are executable specifications. Each
capability is added with a test derived from the upstream behavior.

The first capability covers creating a database and an immutable-edge table,
inserting edges and scanning an index with pagination. The same contract runs
against Redis and against SlateDB backed by MinIO, including server restart.

## Build

Use JDK 25 and the included Gradle wrapper.

```sh
./gradlew -p light-server installDist
```

[Run the first storage contract](contracts/README.md#run-both-light-backends)
after starting the test services.
