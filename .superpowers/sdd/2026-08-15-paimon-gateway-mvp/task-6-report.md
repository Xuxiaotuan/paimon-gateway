# Task 6 Report: QueryRunner preview vertical slice

## Implementation

- Added the standalone Java 17 `query-runner` module and Maven Shade configuration. The packaged fat jar has `com.company.paimon.runner.QueryRunner` as its main class.
- `TaskDescriptorClient` fetches a server-issued HTTP descriptor containing the preview SQL, catalog/schema, Gravitino URL, result path, row limit, callback URL, and Job Token. It loads Catalog properties from Gravitino, adds the required `type=paimon` default, and posts terminal callback events with a newly generated `eventId`.
- `QueryRunner` accepts only `--descriptor-url=<server-issued-url>`, permits only `PREVIEW`, registers the returned catalog properties, executes SQL into `TableResult`, writes `data.json` below the descriptor result directory, and sends `FINISHED` or `FAILED` callbacks.
- `PreviewResultWriter` reads the `TableResult` iterator through the configured maximum plus one look-ahead check. It writes JSON fields `columns`, `types`, `rows`, and `truncated` without collecting additional rows.

## TDD evidence

1. Initial focused test command could not resolve the Scala-suffixed Flink 1.19 bridge artifact. The POM was corrected to the published `flink-table-api-java-bridge` coordinate.
2. The test then failed at compilation because `PreviewResultWriter` and `TaskDescriptorClient` did not exist. After correcting the test imports to Flink's `table.catalog` schema types, its only missing symbols were the two Task 6 classes.
3. The minimal implementation made the focused suite pass: 4 tests run, 0 failures, 0 errors. The suite includes the required maximum-row and truncation behaviors plus a local HTTP server that verifies descriptor fetch, Gravitino catalog-properties fetch, and a terminal callback containing a unique event ID and Job Token.

## Final verification

Executed with JDK 17:

```sh
JAVA_HOME=$(/usr/libexec/java_home -v 17) mvn -f query-runner/pom.xml test -Dtest=PreviewResultWriterTest
JAVA_HOME=$(/usr/libexec/java_home -v 17) mvn -f query-runner/pom.xml package -DskipTests
jar tf query-runner/target/query-runner-1.0.0-SNAPSHOT.jar
unzip -p query-runner/target/query-runner-1.0.0-SNAPSHOT.jar META-INF/MANIFEST.MF
git diff --check -- query-runner
```

- Focused suite: 4 tests, 0 failures, 0 errors.
- Package: successful fat-jar build; manifest declares Java 17 and `Main-Class: com.company.paimon.runner.QueryRunner`.
- Diff check: clean.

## Scope and remaining limits

- No `gateway-api` files were changed. The Runner's descriptor and catalog HTTP endpoints are the Task 6 runtime contract for later Gateway/orchestration work.
- The writer uses `java.nio.file.Path`; remote object-store/HDFS filesystem wiring is not part of this preview slice.
- Maven Shade emitted dependency resource-overlap warnings while building the Flink fat jar, but the package command completed successfully.
