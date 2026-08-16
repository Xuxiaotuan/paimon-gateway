# Task 4 Report: Authorized static Gravitino metadata

## Implementation

- Added a REST-backed `GravitinoClient` for the documented catalog, schema, and table list endpoints. It parses upstream JSON internally into names only; raw Gravitino `Catalog` objects and their properties never cross the adapter boundary.
- Added `MetadataService` with a server-side `TenantPolicyResolver`. A missing resolver or an empty policy result is default-deny and returns an empty list without fetching metadata.
- Derived permitted catalog/schema/table names from Task 3 `TablePolicy` values whose Preview or Export permission is enabled. Policies are never accepted from request headers or request bodies.
- Added tenant- and policy-scope-keyed in-memory caches that contain only immutable, already-filtered name DTOs. No global cache of Gravitino responses or mutable raw resources is retained.
- Added the three static metadata endpoints: `GET /api/metadata/catalogs`, `GET /api/metadata/{catalog}/schemas`, and `GET /api/metadata/{catalog}/{schema}/tables`. They accept only `X-Tenant-Id` and return the existing `ApiResponse` envelope with name-only DTOs.
- Added WireMock 3.6.0 as a test-only dependency.

## TDD and verification evidence

All commands used Microsoft OpenJDK 17.0.14.

1. RED: added `MetadataServiceTest` before Task 4 production sources and ran:

   ```sh
   mvn -f gateway-api/pom.xml test -Dtest=MetadataServiceTest
   ```

   It failed at test compilation because `MetadataService` and `GravitinoClient` did not exist.

2. GREEN: the focused Maven command was initially blocked because an unrelated, untracked `gateway-api/src/test/java/com/company/paimon/gateway/job/QueryControllerMvcTest.java` was compiled by Maven and referenced missing Task 5 types. It was neither edited nor staged. To preserve that unrelated work while it was in progress, Task 4 was compiled and executed in isolation with the Maven-resolved test classpath:

   ```sh
   mvn -f gateway-api/pom.xml compile
   javac --release 17 -cp "gateway-api/target/classes:$TASK4_TEST_CLASSPATH" \
     -d /tmp/task4-test-classes \
     gateway-api/src/test/java/com/company/paimon/gateway/metadata/MetadataServiceTest.java
   java -jar junit-platform-console-standalone-1.10.2.jar execute \
     --class-path "/tmp/task4-test-classes:gateway-api/target/classes:$TASK4_TEST_CLASSPATH" \
     --select-class com.company.paimon.gateway.metadata.MetadataServiceTest
   ```

   Result: 2 tests run, 0 failures, 0 errors. The tests prove filtering to the authorized catalog/schema/table and prove that upstream `properties.password` values do not appear in browser DTO JSON.

3. Spring context regression: `GatewayApplicationTest` initially exposed a missing explicit injection constructor on `GravitinoClient`. After adding `@Autowired` to that constructor, the isolated JDK 17 run passed: 2 tests run, 0 failures, 0 errors.

4. After the unrelated Task 5 work was committed by its owner, final JDK 17 verification succeeded:

   ```sh
   mvn -f gateway-api/pom.xml test
   git diff --check
   ```

   Maven ran 40 tests with 0 failures and 0 errors. `git diff --check` completed successfully.

## Scope and remaining integration requirement

- This task intentionally does not implement authentication. `X-Tenant-Id` must be populated by a trusted authentication perimeter in a later authentication task; it is only an identity selector here and cannot supply policy data.
- A deployment must register a server-side `MetadataService.TenantPolicyResolver` bean. Without one, the built-in fallback returns no metadata.
- The temporary external test-compilation block was resolved outside this task. The final module suite passes under JDK 17.

## Changed paths

- `gateway-api/pom.xml`
- `gateway-api/src/main/java/com/company/paimon/gateway/metadata/GravitinoClient.java`
- `gateway-api/src/main/java/com/company/paimon/gateway/metadata/MetadataService.java`
- `gateway-api/src/main/java/com/company/paimon/gateway/metadata/MetadataController.java`
- `gateway-api/src/test/java/com/company/paimon/gateway/metadata/MetadataServiceTest.java`
- `.superpowers/sdd/2026-08-15-paimon-gateway-mvp/task-4-report.md`
