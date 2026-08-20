# 2026-08-20 Repository Baseline Review

## Scope

This review establishes repository hygiene for the `codex/paimon-gateway-mvp`
branch. It intentionally preserves existing local `.omc` and
`.superpowers/sdd` files while removing process artifacts from Git tracking.

## Repository-artifact assertions

Run the following from the repository root. Each assertion must exit with
status 0 and produce no output.

```sh
! git ls-files | rg -q '(^|/)target(/|$)'
! git ls-files | rg -q '^\.omc/'
! git ls-files | rg -q '^\.superpowers/sdd/'
```

The ignore rules are deliberately limited to `target/`, `.omc/`, and
`.superpowers/sdd/`; no generated artifact directory is staged by this task.

## Verification

JDK: `/Users/xujiawei/Library/Java/JavaVirtualMachines/ms-17.0.14/Contents/Home`
(`openjdk version "17.0.14" 2025-01-21 LTS`). Maven 3.9.16 was used with this
`JAVA_HOME`.

- `JAVA_HOME=/Users/xujiawei/Library/Java/JavaVirtualMachines/ms-17.0.14/Contents/Home mvn -f gateway-api/pom.xml test`
  - PASS — 66 tests run, 0 failures, 0 errors, 0 skipped; `BUILD SUCCESS`.
- `JAVA_HOME=/Users/xujiawei/Library/Java/JavaVirtualMachines/ms-17.0.14/Contents/Home mvn -f query-runner/pom.xml test`
  - PASS — 8 tests run, 0 failures, 0 errors, 0 skipped; `BUILD SUCCESS`.
- Repository-artifact assertions above
  - PASS — all three exited 0 after the tracked process artifacts were removed.

## External gaps

This baseline review does not exercise live Kubernetes, Flink, Gravitino,
PostgreSQL, shared PVC/object storage, or other external services. Maven tests
provide local unit/integration coverage only. The `query-runner` test run also
emits pre-existing multiple-SLF4J-binding and Log4j-no-appender warnings; they
do not fail the suite.
