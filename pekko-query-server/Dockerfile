ARG SOURCE_DATE_EPOCH=1787961600

FROM eclipse-temurin:17.0.16_8-jdk-jammy@sha256:47d330891da01c4b17fb6af5018d9a7bad33f7a252a91dde890c10d4de5ebd33 AS fixture-build
ARG TARGETARCH
WORKDIR /workspace/fixture
COPY pekko-query-server/target/scala-2.13/pekko-query-server-assembly-1.0.0.jar /workspace/pekko-query-server.jar
COPY infra/e2e/PaimonFixture.java ./PaimonFixture.java
COPY infra/pekko/PekkoHealthProbe.java /workspace/health/PekkoHealthProbe.java
RUN mkdir -p /workspace/fixture/classes \
    && javac -cp /workspace/pekko-query-server.jar -d /workspace/fixture/classes PaimonFixture.java \
    && mkdir -p /workspace/health/classes \
    && javac -d /workspace/health/classes /workspace/health/PekkoHealthProbe.java \
    && mkdir -p /workspace/final-fixture/app /workspace/final-fixture/fixture \
       /workspace/final-fixture/warehouse /workspace/final-runtime/app/health \
       /workspace/final-runtime/app/native \
       /workspace/final-runtime/etc/paimon-query \
    && cp /workspace/pekko-query-server.jar /workspace/final-fixture/app/pekko-query-server.jar \
    && cp -a /workspace/fixture/classes/. /workspace/final-fixture/fixture/ \
    && cp /workspace/pekko-query-server.jar /workspace/final-runtime/app/pekko-query-server.jar \
    && cp -a /workspace/health/classes/. /workspace/final-runtime/app/health/ \
    && case "$TARGETARCH" in \
         amd64) zstd_arch=amd64 ;; \
         arm64) zstd_arch=aarch64 ;; \
         *) echo "unsupported zstd-jni target architecture: $TARGETARCH" >&2; exit 1 ;; \
       esac \
    && cd /workspace \
    && jar xf /workspace/pekko-query-server.jar "linux/$zstd_arch/libzstd-jni-1.5.5-11.so" \
    && cp "/workspace/linux/$zstd_arch/libzstd-jni-1.5.5-11.so" \
       /workspace/final-runtime/app/native/libzstd-jni-1.5.5-11.so \
    && chown 10003:10003 /workspace/final-fixture/warehouse \
    && find /workspace/final-fixture /workspace/final-runtime \
       -exec touch -d '@0' {} +

FROM eclipse-temurin:17.0.16_8-jre-jammy@sha256:e90fd2b084488c0ffdd22610d44c1579e63b585c7fb83489fd815c0dc5b4e1f7 AS fixture
COPY --from=fixture-build /workspace/final-fixture/ /
USER 10003:10003
ENTRYPOINT ["java", "-cp", "/app/pekko-query-server.jar:/fixture", "PaimonFixture"]

FROM eclipse-temurin:17.0.16_8-jre-jammy@sha256:e90fd2b084488c0ffdd22610d44c1579e63b585c7fb83489fd815c0dc5b4e1f7 AS runtime
COPY --from=fixture-build /workspace/final-runtime/ /
USER 10003:10003
EXPOSE 8091
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=12 \
  CMD ["java", "-cp", "/app/health", "PekkoHealthProbe"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-Djava.io.tmpdir=/tmp", "-DZstdNativePath=/app/native/libzstd-jni-1.5.5-11.so", "-Dconfig.file=/etc/paimon-query/application-prod.conf", "-jar", "/app/pekko-query-server.jar"]
