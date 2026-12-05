FROM eclipse-temurin:17.0.16_8-jre-jammy@sha256:e90fd2b084488c0ffdd22610d44c1579e63b585c7fb83489fd815c0dc5b4e1f7
ARG GATEWAY_E2E_JAR_SHA256
LABEL task10.gateway.jar-sha256="${GATEWAY_E2E_JAR_SHA256}"
COPY --chown=10001:10001 gateway-api/target/task10-e2e-runtime-root/ /
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=12 \
  CMD ["java", "-cp", "/app/health", "GatewayHealthProbe"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-Djava.io.tmpdir=/tmp", "-jar", "/app/gateway-api.jar"]
