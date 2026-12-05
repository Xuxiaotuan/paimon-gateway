FROM maven:3.9.11-eclipse-temurin-17 AS build
WORKDIR /workspace
COPY pom.xml ./
COPY src ./src
RUN mvn -B -ntp -DskipTests package \
    && cp target/gateway-api-1.0.0-SNAPSHOT.jar /workspace/gateway-api.jar

FROM eclipse-temurin:17.0.16_8-jre-jammy
RUN apt-get update \
    && apt-get install --yes --no-install-recommends curl=7.81.0-1ubuntu1.21 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 gateway \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin gateway \
    && mkdir -p /app /results /tmp \
    && chown 10001:10001 /results /tmp
WORKDIR /app
COPY --from=build --chown=0:0 /workspace/gateway-api.jar ./gateway-api.jar
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD ["curl", "--fail", "--silent", "--show-error", "http://127.0.0.1:8080/actuator/health"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-Djava.io.tmpdir=/tmp", "-jar", "/app/gateway-api.jar"]
