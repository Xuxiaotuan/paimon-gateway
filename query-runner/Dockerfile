FROM maven:3.9.11-eclipse-temurin-17 AS build
WORKDIR /workspace
COPY pom.xml ./
COPY src ./src
RUN mvn -B -ntp -DskipTests -Dmaven.compiler.source=17 -Dmaven.compiler.target=17 package \
    && cp target/query-runner-1.0.0-SNAPSHOT.jar /workspace/paimon-query-runner.jar \
    && mvn -B -ntp dependency:copy \
         -Dartifact=org.apache.paimon:paimon-flink-1.19:1.2.0 \
         -DoutputDirectory=/workspace/connector \
         -Dmdep.stripVersion=true

FROM flink:1.19.1-scala_2.12-java17
COPY --from=build --chown=flink:flink /workspace/paimon-query-runner.jar /opt/flink/usrlib/paimon-query-runner.jar
COPY --from=build --chown=flink:flink /workspace/connector/paimon-flink-1.19.jar /opt/flink/lib/paimon-flink-1.19-1.2.0.jar
USER flink
