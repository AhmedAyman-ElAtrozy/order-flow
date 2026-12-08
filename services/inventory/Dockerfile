# syntax=docker/dockerfile:1
# Inventory image (Task 32; build stage changed by ADR-054). Build the Spring Boot jar with Maven on
# JDK 21, run it on a JRE 21 as a dedicated non-root user.

# maven:3.9.16-eclipse-temurin-21 (Ubuntu noble). Maven 3.9.16 is the version in distributionUrl of
# .mvn/wrapper/maven-wrapper.properties, so the image builds with the same Maven that ./mvnw uses
# in local development. The image already contains Maven: the build never downloads Maven itself.
FROM maven@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS build
WORKDIR /src
COPY .mvn ./.mvn
COPY pom.xml ./
# Dependencies and plugins first, so this layer is reused (and kept by the CI layer cache) until
# pom.xml changes. The BuildKit cache mount keeps ~/.m2 between local builds; the copy to /deps
# puts the dependencies into the layer itself, which is what the CI layer cache can store.
# .mvn/ci/mvn-retry.sh: at most 5 tries over about 2 minutes, retried only on a download failure,
# with Google's mirror of Maven Central as the fallback, and strict checksums on every try.
RUN --mount=type=cache,id=orderflow-inventory-m2,target=/root/.m2 \
    sh .mvn/ci/mvn-retry.sh mvn -B -ntp -Dmaven.repo.local=/root/.m2/repository dependency:go-offline \
 && cp -a /root/.m2/repository /deps
COPY src ./src
# Anything go-offline did not fetch (a plugin resolved only at build time) goes through the same retry.
RUN sh .mvn/ci/mvn-retry.sh mvn -B -ntp -Dmaven.repo.local=/deps -DskipTests package \
 && mkdir /out && cp "$(ls target/inventory-*.jar | grep -v original)" /out/app.jar

# eclipse-temurin:21-jre-noble
FROM eclipse-temurin@sha256:d8c4be3c3bfbb003cf84ce7ad32dd73533cee8f21bd8a0a1f9a38eaddcdfd443
RUN groupadd --system --gid 10001 inventory \
 && useradd --system --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin inventory
WORKDIR /app
COPY --from=build /out/app.jar /app/app.jar
USER 10001:10001
EXPOSE 8081
# Actuator health is on the metrics listener (INVENTORY_METRICS_PORT 9103), never the API port.
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=10 \
  CMD ["curl", "-fsS", "-o", "/dev/null", "http://127.0.0.1:9103/actuator/health"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-XX:+ExitOnOutOfMemoryError", "-Djava.io.tmpdir=/tmp", "-jar", "/app/app.jar"]
