# syntax=docker/dockerfile:1
# Inventory image (Task 32). Build the Spring Boot jar with the Maven wrapper (its distribution is
# checked against distributionSha256Sum) on JDK 21, run it on a JRE 21 as a dedicated non-root user.

# eclipse-temurin:21-jdk-noble
FROM eclipse-temurin@sha256:43151467884a80872f6b3683c08969a8d07188ce3d0c357da52bb7e931c350c1 AS build
WORKDIR /src
# unzip: without it the wrapper script falls back to the .tar.gz distribution, whose checksum is
# not the pinned distributionSha256Sum (that one is for the .zip), and the build stops (Task 32).
RUN apt-get update && apt-get install -y --no-install-recommends unzip && rm -rf /var/lib/apt/lists/*
COPY .mvn ./.mvn
COPY mvnw pom.xml ./
# The wrapper downloads Maven once (checked against distributionSha256Sum). A transient download
# failure stopped one CI build, so the step is tried at most 3 times; a 3rd failure fails the build.
RUN chmod +x mvnw \
 && (./mvnw -B -ntp -q dependency:resolve || (sleep 10 && ./mvnw -B -ntp -q dependency:resolve) \
     || (sleep 30 && ./mvnw -B -ntp -q dependency:resolve))
COPY src ./src
RUN ./mvnw -B -ntp -DskipTests package \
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
