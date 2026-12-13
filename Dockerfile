# Build stage: compile and package a fat jar
FROM docker.io/library/eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle gradle
RUN ./gradlew --no-daemon dependencies -q > /dev/null || true
COPY src src
RUN ./gradlew --no-daemon shadowJar -x test -q

# Runtime stage: JRE plus iproute2/iptables so fault scripts can shape the network
FROM docker.io/library/eclipse-temurin:21-jre
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 iptables \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/build/libs/raft-kv-*-all.jar /app/raft-kv.jar
VOLUME /data
EXPOSE 7000
ENTRYPOINT ["java", "-Xmx512m", "-cp", "/app/raft-kv.jar", "raftkv.server.RaftServerMain"]
