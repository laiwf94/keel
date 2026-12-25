# syntax=docker/dockerfile:1
FROM eclipse-temurin:21.0.8_9-jdk@sha256:7d1d666ddafac14da0ded6b4b076becf76cf88b31f9d7953a76555cc82f86511 AS build
WORKDIR /src
COPY gradlew settings.gradle.kts build.gradle.kts gradle.lockfile ./
COPY gradle gradle
# Maven Central sometimes answers 429 to shared CI runners, at times for minutes; a throttled
# response should not fail the build. Try the download a few times with a growing pause, every
# other time through Google's mirror of Maven Central (gradle/maven-central-mirror.gradle), and
# build the jar the way that worked. A real error still fails.
RUN for attempt in 1 2 3 4 5 6; do \
      init=""; \
      if [ $((attempt % 2)) -eq 0 ]; then init="-I gradle/maven-central-mirror.gradle"; fi; \
      ./gradlew --no-daemon -q $init dependencies > /dev/null && echo "$init" > /tmp/gradle-init && exit 0; \
      echo "dependency download failed (attempt $attempt), retrying" >&2; \
      sleep $((attempt * 10)); \
    done; \
    exit 1
COPY src/main src/main
RUN ./gradlew --no-daemon -q $(cat /tmp/gradle-init) jar \
 && cp build/libs/keel-0.1.0.jar /keel.jar \
 && mkdir /data /backups

FROM gcr.io/distroless/java21-debian12:nonroot@sha256:7e37784d94dccbf5ccb195c73b295f5ad00cd266512dfbac12eb9c3c28f8077d
COPY --from=build /keel.jar /app/keel.jar
COPY --from=build --chown=65532:65532 /data /data
COPY --from=build --chown=65532:65532 /backups /backups
USER nonroot
EXPOSE 7000 8080
VOLUME /data
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/keel.jar"]
CMD ["server"]
