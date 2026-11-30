# syntax=docker/dockerfile:1
#
# The Tributary image: the broker plus the `tributary` command-line tool, on a Java
# runtime cut down with jlink to just the modules they use.
#
#   docker build -t tributary .
#   docker run -p 9292:9292 -p 9404:9404 tributary
#
# Stage 1 compiles with the full JDK. Stage 2 builds the small runtime. Stage 3 is what
# ships: Ubuntu, that runtime and the two programs, run as a non-root user. The build
# and runtime stages are both Ubuntu 24.04 (noble), so the jlinked runtime finds the
# same C library it was built against.
#
# One image can hold several CPU types (the release workflow builds amd64 and arm64).
# Jars are the same on every CPU, so stage 1 runs once, natively, on the machine doing
# the build ($BUILDPLATFORM). Only stage 2, whose runtime is CPU-specific, runs per
# target, under emulation for a foreign CPU, which is quick because it only runs jlink.

FROM --platform=$BUILDPLATFORM eclipse-temurin:25-jdk-noble AS build
# The release workflow passes the version from the git tag; local builds are snapshots.
ARG VERSION=0.1.0-SNAPSHOT
WORKDIR /src

# Download Gradle first, in its own layer, so changing source code doesn't repeat it.
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle gradle
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon --version

COPY . .
RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew --no-daemon -PreleaseVersion="$VERSION" :broker:installDist :cli:installDist

FROM eclipse-temurin:25-jdk-noble AS runtime
WORKDIR /src
COPY --from=build /src/broker/build/install broker/build/install
COPY --from=build /src/cli/build/install cli/build/install

# Ask jdeps which JDK modules the jars need, and add a fixed list on top, so a module
# that jdeps misses (one a library only loads by reflection) is still there.
RUN set -eu; \
    broker=broker/build/install/tributary-broker/lib; \
    cli=cli/build/install/tributary/lib; \
    found=$(jdeps --ignore-missing-deps --multi-release 21 -q --print-module-deps \
                --class-path "$(echo $broker/*.jar $cli/*.jar | tr ' ' ':')" \
                $broker/*.jar $cli/*.jar 2>/dev/null || true); \
    modules="java.base,java.logging,java.management,java.naming,java.sql,java.xml,jdk.httpserver,jdk.management,jdk.unsupported${found:+,$found}"; \
    echo "jlink modules: $modules"; \
    jlink --add-modules "$modules" --strip-debug --no-man-pages --no-header-files \
          --compress=zip-6 --output /jre

FROM ubuntu:noble
# Links the image to the repository on GitHub's container registry (ghcr.io).
LABEL org.opencontainers.image.source="https://github.com/Karthika04/tributary" \
      org.opencontainers.image.description="Tributary: a distributed, fault-tolerant message queue in Java" \
      org.opencontainers.image.licenses="MIT"
ENV JAVA_HOME=/opt/java \
    PATH=/opt/java/bin:/opt/tributary/broker/bin:/opt/tributary/cli/bin:$PATH
RUN groupadd --system --gid 10001 tributary \
    && useradd --system --uid 10001 --gid tributary --home-dir /var/lib/tributary tributary \
    && mkdir -p /var/lib/tributary \
    && chown tributary:tributary /var/lib/tributary
COPY --from=runtime /jre /opt/java
COPY --from=build /src/broker/build/install/tributary-broker /opt/tributary/broker
COPY --from=build /src/cli/build/install/tributary /opt/tributary/cli

USER tributary
WORKDIR /var/lib/tributary
VOLUME /var/lib/tributary
# 9292: clients and other brokers. 9404: Prometheus metrics.
EXPOSE 9292 9404
ENTRYPOINT ["tributary-broker"]
CMD ["--data-dir", "/var/lib/tributary/data", "--metrics-port", "9404"]
