# Every image we ship comes from this file: the four services and the collector
# agent. The only thing it needs is Docker.
#
#   docker build --build-arg MODULE=ingestion-service -t ingestion-service .
#
# MODULE is first read in the last stage, so building all five compiles once.

# The console, built with the same two commands as the gateway's "frontend"
# Maven profile.
FROM node:22.24.0-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS console
WORKDIR /src
COPY frontend/package.json frontend/package-lock.json ./
# No package gets to run code here merely by being installed. Nothing we use
# needs its install script.
RUN --mount=type=cache,target=/root/.npm npm ci --ignore-scripts --no-audit --no-fund
COPY frontend ./
RUN npm run build

FROM maven:3.9.16-eclipse-temurin-17-noble@sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584 AS build
WORKDIR /src
# The poms alone are enough to fetch every library and plugin. That step is
# skipped until a pom changes, and on a cold machine it downloads while the
# console is being built.
COPY pom.xml ./
COPY shared/common-lib/pom.xml shared/common-lib/
COPY services/ingestion-service/pom.xml services/ingestion-service/
COPY services/enrichment-service/pom.xml services/enrichment-service/
COPY services/alerting-service/pom.xml services/alerting-service/
COPY services/api-gateway-service/pom.xml services/api-gateway-service/
COPY agent/collector-agent/pom.xml agent/collector-agent/
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp --strict-checksums -DskipTests -Dfrontend.skip=true -Dspring-boot.repackage.skip=true package
COPY shared shared
COPY services services
COPY agent agent
COPY --from=console /src/dist services/api-gateway-service/src/main/resources/static
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp --strict-checksums -DskipTests -Dfrontend.skip=true \
        -Dproject.build.outputTimestamp=2026-01-01T00:00:00Z package
# Libraries apart from our own classes, so a code change ships a few hundred KB.
# The fixed dates, here and above, make the library layer the same bytes on
# every machine: a fresh CI runner has nothing to push but the code.
RUN set -e; \
    for jar in services/*/target/*.jar agent/*/target/*.jar; do \
      module=${jar%/target/*}; \
      java -Djarmode=tools -jar "$jar" extract --layers \
           --destination "/image/${module##*/}" --application-filename app.jar; \
    done; \
    find /image -exec touch -d 2026-01-01T00:00:00Z {} +

FROM eclipse-temurin:17.0.21.1_2-jre-noble@sha256:f6a19c1962bad247c71c7a265ea3bd4798a09791fd09b5b43ef91cca6c70902e
# su, mount and friends are of no use to a service, and Fargate has no
# "no-new-privileges" to make them harmless.
RUN find / -xdev -type f -perm /6000 -exec chmod a-s {} + && \
    install -d -m 0700 -o 10001 -g 10001 /data
ARG MODULE
COPY --from=build /image/${MODULE}/*dependencies/ /app/
COPY --from=build /image/${MODULE}/application/ /app/
# A number, not a name, so that a runtime can verify it is not root. The code
# belongs to root: the process cannot rewrite itself.
USER 10001:10001
# Outside /tmp, the only thing any module writes is the collector agent's
# checkpoint, into its working directory: mount a volume here to keep it.
WORKDIR /data
# The heap gets half of the container's memory, because classes, threads and
# network buffers need most of the rest. A JVM that has run out of heap is worse
# than none: it still answers probes with half of its threads dead.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=50", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/app.jar"]
