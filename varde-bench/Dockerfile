# The varde-bench harness as an image, for running scenarios in Kubernetes. Build
# `mvn -pl varde-bench -am package -DskipTests` first; this only copies varde-bench/target:
#
#   docker build -t varde-bench varde-bench
#   docker run --rm varde-bench --scenario=cost --jdbc-url=jdbc:postgresql://db:5432/varde_bench --user=... --out=/results/x
FROM eclipse-temurin:25_36-jre

ARG GIT_COMMIT=unknown
LABEL org.opencontainers.image.source="https://github.com/khopland/varde" \
      org.opencontainers.image.description="Varde benchmark harness" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.revision="${GIT_COMMIT}"

COPY target/lib/ /app/lib/
COPY target/varde-bench.jar /app/varde-bench.jar

ENV VARDE_BENCH_GIT_COMMIT=${GIT_COMMIT}
RUN mkdir -p /results && chown 1000:1000 /results
# Embedded Postgres (the default without --jdbc-url) refuses to run as root
USER 1000:1000
WORKDIR /results
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/varde-bench.jar"]
