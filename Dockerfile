# Owner: Fića.
#
# Two runtime targets share one build stage:
#   standalone     the dlsm service (CP1 profile "standalone")
#   student-tests  the scenario runner plus the same production dlsm binary,
#                  which the runner starts as a child process (spec File 01 §25.2)
# Base images are pinned by tag and digest. Nothing is downloaded at run time.

FROM golang:1.26.5-trixie@sha256:f1a132429b98724a904e9b3bdbaed399d8f923203c3e5170e6def66d0a7cc04c AS build
ENV GOTOOLCHAIN=local CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY test ./test
RUN --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/dlsm ./cmd/dlsm && \
    go build -trimpath -o /out/dlsm-meta ./cmd/dlsm-meta && \
    go build -trimpath -o /out/dlsm-tests ./cmd/dlsm-tests

FROM debian:trixie-20261005-slim@sha256:a29215f6a35e51e22adffa17f89e9d2ef06214e64a2bad10d765c46aea49f11f AS standalone
COPY --from=build /out/dlsm /usr/local/bin/dlsm
COPY --from=build /out/dlsm-meta /usr/local/bin/dlsm-meta
COPY config/cluster.json /etc/dlsm/cluster.json
EXPOSE 8080 8082
# Ready means GET /health/ready returns 200 (spec File 01 §20.1); the image
# has no curl, so the probe is the dlsm binary itself. "./dbctl up standalone"
# waits for "healthy" through "docker compose up --wait", never through a
# host port (CLAUDE.md §10-L5). A probe runs every second, so readiness is
# seen about a second after it happens, well inside the 20 s budget (File 01
# §26.1). Failures in the 20 s start period do not count; afterwards three
# failures in a row mark the container unhealthy (RECOVERING or FAILED).
# No --start-interval: the Dockerfile frontend before 1.6 (Docker Engine
# before 25) rejects the flag and the whole build fails, and File 01 §14.3
# names no minimum Docker version.
HEALTHCHECK --interval=1s --timeout=3s --start-period=20s --retries=3 \
    CMD ["/usr/local/bin/dlsm", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/dlsm"]
CMD ["serve", "--node-id=standalone", "--data-dir=/var/lib/dlsm", "--config=/etc/dlsm/cluster.json"]

FROM debian:trixie-20261005-slim@sha256:a29215f6a35e51e22adffa17f89e9d2ef06214e64a2bad10d765c46aea49f11f AS student-tests
COPY --from=build /out/dlsm /usr/local/bin/dlsm
COPY --from=build /out/dlsm-meta /usr/local/bin/dlsm-meta
COPY --from=build /out/dlsm-tests /usr/local/bin/dlsm-tests
COPY config/cluster.json /etc/dlsm/cluster.json
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/dlsm-tests"]
