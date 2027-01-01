# Belfry Harbor agent task image (built from environment/ context only).
# Contains ONLY the starter Go workspace and vendored dependencies.
# Never COPY hidden tests (/tests) or reference solution (/solution) here:
# Harbor mounts them only for the oracle / verifier phases.
FROM golang:1.24.2-bookworm

ENV GOPROXY=off \
    GOSUMDB=off \
    GOFLAGS=-mod=vendor \
    GOWORK=off \
    CGO_ENABLED=0 \
    GOMAXPROCS=4 \
    PYTHONDONTWRITEBYTECODE=1 \
    WORKSPACE=/workspace

RUN git --version && python3 --version && go version

WORKDIR /workspace
COPY workspace/ /workspace/

# Verify the vendored toolchain compiles offline (smoke tests only, no hidden tests).
RUN go test -mod=vendor -count=1 -o /tmp/smoke.test -c ./tests/ && rm -f /tmp/smoke.test

# Default command leaves the starter untouched (Harbor supplies its own agent command).
CMD ["bash", "-c", "echo 'Belfry starter workspace ready at /workspace'"]
