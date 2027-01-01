# Belfry Harbor task image: Go 1.24.2 on Debian bookworm (offline at run time).
FROM golang:1.24.2-bookworm

ENV GOPROXY=off \
    GOSUMDB=off \
    GOFLAGS=-mod=vendor \
    GOWORK=off \
    CGO_ENABLED=0 \
    GOMAXPROCS=4 \
    PYTHONDONTWRITEBYTECODE=1

# git is needed by grade.py to apply candidate patches; python3 drives the scripts.
# Both are already present in golang:1.24.2-bookworm; no apt/network fetch is done.
RUN git --version && python3 --version && go version

WORKDIR /task
COPY instruction.md blocking.yaml milestones.yaml task.toml Makefile /task/
COPY rubric /task/rubric
COPY licenses /task/licenses
COPY docs /task/docs
COPY scripts /task/scripts
COPY tests /task/tests
COPY solution/reference.patch /task/solution/reference.patch
COPY environment/workspace /task/environment/workspace
COPY environment/frozen-hashes.json environment/grader-hashes.json environment/docker-compose.yml /task/environment/
COPY environment/gates /task/environment/gates

# Pre-compile the visible test binary once offline to verify the vendored toolchain
# and warm the build cache inside the image (no network is available).
WORKDIR /task/environment/workspace
RUN go test -mod=vendor -count=1 -o /tmp/smoke.test -c ./tests/ && rm -f /tmp/smoke.test

WORKDIR /task
# Default container command: verify the shipped reference passes end-to-end.
# Candidate grading: python3 scripts/grade.py --arm candidate --out evidence/grade.json
CMD ["python3", "scripts/grade.py", "--arm", "reference", "--out", "/tmp/grade-reference.json"]
