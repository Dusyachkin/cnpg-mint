# Build the manager binary
# Override BASE_IMAGE to build from another registry, e.g. docker.io/library/golang:1.26
ARG BASE_IMAGE=golang:1.26
FROM --platform=${BUILDPLATFORM} ${BASE_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/manager ./cmd/main.go

# Minimal distroless runtime image
FROM gcr.io/distroless/static:nonroot

LABEL org.opencontainers.image.source="https://github.com/Dusyachkin/cnpg-mint" \
      org.opencontainers.image.description="Automated disaster recovery verification operator for CloudNativePG" \
      org.opencontainers.image.licenses="Apache-2.0"

WORKDIR /
COPY --from=builder /out/manager /manager
USER 65532:65532

ENTRYPOINT ["/manager"]
