FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS builder
WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download
COPY api/ api/
COPY pkg/ pkg/
COPY cmd/ cmd/
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} \
    go build -trimpath -ldflags="-s -w" -o /out/etrace-operator ./cmd/etrace-operator

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /out/etrace-operator /etrace-operator
USER 65532:65532
ENTRYPOINT ["/etrace-operator"]
