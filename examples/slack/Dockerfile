ARG REGISTRY=docker.io
ARG GO_IMAGE=${REGISTRY}/library/golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe
FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
WORKDIR /src/examples/slack
COPY engine/go.mod engine/go.sum /src/engine/
COPY engine/rpc /src/engine/rpc
COPY examples/slack/go.mod examples/slack/go.sum ./
RUN go mod download
COPY examples/slack/*.go ./
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -o /slack .
FROM scratch AS runner-prod
ARG BATUTA_VERSION=dev
ARG BATUTA_REVISION=unknown
LABEL org.opencontainers.image.version=$BATUTA_VERSION org.opencontainers.image.revision=$BATUTA_REVISION
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /slack /slack
USER 10001:10001
ENTRYPOINT ["/slack"]
