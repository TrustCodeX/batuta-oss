ARG REGISTRY=docker.io
ARG GO_IMAGE=${REGISTRY}/library/golang:1.26.11-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab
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
