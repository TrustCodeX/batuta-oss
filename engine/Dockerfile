ARG REGISTRY=docker.io
ARG BASE_REPOSITORY=library
ARG GO_IMAGE=${REGISTRY}/${BASE_REPOSITORY}/golang:1.26.11-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab
FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
ARG BATUTA_VERSION=dev
ARG BATUTA_REVISION=unknown
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -ldflags="-s -w -X main.buildVersion=$BATUTA_VERSION -X main.buildRevision=$BATUTA_REVISION" -o /batuta .
RUN mkdir /data && chown 10001:10001 /data && chmod 700 /data

FROM scratch AS runner-prod
ARG BATUTA_VERSION=dev
ARG BATUTA_REVISION=unknown
LABEL org.opencontainers.image.version=$BATUTA_VERSION org.opencontainers.image.revision=$BATUTA_REVISION
COPY --from=build /batuta /batuta
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/local/go/lib/time/zoneinfo.zip /usr/share/zoneinfo.zip
ENV ZONEINFO=/usr/share/zoneinfo.zip
COPY --from=build --chown=10001:10001 /data /data
USER 10001:10001
ENV BATUTA_ADDR=:8080 BATUTA_DB=/data/state.json
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=20s --retries=3 CMD ["/batuta", "healthcheck"]
ENTRYPOINT ["/batuta"]
