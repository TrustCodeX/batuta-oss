ARG GO_IMAGE=golang:1.26.11-alpine
FROM ${GO_IMAGE} AS build
WORKDIR /src/examples/slack
COPY engine/go.mod engine/go.sum /src/engine/
COPY engine/rpc /src/engine/rpc
COPY examples/slack/go.mod examples/slack/go.sum ./
RUN go mod download
COPY examples/slack/*.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /slack .
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /slack /slack
USER 10001:10001
ENTRYPOINT ["/slack"]
