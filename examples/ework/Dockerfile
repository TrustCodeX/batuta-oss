ARG WOLFI_IMAGE=cgr.dev/chainguard/wolfi-base@sha256:08fde33c72c0d405d41a7176291e445d12572ce9adc8fe494aa0be6e92f826a5
FROM ${WOLFI_IMAGE} AS runner-prod
# The worker has no third-party Python dependencies.
RUN apk add --no-cache 'python-3.13>=3.13.18' 'sqlite-libs>=3.55.0' ca-certificates-bundle \
    && rm -rf /usr/lib/python3.13/ensurepip
ARG BATUTA_VERSION=dev
ARG BATUTA_REVISION=unknown
LABEL org.opencontainers.image.version=$BATUTA_VERSION org.opencontainers.image.revision=$BATUTA_REVISION
WORKDIR /app
COPY worker.py .
RUN mkdir /data && chown 10001:10001 /data
USER 10001:10001
ENTRYPOINT ["python", "-IBu", "worker.py"]
