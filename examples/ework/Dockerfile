ARG REGISTRY=docker.io
FROM ${REGISTRY}/library/python:3.13.18-alpine3.25@sha256:2dafa4c95926379dcc636436837cce19e084c7c42cf65f141e011529febca06e AS runner-prod
# These workers use only the standard library. Drop pip and its bundled dependencies.
RUN apk add --no-cache --upgrade 'busybox>=1.38.0-r12' 'sqlite-libs>=3.54.1-r1' \
    && python -Im pip uninstall -y pip \
    && rm -rf /usr/local/lib/python3.13/ensurepip
ARG BATUTA_VERSION=dev
ARG BATUTA_REVISION=unknown
LABEL org.opencontainers.image.version=$BATUTA_VERSION org.opencontainers.image.revision=$BATUTA_REVISION
WORKDIR /app
COPY worker.py .
RUN mkdir /data && chown 10001:10001 /data
USER 10001:10001
ENTRYPOINT ["python", "-IBu", "worker.py"]
