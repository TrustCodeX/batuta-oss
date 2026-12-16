ARG REGISTRY=docker.io
FROM ${REGISTRY}/library/python:3.13-alpine@sha256:8451adc2cf05f2fb0c76ef80e3a9f9b6866b1d20137f6d39e9dc955c41cb7f56 AS runner-prod
WORKDIR /app
COPY worker.py .
USER 10001:10001
ENTRYPOINT ["python", "-IBu", "worker.py"]
