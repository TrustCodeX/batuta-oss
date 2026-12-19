ARG REGISTRY=docker.io
ARG BASE_REPOSITORY=library
ARG NGINX_IMAGE=${REGISTRY}/${BASE_REPOSITORY}/nginx:1.30.9-alpine@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce
FROM --platform=$BUILDPLATFORM ${REGISTRY}/library/node:24-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS telemetry
WORKDIR /src
COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY telemetry.mjs errors.mjs ./
ARG BATUTA_VERSION=dev
RUN ./node_modules/.bin/esbuild telemetry.mjs --bundle --minify --format=iife --outfile=telemetry.js --define:BATUTA_RELEASE="\"$BATUTA_VERSION\""

FROM ${NGINX_IMAGE} AS runner-prod
RUN apk add --no-cache --upgrade 'busybox>=1.37.0-r35' 'zlib>=1.4-r0'
COPY --from=telemetry /src/telemetry.js /tmp/batuta-assets/telemetry.js
COPY --chmod=755 40-error-config.sh /docker-entrypoint.d/40-error-config.sh
ARG BATUTA_VERSION=dev
ARG BATUTA_REVISION=unknown
LABEL org.opencontainers.image.version=$BATUTA_VERSION org.opencontainers.image.revision=$BATUTA_REVISION
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY index.html official-extensions.json /usr/share/nginx/html/
COPY app.js flow.js builder.js fields.js mapping.js step-test.js nodes.js management.js style.css /tmp/batuta-assets/
RUN set -eu; \
    sed -i -e '/^user /d' -E -e 's|^[[:space:]]*pid[[:space:]]+[^;]+;|pid /tmp/nginx.pid;|' /etc/nginx/nginx.conf; \
    root=/usr/share/nginx/html; \
    cd /tmp/batuta-assets; \
    digest="$(sha256sum *.js *.css | sha256sum | cut -c1-20)"; \
    mkdir -p "$root/assets/$digest"; \
    mv ./* "$root/assets/$digest/"; \
    sed -i -e "s|/style.css|/assets/$digest/style.css|" -e "s|/app.js|/assets/$digest/app.js|" "$root/index.html"; \
    sed -i "s|</head>|<script src=\"/error-config.js\"></script><script src=\"/assets/$digest/telemetry.js\"></script></head>|" "$root/index.html"; \
    rmdir /tmp/batuta-assets
USER 101:101
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1
