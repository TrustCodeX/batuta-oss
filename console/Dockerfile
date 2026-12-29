ARG REGISTRY=docker.io
ARG WOLFI_IMAGE=cgr.dev/chainguard/wolfi-base@sha256:08fde33c72c0d405d41a7176291e445d12572ce9adc8fe494aa0be6e92f826a5
FROM --platform=$BUILDPLATFORM ${REGISTRY}/library/node:24-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS telemetry
WORKDIR /src
COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY telemetry.mjs errors.mjs ./
ARG BATUTA_VERSION=dev
RUN ./node_modules/.bin/esbuild telemetry.mjs --bundle --minify --format=iife --outfile=telemetry.js --define:BATUTA_RELEASE="\"$BATUTA_VERSION\""

FROM ${WOLFI_IMAGE} AS runner-prod
RUN apk add --no-cache 'nginx-mainline>=1.31.11' wget grep ca-certificates-bundle
COPY --from=telemetry /src/telemetry.js /tmp/batuta-assets/telemetry.js
COPY --chmod=755 40-error-config.sh /usr/local/bin/40-error-config.sh
ARG BATUTA_VERSION=dev
ARG BATUTA_REVISION=unknown
LABEL org.opencontainers.image.version=$BATUTA_VERSION org.opencontainers.image.revision=$BATUTA_REVISION
COPY nginx-main.conf /etc/nginx/nginx.conf
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY index.html official-extensions.json /usr/share/nginx/html/
COPY app.js catalog.js flow.js builder.js fields.js mapping.js step-test.js nodes.js management.js style.css /tmp/batuta-assets/
RUN set -eu; \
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

STOPSIGNAL SIGQUIT
CMD ["/bin/sh", "-ec", "/usr/local/bin/40-error-config.sh && exec nginx -e stderr -g 'daemon off;'"]
