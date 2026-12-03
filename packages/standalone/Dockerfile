# syntax=docker/dockerfile:1
# ghcr.io/gregmking/sinval-standalone. Built by the release workflow from the published npm
# package (ADR-009), so the image and the package can't drift:
#   docker build --build-arg VERSION=0.3.0 packages/standalone
FROM node:22-alpine

ARG VERSION
WORKDIR /app
RUN test -n "$VERSION" \
  && npm init -y > /dev/null \
  && npm install --omit=dev --no-audit --no-fund "@sinvaljs/standalone@${VERSION}" \
  && npm cache clean --force

ENV NODE_ENV=production \
    PORT=8080
USER node
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s CMD wget -qO- "http://127.0.0.1:${SINVAL_PORT:-$PORT}/health" > /dev/null || exit 1
ENTRYPOINT ["node", "/app/node_modules/@sinvaljs/standalone/dist/bin.js"]

LABEL org.opencontainers.image.source="https://github.com/gregmking/sinval" \
      org.opencontainers.image.description="sinval relay, hub and SSE route as a service" \
      org.opencontainers.image.licenses="MIT"
