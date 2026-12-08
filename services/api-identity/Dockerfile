# syntax=docker/dockerfile:1
# api-identity (the gateway) image (Task 32). Build with dev dependencies, then keep only the
# production node_modules and the compiled dist/ in a non-root runtime image.

# node:24.12.0-bookworm-slim
FROM node@sha256:7326fb2dbdce998edd72140946851be64ef4a643e8715e138ca467e8e9d92c99 AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
RUN npm run build && npm prune --omit=dev --no-audit --no-fund

# node:24.12.0-bookworm-slim
FROM node@sha256:7326fb2dbdce998edd72140946851be64ef4a643e8715e138ca467e8e9d92c99
ENV NODE_ENV=production
WORKDIR /app
COPY --from=build /app/package.json ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
# uid 1000, from the base image
USER node
EXPOSE 3000
# /metrics is served on its own listener (METRICS_PORT 9101), never on the public port.
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=6 \
  CMD ["node", "-e", "fetch('http://127.0.0.1:9101/metrics').then(r => process.exit(r.ok ? 0 : 1), () => process.exit(1))"]
# The seed (users table + synthetic users, idempotent) runs before the server, as dev.ps1 does.
CMD ["sh", "-c", "node dist/users/seed.cli.js && exec node dist/main.js"]
