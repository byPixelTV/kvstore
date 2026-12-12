FROM --platform=$BUILDPLATFORM oven/bun:1.4.5-slim@sha256:b780593f3e10918cbdaec3d5a08d52224b9198069a65eb47812085c2ec007643 AS dependencies
WORKDIR /app/dashboard
COPY dashboard/package.json dashboard/bun.lock ./

FROM dependencies AS runtime-deps
RUN bun install --production --frozen-lockfile --ignore-scripts

FROM dependencies AS build
RUN bun install --frozen-lockfile --ignore-scripts
COPY VERSION /app/VERSION
COPY api/proto/kvstore/v1 /app/api/proto/kvstore/v1
COPY dashboard/tsconfig.json dashboard/vite.config.ts dashboard/toolchain.ts ./
COPY dashboard/src ./src
COPY dashboard/static ./static
RUN bun run check && bun run build

FROM oven/bun:1.4.5-slim@sha256:b780593f3e10918cbdaec3d5a08d52224b9198069a65eb47812085c2ec007643
WORKDIR /app/dashboard
ENV NODE_ENV=production HOST=0.0.0.0 PORT=3000 BODY_SIZE_LIMIT=3M
COPY --from=build /app/api /app/api
COPY --from=build /app/dashboard/package.json ./
COPY --from=build /app/dashboard/build ./build
COPY --from=runtime-deps /app/dashboard/node_modules ./node_modules
COPY LICENSE /app/LICENSE
USER bun
EXPOSE 3000
CMD ["bun", "build/index.js"]
