FROM oven/bun:1.4.5-slim@sha256:b780593f3e10918cbdaec3d5a08d52224b9198069a65eb47812085c2ec007643 AS build
WORKDIR /app/dashboard
COPY dashboard/package.json dashboard/bun.lock ./
RUN bun install --frozen-lockfile
COPY pkg/typescript/src /app/pkg/typescript/src
COPY dashboard/tsconfig.json dashboard/vite.config.ts dashboard/toolchain.ts ./
COPY dashboard/src ./src
COPY dashboard/static ./static
RUN bun run check && bun run build

FROM oven/bun:1.4.5-slim@sha256:b780593f3e10918cbdaec3d5a08d52224b9198069a65eb47812085c2ec007643 AS production
WORKDIR /app
ENV NODE_ENV=production HOST=0.0.0.0 PORT=3000 BODY_SIZE_LIMIT=64K
COPY --from=build /app/dashboard/build ./build
COPY --from=build /app/dashboard/package.json ./package.json
USER bun
EXPOSE 3000
CMD ["bun", "build/index.js"]
