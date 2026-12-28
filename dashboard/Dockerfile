# Debian, not Alpine: DuckDB's Node binding ships glibc builds (amd64 and arm64).
FROM oven/bun:1.3-slim
WORKDIR /app
COPY package.json ./
RUN bun install --production
COPY src/ src/
RUN bun build src/web/index.html --outdir dist --minify
ENV HOST=0.0.0.0 PORT=8460 DUCKDB_PATH=/data/gold/sports_analytics.duckdb
EXPOSE 8460
USER bun
CMD ["bun", "src/server/main.ts"]
