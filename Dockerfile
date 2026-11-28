FROM oven/bun:1.3.2
WORKDIR /app
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile
COPY tsconfig.json ./
COPY src ./src
COPY test ./test
USER bun
CMD ["bun", "src/main.ts"]
