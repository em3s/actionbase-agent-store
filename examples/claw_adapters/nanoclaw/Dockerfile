# syntax=docker/dockerfile:1
FROM node:22.23.5-slim@sha256:e9f565d32859f0cbfb52125eafe8be39390f24dac302dc3cdf566e8ba3ab21ee AS source
ADD --checksum=sha256:5f5a3045e7718703f15708cef4c6bb2ef9ca2b72e34bdac5cdeede90f4a19949 https://codeload.github.com/nanocoai/nanoclaw/tar.gz/3307c3e033ef3489705dfa5075553b5452baa7d9 /tmp/nanoclaw.tar.gz
RUN mkdir /upstream && tar -xzf /tmp/nanoclaw.tar.gz --strip-components=1 -C /upstream

FROM node:22.23.5-slim@sha256:e9f565d32859f0cbfb52125eafe8be39390f24dac302dc3cdf566e8ba3ab21ee
WORKDIR /app
RUN npm install --no-audit --no-fund -g bun@1.4.4 \
    && npm install --no-audit --no-fund --prefix /pnpm @anthropic-ai/claude-code@2.1.321 \
    && ln -s /pnpm/node_modules/.bin/claude /pnpm/claude
COPY --from=source /upstream/container/agent-runner/package.json /upstream/container/agent-runner/bun.lock ./
RUN bun install --frozen-lockfile --production
COPY --from=source /upstream/container/agent-runner/src ./src
COPY --from=source /upstream/src/mailbox/sqlite/schema.ts ./mailbox-schema.ts
COPY run-turn.ts stats.ts ./
RUN mkdir -p /workspace/agent && chown -R node:node /workspace
USER node
ENTRYPOINT ["bun", "/app/run-turn.ts"]
