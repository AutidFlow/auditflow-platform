# docker/ is the build context. Only the synthetic scripts are copied.
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS base
WORKDIR /gate
FROM base AS browser
RUN apt-get update -qq \
    && apt-get install -y --no-install-recommends chromium-headless-shell fonts-liberation \
    && rm -rf /var/lib/apt/lists/*
RUN npm install --ignore-scripts --no-audit --no-fund --save-exact playwright-core@1.56.1
ENV CHROME_BIN=/usr/bin/chromium-headless-shell
COPY stress/fixture.mjs security/*.mjs recovery/*.mjs ./
USER node
CMD ["node", "fixture.mjs"]
