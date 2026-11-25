FROM mcr.microsoft.com/playwright:v1.64.1-noble

WORKDIR /sidecar
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts \
    && install -d -o pwuser -g pwuser /run/gorelay-browser
COPY renderer.cjs ./

ENV HOME=/tmp
USER pwuser
CMD ["node", "/sidecar/renderer.cjs"]
