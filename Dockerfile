# One image, several binaries: compose picks which one to run.
# Stage 0 builds the website (React + Vite) into static files.
FROM node:24-alpine AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

# Stage 1 compiles with the full Go toolchain; stage 2 ships only the binaries
# on a tiny distroless base (no shell, runs as non-root): ~15 MB, small attack surface.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingester ./cmd/ingester && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/processor ./cmd/processor && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/store ./cmd/store && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
COPY --from=web /web/dist /web
WORKDIR /data
USER nonroot
ENTRYPOINT ["/usr/local/bin/ingester"]
